// Package accounts manages the accounts that pay for Oracle price updates.
//
// A price update is a signed transaction that the relayer may include in a
// later block or never. Until its fate is known the sending account's next
// nonce is uncertain, so the pool hands out one account per stream and target
// block and keeps it until the transaction has landed or can no longer land.
// Acquire works on local state only; the chain is read by Run in the
// background.
//
// The target block of an update follows the relayer's snapshot cut-off on the
// local clock: before the cut-off for the next block an update targets block
// head+1, and every cut-off that passes after it moves the target one block
// on. The pool therefore keeps working while the node it reads from is some
// blocks behind. All updates of one stream for the same target block share an
// account, a nonce and a signed block, so at most one of them can land.
//
// An account stays reserved until its update lands or Config.ValidBlocks have
// passed, so a stream that is updated in every block keeps up to
// ValidBlocks+2 accounts busy, and one more for every block the node is
// behind, because an account only returns once a newer block has been read.
// A pool shared by several streams needs that many for each; with fewer,
// Acquire reports ErrNoAccount until one returns.
//
// A pool serves the streams of one maker. It tells streams apart by their
// number alone, so two makers need two pools.
package accounts

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"sync"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle"
	"github.com/ethereum/go-ethereum/accounts/abi/bind/v2"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

const (
	// warmupBlocks outlasts every update a previous process can have left
	// pending: its signed block is at most one ahead of the head at startup and
	// it cannot land more than oracle.MaxSignedBlockAge blocks after that.
	warmupBlocks = oracle.MaxSignedBlockAge + 1
	// reconcileBlocks is how often every account, not only the leased ones, is
	// read again to repair drift after a reorg or an irregular inclusion.
	reconcileBlocks = 20

	defaultHeadLagIntervals = 7
	defaultPollInterval     = 50 * time.Millisecond
)

var (
	// ErrNotReady means the pool has not finished its startup warm-up.
	ErrNotReady = errors.New("accounts: pool is not ready")
	// ErrHeadStale means the newest synced block is older than
	// Config.MaxHeadLag, too old to derive a target block from.
	ErrHeadStale = errors.New("accounts: synced head is stale")
	// ErrNoAccount means every funded account is held by a pending update.
	ErrNoAccount = errors.New("accounts: no idle account")
)

// Config describes the accounts and the timing of the chain and relayer.
type Config struct {
	// Accounts pay the gas of price updates. Only From and Signer are used. Keep
	// them for this pool alone: any other sender moves their nonces.
	Accounts []*bind.TransactOpts
	// ValidBlocks is how many blocks an update stays eligible for inclusion: its
	// deadline is its signed block plus ValidBlocks. It must be between 1 and
	// oracle.MaxSignedBlockAge, the Oracle's own limit.
	ValidBlocks uint64
	// BlockInterval is the chain's block time.
	BlockInterval time.Duration
	// CutoffLead is how long before a block the relayer takes that block's quote
	// snapshot, as published by the relayer operator.
	CutoffLead time.Duration
	// SendLatency allows for the time an update needs to reach the relayer and
	// for the error of the local clock. With too small a value an update sent
	// just before the cut-off can miss the snapshot, and is lost when an earlier
	// update for the same block has already landed with its nonce. A larger
	// value moves on to the next block and a new account earlier; an update
	// that still makes the earlier snapshot then lands one block before its
	// target.
	SendLatency time.Duration
	// MinBalance excludes accounts that hold less. It should cover the gas limit
	// times the fee cap of the largest update. Nil disables the check.
	MinBalance *big.Int
	// MaxHeadLag is how far behind the clock the newest synced block may be.
	// Up to this age the pool derives the target block from the clock, so a
	// node that is some blocks behind does not stop price updates; past it
	// Acquire fails with ErrHeadStale. The derived target assumes a block every
	// BlockInterval: if the chain itself produces blocks late, an update can be
	// signed for a block that does not exist yet and reverts when it lands.
	// Zero means seven block intervals.
	MaxHeadLag time.Duration
	// PollInterval is used when the RPC connection cannot subscribe to new
	// heads. Zero means 50ms.
	PollInterval time.Duration
}

// Pool hands out accounts for price updates. It is safe for concurrent use.
// Construct it with New and keep Run going for as long as it is used.
type Pool struct {
	cfg   Config
	now   func() time.Time
	ready chan struct{}

	mu       sync.Mutex
	accounts []*account
	leases   map[leaseKey]*Lease
	// landed holds, per stream, a block that the next target must lie beyond
	// because an update landed before its own target block.
	landed   map[uint32]uint64
	head     uint64
	headMS   int64  // Block time of head in Unix milliseconds.
	started  uint64 // First head seen; zero before that.
	lastFull uint64 // Head of the last read of every account.
	isReady  bool
	lastErr  error // Why the last read of the chain failed; nil if it succeeded.
}

type account struct {
	opts    *bind.TransactOpts
	nonce   uint64
	balance *big.Int
	lease   *Lease // Nil when idle.
}

type leaseKey struct {
	stream uint32
	target uint64
}

// Lease is one account reserved for the updates of a stream that target one
// block. Its fields are fixed when it is acquired.
type Lease struct {
	From   common.Address
	Nonce  uint64
	Stream uint32
	// TargetBlock is the block the update is expected to land in. It lands one
	// block earlier when it reaches the relayer before a cut-off that had
	// already passed on the local clock.
	TargetBlock uint64
	// SignedBlock is the signed block to put into the price slots: the block
	// before TargetBlock.
	SignedBlock uint32
	// MaxBlockNumber is the deadline to send to the relayer.
	MaxBlockNumber uint64

	pool    *Pool
	account *account
	holders int // Acquire calls not yet answered by Sent or Release.
	sent    bool
}

// AccountStatus is a snapshot of one account.
type AccountStatus struct {
	Address common.Address
	Nonce   uint64
	Balance *big.Int
	// InFlight is true while a lease holds the account; the fields below then
	// describe that lease.
	InFlight       bool
	Stream         uint32
	TargetBlock    uint64
	MaxBlockNumber uint64
}

// New validates the configuration. The pool hands out accounts only after Run
// has completed the startup warm-up; wait for Ready.
func New(cfg Config) (*Pool, error) {
	if len(cfg.Accounts) == 0 {
		return nil, errors.New("accounts: at least one account is required")
	}
	if cfg.ValidBlocks == 0 || cfg.ValidBlocks > oracle.MaxSignedBlockAge {
		return nil, fmt.Errorf("accounts: valid blocks must be between 1 and %d", oracle.MaxSignedBlockAge)
	}
	if cfg.BlockInterval <= 0 || cfg.CutoffLead < 0 || cfg.SendLatency < 0 {
		return nil, errors.New("accounts: block interval must be positive and cut-off lead and send latency nonnegative")
	}
	if cfg.CutoffLead+cfg.SendLatency >= cfg.BlockInterval {
		return nil, errors.New("accounts: cut-off lead plus send latency must be shorter than the block interval")
	}
	if cfg.MinBalance != nil && cfg.MinBalance.Sign() < 0 {
		return nil, errors.New("accounts: minimum balance must not be negative")
	}
	if cfg.MaxHeadLag < 0 || cfg.PollInterval < 0 {
		return nil, errors.New("accounts: max head lag and poll interval must not be negative")
	}
	if cfg.MaxHeadLag == 0 {
		cfg.MaxHeadLag = defaultHeadLagIntervals * cfg.BlockInterval
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = defaultPollInterval
	}
	p := &Pool{
		cfg: cfg, now: time.Now, ready: make(chan struct{}),
		leases: make(map[leaseKey]*Lease), landed: make(map[uint32]uint64),
	}
	seen := make(map[common.Address]bool, len(cfg.Accounts))
	for i, opts := range cfg.Accounts {
		if opts == nil || opts.Signer == nil || opts.From == (common.Address{}) {
			return nil, fmt.Errorf("accounts: account %d requires a sender and a signer", i)
		}
		if seen[opts.From] {
			return nil, fmt.Errorf("accounts: account %s is listed twice", opts.From)
		}
		seen[opts.From] = true
		p.accounts = append(p.accounts, &account{opts: opts})
	}
	return p, nil
}

// Ready is closed once the startup warm-up has passed and every account's
// nonce and balance have been read.
func (p *Pool) Ready() <-chan struct{} {
	return p.ready
}

// Head returns the newest synced block and its block time. The number is zero
// before the first block has been seen.
func (p *Pool) Head() (number uint64, blockTime time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.head, time.UnixMilli(p.headMS)
}

// Acquire reserves an account for an update of stream. It never reads the
// chain and never waits.
//
// Calls for the same stream that target the same block return the same lease,
// so their transactions share a nonce and only one of them can land. The target
// block is head+1 until the relayer's cut-off for that block has passed on the
// local clock, and one block later for every further cut-off that has passed:
// while the synced head is behind, updates keep going out, each block on a new
// account.
//
// Answer every successful Acquire with exactly one call on the lease: Sent once
// an update using it may have left the process, or Release if none was sent.
func (p *Pool) Acquire(stream uint32) (*Lease, error) {
	nowMS := p.now().UnixMilli()
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.isReady {
		return nil, ErrNotReady
	}
	lag := time.Duration(nowMS-p.headMS) * time.Millisecond
	if lag > p.cfg.MaxHeadLag {
		return nil, fmt.Errorf("%w: block %d is %dms old", ErrHeadStale, p.head, lag.Milliseconds())
	}
	// Every cut-off that has passed since the head's block time moves the
	// target one block on.
	target := p.head + 1
	if passed := (lag + p.cfg.CutoffLead + p.cfg.SendLatency) / p.cfg.BlockInterval; passed > 0 {
		target += uint64(passed)
	}
	// An update of this stream landed before its target block, so its slots
	// already hold the block before that target as signed block, and the Oracle
	// only accepts a later one.
	if landed := p.landed[stream]; target <= landed {
		target = landed + 1
	}
	if target-1 > math.MaxUint32 {
		return nil, errors.New("accounts: block number exceeds uint32")
	}
	key := leaseKey{stream: stream, target: target}
	if l := p.leases[key]; l != nil {
		l.holders++
		return l, nil
	}
	for _, a := range p.accounts {
		if a.lease != nil || (p.cfg.MinBalance != nil && a.balance.Cmp(p.cfg.MinBalance) < 0) {
			continue
		}
		l := &Lease{
			From: a.opts.From, Nonce: a.nonce,
			Stream: stream, TargetBlock: target, SignedBlock: uint32(target - 1),
			MaxBlockNumber: target - 1 + p.cfg.ValidBlocks,
			pool:           p, account: a, holders: 1,
		}
		a.lease = l
		p.leases[key] = l
		return l, nil
	}
	return nil, ErrNoAccount
}

// Err returns why the pool's most recent read of the chain failed, or nil if
// it succeeded. Run tries again with every new block, so an error that stays
// explains a pool that does not become ready or does not get its accounts
// back.
func (p *Pool) Err() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lastErr
}

// Status returns a snapshot of every account in configuration order.
func (p *Pool) Status() []AccountStatus {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]AccountStatus, len(p.accounts))
	for i, a := range p.accounts {
		out[i] = AccountStatus{Address: a.opts.From, Nonce: a.nonce}
		if a.balance != nil {
			out[i].Balance = new(big.Int).Set(a.balance)
		}
		if l := a.lease; l != nil {
			out[i].InFlight, out[i].Stream = true, l.Stream
			out[i].TargetBlock, out[i].MaxBlockNumber = l.TargetBlock, l.MaxBlockNumber
		}
	}
	return out
}

// free ends a's lease, if any, and makes it idle with the given nonce.
func (p *Pool) free(a *account, nonce uint64) {
	if l := a.lease; l != nil {
		delete(p.leases, leaseKey{stream: l.Stream, target: l.TargetBlock})
	}
	a.lease, a.nonce = nil, nonce
}

// Sign signs tx with the leased account. The caller builds tx with the lease's
// sender and nonce.
func (l *Lease) Sign(tx *types.Transaction) (*types.Transaction, error) {
	return l.account.opts.Signer(l.From, tx)
}

// Sent records that an update using this lease may have reached the relayer.
// The account then stays reserved until its nonce advances or MaxBlockNumber
// has passed, whatever the relayer answers.
func (l *Lease) Sent() {
	l.pool.mu.Lock()
	defer l.pool.mu.Unlock()
	l.holders--
	l.sent = true
}

// Release gives the lease back without an update having been sent. The
// account becomes idle at once when no update of this lease was sent and no
// other caller still holds it; otherwise it stays reserved until it lands or
// expires.
func (l *Lease) Release() {
	l.pool.mu.Lock()
	defer l.pool.mu.Unlock()
	l.holders--
	if l.account.lease == l && !l.sent && l.holders <= 0 {
		l.pool.free(l.account, l.account.nonce)
	}
}
