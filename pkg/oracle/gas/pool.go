// Package gas manages payer leases and reconciles nonces against canonical execution history.
package gas

import (
	"context"
	"errors"
	"math/big"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/internal/transaction"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/quote"
	"github.com/btcsuite/btcd/btcutil/hdkeychain"
	"github.com/btcsuite/btcd/chaincfg"
	"github.com/ethereum/go-ethereum/accounts"
	"github.com/ethereum/go-ethereum/accounts/abi/bind/v2"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/tyler-smith/go-bip39"
	"golang.org/x/sync/singleflight"
)

const (
	maxExpiredHashes = 1024 // Most recent candidates retained at expiry for one nonce.
	historyDepth     = 8    // Repairable nonces, plus one older receipt as a branch boundary.
)

// candidates tracks competing hashes even after expiry since late reverts spend gas.
type candidates struct {
	hashes    []common.Hash  // Distinct transaction hashes in submission order.
	tentative *types.Receipt // Provisional winner until the complete path reaches the observed head.
	scanned   int            // Progress through hashes, newest first, across interrupted lookups.
}

// inclusion retains alternatives for same-nonce reorgs.
type inclusion struct {
	candidates
	receipt      *types.Receipt
	validThrough uint64 // A later nonce can expire before this one is safe to restore.
}

// GasReader must support concurrent cancellation, immutable results and ethereum.NotFound for absent receipts.
type GasReader interface {
	HeaderByNumber(context.Context, *big.Int) (*types.Header, error)
	NonceAt(context.Context, common.Address, *big.Int) (uint64, error)
	PendingNonceAt(context.Context, common.Address) (uint64, error)
	BalanceAt(context.Context, common.Address, *big.Int) (*big.Int, error)
	TransactionReceipt(context.Context, common.Hash) (*types.Receipt, error)
}

// ErrNoPayer means no lease was granted. Cancel the queue position if abandoning the request.
var ErrNoPayer = errors.New("no available gas account")

// GasPool owns dedicated payers in memory. Serialize per slot, never copy, reconcile before restarting.
type GasPool struct {
	previews      singleflight.Group
	trustDeadline bool
	mu            sync.Mutex    // Guards pool state. RPCs run on account snapshots outside the lock.
	accounts      []account     // Stable order from NewGasPool.
	minimum       *big.Int      // Balance floor in wei, independent of each transaction's cost.
	waiting       []waiter      // Primary requests in arrival order, one position per slot.
	issued        uint64        // Lease order determines rotation even if ACKs arrive out of order.
	head          uint64        // High watermark until a lower canonical tip is confirmed.
	windows       [256]uint64   // Latest window requested per slot. Older requests cannot reopen it.
	recheck       chan struct{} // Coalesced request for another reconciliation.
	available     chan struct{} // Closed and replaced on demand to wake all current waiters.
}

// An active lease is exclusive. A nonce binding can outlive the lease and isolation.
type account struct {
	lastUse               uint64                        // Lease order of the attempt that established the last binding.
	failedWindow          uint64                        // Last excluded cutoff in Unix milliseconds, inclusive.
	slowWindows           uint64                        // Base delay in windows. Zero until a confirmed timeout.
	slowIntervalMS        uint64                        // Preserves the delay on an unconfirmed timeout.
	slowProbes            [4]uint64                     // Timeout cutoffs, newest last. A nonzero Finish hash resets them.
	rollback              bool                          // Recheck history even if the nonce rebounds.
	proof                 [historyDepth + 2]branchProof // Verified header prefixes between receipts and the tip.
	balance               *big.Int                      // Last accepted balance in wei.
	short                 bool                          // Failed cost check. Same-height polls preserve it.
	lastCost              *big.Int                      // Failed estimate used to rank future leases.
	candidates                                          // Transactions competing for nonce, including expired attempts.
	history               []inclusion                   // Oldest first. The extra boundary has no replacement hashes.
	displaced             []candidates                  // Higher nonces saved during rollback, next nonce last.
	validThrough          uint64                        // Protection height retained after expiry and across nonce restoration.
	bound                 bool                          // Reserve nonce for replacements until consumption or verified expiry.
	payer                 *bind.TransactOpts            // Signing options shared by snapshots.
	lease                 *Lease                        // Only this pointer can release the reservation.
	generation            uint64                        // Acquisition and committed reconciliations invalidate older reads.
	head, nonce, deadline uint64                        // Last poll height, next nonce and replacement deadline.
	slot                  uint8                         // Slot owning the lease or binding.
	window                uint64                        // Signing cutoff of that slot's lease or binding.
	blocked               string                        // Failure reason independent of window isolation.
	initialized           bool                          // A confirmed nonce has established the baseline.
}

// Consumption is one canonical transaction consuming a payer nonce.
type Consumption struct {
	Nonce uint64
	Execution
}

// GasStatus excludes busy and superseded polls. Apply corrections, reorg withdrawals and all spends even on partial failure.
type GasStatus struct {
	Consumed    []Consumption         // Newly confirmed executions in nonce order.
	Address     common.Address        // Payer address.
	Nonce       uint64                // Next nonce tracked by the pool. It can differ from the chain nonce.
	Balance     *big.Int              // Balance in wei, or nil if unavailable.
	State       string                // Reconciliation result for this payer.
	Outcome     string                // Last change only: included, reverted, reorg, expired or empty.
	Corrections []ExecutionCorrection // Changes to earlier executions in nonce order.
}

// ExecutionCorrection replaces a previous canonical result at the same nonce.
type ExecutionCorrection struct {
	Nonce               uint64
	Previous, Canonical Execution
}

// Execution identifies the canonical nonce spend. Both included and reverted consume a nonce.
type Execution struct {
	TxHash, BlockHash common.Hash
	Height            uint64
	Outcome           string
}

func execution(r *types.Receipt) Execution {
	outcome := "included"
	if r.Status != types.ReceiptStatusSuccessful {
		outcome = "reverted"
	}
	return Execution{r.TxHash, r.BlockHash, r.BlockNumber.Uint64(), outcome}
}

// TrustRelayerDeadline shortens new H+7 holds only when all routes enforce deadlines. Pending still vetoes reuse.
func (p *GasPool) TrustRelayerDeadline() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.trustDeadline = true
}

// NewGasPool copies ordered payers distinct from the signer. Signer callbacks remain shared. Reconcile before use.
func NewGasPool(payers []*bind.TransactOpts, signer common.Address, minimum *big.Int) (*GasPool, error) {
	if len(payers) == 0 || minimum == nil || minimum.Sign() < 0 {
		return nil, errors.New("invalid gas pool or minimum balance")
	}
	p := &GasPool{recheck: make(chan struct{}, 1), minimum: new(big.Int).Set(minimum)}
	used := map[common.Address]bool{signer: true}
	for _, payer := range payers {
		if payer == nil || payer.Signer == nil || used[payer.From] {
			return nil, errors.New("invalid or duplicate gas account or frame signer conflict")
		}
		used[payer.From] = true
		p.accounts = append(p.accounts, account{payer: transaction.CloneOpts(payer), blocked: "unchecked"})
	}
	return p, nil
}

// RefreshNeeded coalesces release notifications for accounts behind the observed head.
func (p *GasPool) RefreshNeeded() <-chan struct{} { return p.recheck }

func (p *GasPool) notify() {
	p.wakeWaiters()
	select {
	case p.recheck <- struct{}{}:
	default:
	}
}

// Availability closes on capacity changes. Subscribe before every attempt. A notification reserves nothing.
func (p *GasPool) Availability() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.available == nil {
		p.available = make(chan struct{})
	}
	return p.available
}

// Broadcast once per subscribed generation under the pool lock.
func (p *GasPool) wakeWaiters() {
	if p.available != nil {
		close(p.available)
		p.available = nil
	}
}

// DerivePayers returns 1..256 signers from an English BIP-39 phrase without a passphrase.
// Paths m/44'/60'/0'/0/i start at zero. Increasing size preserves address order.
func DerivePayers(phrase string, size int, chainID uint64) ([]*bind.TransactOpts, error) {
	if size < 1 || size > 256 || chainID == 0 {
		return nil, errors.New("expected 1..256 gas accounts and a nonzero chain ID")
	}
	seed, err := bip39.NewSeedWithErrorChecking(strings.Join(strings.Fields(phrase), " "), "")
	if err != nil {
		return nil, errors.New("invalid gas mnemonic or checksum")
	}
	defer clear(seed)
	root, err := hdkeychain.NewMaster(seed, &chaincfg.MainNetParams)
	if err != nil {
		return nil, err
	}
	for _, index := range accounts.DefaultBaseDerivationPath[:len(accounts.DefaultBaseDerivationPath)-1] {
		root, err = root.Derive(index)
		if err != nil {
			return nil, err
		}
	}
	out := make([]*bind.TransactOpts, size)
	for i := range out {
		child, err := root.Derive(uint32(i))
		if err != nil {
			return nil, err
		}
		k, err := child.ECPrivKey()
		if err != nil {
			return nil, err
		}
		out[i] = bind.NewKeyedTransactor(k.ToECDSA(), new(big.Int).SetUint64(chainID))
	}
	return out, nil
}

// Lease reserves one payer and nonce. Finish the original pointer exactly once, including failures and unused spares.
type Lease struct {
	previousTimeout, window uint64
	balance, nonce          big.Int // Independent snapshots owned for the lease lifetime.
	replacement             bool
	Recovering              bool // A prior slow-payer backoff still applies to timeout decisions.
	order                   uint64
	Balance                 *big.Int // Reconciled balance in wei at acquisition.
	pool                    *GasPool
	index                   int
	Payer                   bind.TransactOpts // Pass &lease.Payer to the signer with the leased nonce intact.
}

// IsReplacement reports a lease bound to a live same-slot, same-window candidate.
func IsReplacement(l *Lease) bool { return l.replacement }

// Acquire tries without waiting. Windows only advance. Use CancelWait on abandonment.
// Same-window replacements keep their payer. New bindings rotate by least recent use.
func (p *GasPool) Acquire(slot uint8, head, window uint64) (*Lease, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.acquire(slot, head, window, nil)
}

// CancelWait abandons a queued Acquire after ErrNoPayer. Use the original cutoff.
// A delayed cancellation cannot remove a newer window's position or release a lease.
func (p *GasPool) CancelWait(slot uint8, window uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.windows[slot] == window {
		n := len(p.waiting)
		p.waiting = slices.DeleteFunc(p.waiting, func(w waiter) bool { return w.slot == slot })
		if len(p.waiting) < n {
			p.wakeWaiters()
		}
	}
}

// TrySpare reserves another payer behind queued primaries. Finish both leases and submit at most one.
func (l *Lease) TrySpare() (*Lease, error) {
	p := l.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	a := &p.accounts[l.index]
	if a.lease != l || a.bound || len(p.waiting) != 0 {
		return nil, ErrNoPayer
	}
	return p.acquire(a.slot, a.head, a.window, l)
}

// Reserve and snapshot under lock. Advancing generation invalidates outstanding reads.
func (p *GasPool) acquire(slot uint8, head, window uint64, primary *Lease) (*Lease, error) {
	if head != p.head || window < p.windows[slot] {
		return nil, ErrNoPayer
	}
	p.windows[slot] = window
	selected := p.choosePayer(slot, head, window, primary)
	if selected < 0 {
		return nil, ErrNoPayer
	}
	a := &p.accounts[selected]
	p.issued++
	lease := &Lease{
		pool: p, index: selected, order: p.issued, window: window,
		Payer: *a.payer, replacement: a.bound,
		Recovering: a.slowWindows != 0, previousTimeout: a.slowProbes[3],
	}
	lease.Balance = lease.balance.Set(a.balance)
	lease.Payer.Nonce = lease.nonce.SetUint64(a.nonce)
	a.lease, a.slot, a.window = lease, slot, window
	a.generation++
	return lease, nil
}

// CoversCost checks tx.Cost() in wei. On failure discard the transaction and Finish with a zero hash.
func (l *Lease) CoversCost(cost *big.Int) bool {
	if l.Balance.Cmp(cost) >= 0 {
		return true
	}
	p := l.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	a := &p.accounts[l.index]
	if a.lease == l {
		a.lastCost, a.short, a.blocked = new(big.Int).Set(cost), true, "insufficient gas"
	}
	return false
}

// Finish retains possibly delivered hashes through consumption or expiry. Use a zero hash for unsent or rejected work.
func (l *Lease) Finish(hash common.Hash, deadline uint64) {
	p := l.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	a := &p.accounts[l.index]
	if a.lease != l {
		return
	}
	a.lease = nil
	if a.head != p.head || a.blocked != "" {
		p.notify() // Also wakes subscribers waiting for this lease to finish.
	} else if hash == (common.Hash{}) && !a.bound {
		p.wakeWaiters()
	}
	if hash == (common.Hash{}) {
		return
	}
	if !a.bound {
		a.lastUse = l.order
	}
	if !slices.Contains(a.hashes, hash) {
		a.hashes = append(a.hashes, hash)
	}
	a.lastCost, a.slowWindows, a.slowProbes = nil, 0, [4]uint64{}
	a.bound = true
	a.deadline = max(a.deadline, deadline)
	until := a.head + quote.MaxSignedBlockAge
	if p.trustDeadline && deadline > a.head && deadline < until {
		until = deadline
	}
	a.validThrough = max(a.validThrough, until)
}

type waiter struct {
	slot  uint8
	until time.Time
}

// Only writers ahead of this slot age out. A full pool never burns their grace period.
func (p *GasPool) turn(slot uint8, free int) bool {
	now, q := time.Now(), p.waiting[:0]
	i := 0
	for ; i < len(p.waiting) && p.waiting[i].slot != slot; i++ {
		w := p.waiting[i]
		if free > 0 && w.until.IsZero() {
			w.until = now.Add(100 * time.Millisecond)
		}
		if free == 0 || w.until.After(now) {
			q = append(q, w)
		}
	}
	granted := len(q) < free
	if !granted {
		q = append(q, waiter{slot: slot})
	}
	p.waiting = append(q, p.waiting[min(i+1, len(p.waiting)):]...)
	if len(p.waiting) == 0 {
		p.wakeWaiters()
	}
	return granted
}

func (a *account) canLease(head, window uint64) bool {
	return a.lease == nil && a.blocked == "" && a.head == head && (a.failedWindow == 0 || window > a.failedWindow)
}

func (a *account) funded() bool { return a.lastCost == nil || a.balance.Cmp(a.lastCost) >= 0 }

// Prefer funded accounts, then least recently used. Timeout history breaks spare ties.
func (a *account) preferredTo(b *account, spare bool) bool {
	if funded := a.funded(); funded != b.funded() {
		return funded
	}
	return a.lastUse < b.lastUse || spare && a.lastUse == b.lastUse && a.slowProbes[3] < b.slowProbes[3]
}

// A live replacement must reuse its bound lease before fresh work can rotate.
func (p *GasPool) choosePayer(slot uint8, head, window uint64, primary *Lease) int {
	selected, free := -1, 0
	for i := range p.accounts {
		a := &p.accounts[i]
		if a.lease != nil || a.bound {
			live := a.lease != nil || head < a.deadline
			if !live || a.slot != slot || a.window != window || (primary != nil && a.lease == primary) {
				continue
			}
			if a.canLease(head, window) {
				return i
			}
			return -1
		}
		if a.canLease(head, window) {
			free++
			if selected < 0 || a.preferredTo(&p.accounts[selected], primary != nil) {
				selected = i
			}
		}
	}
	if primary == nil && (free == 0 || len(p.waiting) > 0) && !p.turn(slot, free) {
		return -1
	}
	return selected
}

// RepeatedTimeout reports an earlier timeout within twelve distinct cutoffs.
func (l *Lease) RepeatedTimeout(schedule quote.Schedule) bool {
	return l.previousTimeout != 0 && l.window > l.previousTimeout &&
		l.window-l.previousTimeout < 12*uint64(schedule.IntervalMS)
}

// Isolate excludes the current window. Apply all penalties before Finish.
func (l *Lease) Isolate() { l.isolate(quote.Schedule{}, false) }

// IsolateSlow backs off up to four windows, limiting confirmed probes to four in twelve. Returns the last excluded cutoff.
func (l *Lease) IsolateSlow(schedule quote.Schedule) uint64 { return l.isolate(schedule, true) }

// IsolateUnconfirmed records a timeout without escalating and returns the last excluded cutoff.
func (l *Lease) IsolateUnconfirmed() uint64 { return l.isolate(quote.Schedule{}, true) }

// Never penalize a lease that has since been released.
func (l *Lease) isolate(schedule quote.Schedule, timeout bool) uint64 {
	p := l.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	a := &p.accounts[l.index]
	if a.lease != l {
		return 0
	}
	a.failedWindow = a.window
	if !timeout {
		return a.failedWindow
	}
	copy(a.slowProbes[:], a.slowProbes[1:])
	a.slowProbes[3] = a.window
	if schedule.IntervalMS > 0 {
		a.slowIntervalMS = uint64(schedule.IntervalMS)
		a.slowWindows = min(4, max(1, 2*a.slowWindows))
		if l.RepeatedTimeout(schedule) {
			a.slowWindows = max(a.slowWindows, 2)
		}
		current := schedule.Next(time.Now(), a.head)
		a.failedWindow = max(a.window, current.CutoffMS)
	}
	a.failedWindow += a.slowWindows * a.slowIntervalMS
	if first := a.slowProbes[0]; a.slowWindows != 0 && first != 0 {
		a.failedWindow = max(a.failedWindow, first+11*a.slowIntervalMS)
	}
	return a.failedWindow
}
