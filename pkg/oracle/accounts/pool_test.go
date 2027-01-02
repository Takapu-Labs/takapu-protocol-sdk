package accounts

import (
	"context"
	"errors"
	"math/big"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/accounts/abi/bind/v2"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/rpc"
)

const (
	startBlock = uint64(1000)
	startMS    = int64(1_700_000_000_000)
	intervalMS = int64(450)
	cutoffMS   = int64(250) // interval 450 - lead 200
)

// fakeChain is an "eth" JSON-RPC service backed by settable state.
type fakeChain struct {
	mu        sync.Mutex
	number    uint64
	nonces    map[common.Address]uint64
	balances  map[common.Address]*big.Int
	failReads bool
	failHeads bool
	listeners []chan map[string]any
}

func (f *fakeChain) header() map[string]any {
	ms := startMS + int64(f.number-startBlock)*intervalMS
	return map[string]any{
		"number":    hexutil.Uint64(f.number),
		"timestamp": hexutil.Uint64(ms / 1000),
		"mixHash":   common.BigToHash(big.NewInt(ms % 1000)),
	}
}

func (f *fakeChain) GetBlockByNumber(_ string, _ bool) (map[string]any, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failHeads {
		return nil, errors.New("head unavailable")
	}
	return f.header(), nil
}

func (f *fakeChain) GetTransactionCount(a common.Address, _ string) (hexutil.Uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failReads {
		return 0, errors.New("node unavailable")
	}
	return hexutil.Uint64(f.nonces[a]), nil
}

func (f *fakeChain) GetBalance(a common.Address, _ string) (*hexutil.Big, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if b := f.balances[a]; b != nil {
		return (*hexutil.Big)(b), nil
	}
	return (*hexutil.Big)(big.NewInt(1e18)), nil
}

// mine advances the chain by one block and notifies subscribers.
func (f *fakeChain) mine() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.number++
	for _, l := range f.listeners {
		l <- f.header()
	}
}

// subscribableChain adds the newHeads subscription to fakeChain.
type subscribableChain struct{ *fakeChain }

func (f subscribableChain) NewHeads(ctx context.Context) (*rpc.Subscription, error) {
	notifier, ok := rpc.NotifierFromContext(ctx)
	if !ok {
		return nil, rpc.ErrNotificationsUnsupported
	}
	sub := notifier.CreateSubscription()
	heads := make(chan map[string]any, 64)
	f.mu.Lock()
	f.listeners = append(f.listeners, heads)
	f.mu.Unlock()
	go func() {
		for {
			select {
			case h := <-heads:
				_ = notifier.Notify(sub.ID, h)
			case <-sub.Err():
				return
			}
		}
	}()
	return sub, nil
}

type harness struct {
	t      *testing.T
	pool   *Pool
	chain  *fakeChain
	client *rpc.Client
	nowMS  int64
	addrs  []common.Address
}

func newHarness(t *testing.T, accounts int, edit func(*Config)) *harness {
	t.Helper()
	chain := &fakeChain{number: startBlock, nonces: map[common.Address]uint64{}, balances: map[common.Address]*big.Int{}}
	server := rpc.NewServer()
	if err := server.RegisterName("eth", chain); err != nil {
		t.Fatal(err)
	}
	client := rpc.DialInProc(server)
	t.Cleanup(func() { client.Close(); server.Stop() })
	cfg := Config{
		ValidBlocks: 2, BlockInterval: 450 * time.Millisecond,
		CutoffLead: 200 * time.Millisecond,
	}
	h := &harness{t: t, chain: chain, client: client}
	for i := range accounts {
		addr := common.BigToAddress(big.NewInt(int64(0xa0 + i)))
		h.addrs = append(h.addrs, addr)
		chain.nonces[addr] = 5
		cfg.Accounts = append(cfg.Accounts, &bind.TransactOpts{
			From:   addr,
			Signer: func(_ common.Address, tx *types.Transaction) (*types.Transaction, error) { return tx, nil },
		})
	}
	if edit != nil {
		edit(&cfg)
	}
	pool, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	pool.now = func() time.Time { return time.UnixMilli(h.nowMS) }
	h.pool = pool
	return h
}

// sync feeds the chain's current head to the pool, as Run would.
func (h *harness) sync() {
	h.t.Helper()
	var next *head
	if err := h.client.CallContext(h.t.Context(), &next, "eth_getBlockByNumber", "latest", false); err != nil {
		h.t.Fatal(err)
	}
	h.pool.advance(h.t.Context(), h.client, next)
}

// mine advances the chain by n blocks, syncing the pool after each, and sets
// the clock to the new head's block time plus offsetMS.
func (h *harness) mine(n int, offsetMS int64) uint64 {
	h.t.Helper()
	for range n {
		h.chain.mine()
		h.sync()
	}
	number, blockTime := h.pool.Head()
	h.nowMS = blockTime.UnixMilli() + offsetMS
	return number
}

// warm passes the startup warm-up and returns the head.
func (h *harness) warm() uint64 {
	h.t.Helper()
	h.sync()
	head := h.mine(int(h.pool.warmup), 0)
	select {
	case <-h.pool.Ready():
	default:
		h.t.Fatal("pool not ready after the warm-up")
	}
	return head
}

func (h *harness) acquire(stream uint32) *Lease {
	h.t.Helper()
	l, err := h.pool.Acquire(stream)
	if err != nil {
		h.t.Fatal(err)
	}
	return l
}

func (h *harness) status(addr common.Address) AccountStatus {
	h.t.Helper()
	for _, s := range h.pool.Status() {
		if s.Address == addr {
			return s
		}
	}
	h.t.Fatalf("no account %s", addr)
	return AccountStatus{}
}

func TestWarmUpOutlastsPendingUpdatesOfAPreviousProcess(t *testing.T) {
	// A previous process can have signed for a block up to MaxHeadLag ahead of
	// its head, and such an update stays includable for MaxSignedBlockAge more
	// blocks: 7 + 7 with the defaults, and one block to be sure.
	h := newHarness(t, 2, nil)
	if h.pool.warmup != 15 {
		t.Fatalf("default warm-up = %d blocks", h.pool.warmup)
	}
	if short := newHarness(t, 2, func(c *Config) { c.MaxHeadLag = 2 * c.BlockInterval }); short.pool.warmup != 10 {
		t.Fatalf("warm-up with two intervals of head lag = %d blocks", short.pool.warmup)
	}
	if _, err := h.pool.Acquire(0); !errors.Is(err, ErrNotReady) {
		t.Fatalf("before the first head: %v", err)
	}
	h.sync()
	h.mine(int(h.pool.warmup)-1, 0)
	if _, err := h.pool.Acquire(0); !errors.Is(err, ErrNotReady) {
		t.Fatalf("one block before the warm-up ends: %v", err)
	}
	// A transaction of the previous process lands during the warm-up.
	h.chain.nonces[h.addrs[0]] = 6
	head := h.mine(1, 0)
	if head != startBlock+h.pool.warmup {
		t.Fatalf("head = %d", head)
	}
	if l := h.acquire(0); l.From != h.addrs[0] || l.Nonce != 6 {
		t.Fatalf("lease after warm-up = %+v", l)
	}
}

func TestTargetBlockFollowsTheCutoff(t *testing.T) {
	h := newHarness(t, 4, nil)
	head := h.warm()

	h.nowMS += cutoffMS - 1
	early := h.acquire(0)
	if early.TargetBlock != head+1 || uint64(early.SignedBlock) != head || early.MaxBlockNumber != head+2 {
		t.Fatalf("before the cut-off: %+v at head %d", early, head)
	}
	if again := h.acquire(0); again != early {
		t.Fatal("same stream and target block got a second account")
	}
	if other := h.acquire(1); other == early || other.From == early.From || other.TargetBlock != head+1 {
		t.Fatalf("another stream shared the account: %+v", other)
	}

	// From the cut-off on, the update can only make the snapshot of head+2: it
	// gets a new account and a signed block one ahead of the synced head.
	h.nowMS++
	late := h.acquire(0)
	if late.From == early.From || late.TargetBlock != head+2 || uint64(late.SignedBlock) != head+1 || late.MaxBlockNumber != head+3 {
		t.Fatalf("after the cut-off: %+v at head %d", late, head)
	}

	// Syncing head+1 does not change the target: the lease carries over.
	early.Sent()
	late.Sent()
	h.mine(1, 10)
	if same := h.acquire(0); same != late {
		t.Fatalf("lease changed when the next head arrived: %+v", same)
	}

	// Past the next cut-off the target moves on again.
	h.nowMS += intervalMS
	third := h.acquire(0)
	if third == late || third.TargetBlock != head+3 || uint64(third.SignedBlock) != head+2 {
		t.Fatalf("after the second cut-off: %+v at head %d", third, head)
	}
}

func TestTargetBlockMovesOnWhileTheHeadLags(t *testing.T) {
	h := newHarness(t, 4, nil)
	head := h.warm()
	headMS := h.nowMS

	// The node delivers no more blocks. Every cut-off that passes on the clock
	// moves the target one block on, and every target has its own account.
	var sent []*Lease
	for i := range uint64(4) {
		h.nowMS = headMS + cutoffMS + int64(i)*intervalMS
		l := h.acquire(0)
		if l.TargetBlock != head+2+i || uint64(l.SignedBlock) != head+1+i || l.MaxBlockNumber != head+3+i {
			t.Fatalf("%d cut-offs after the head: %+v at head %d", i+1, l, head)
		}
		for _, earlier := range sent {
			if earlier.From == l.From {
				t.Fatalf("target %d reuses the account of target %d", l.TargetBlock, earlier.TargetBlock)
			}
		}
		h.nowMS += intervalMS - 1
		if again := h.acquire(0); again != l {
			t.Fatalf("target moved on before the next cut-off: %+v", again)
		}
		l.Sent()
		sent = append(sent, l)
	}

	// No account returns while the node is behind, so the pool runs out.
	h.nowMS++
	if _, err := h.pool.Acquire(0); !errors.Is(err, ErrNoAccount) {
		t.Fatalf("fifth target with four accounts: %v", err)
	}

	// The node catches up and finds every update landed.
	for _, l := range sent {
		h.chain.nonces[l.From] = l.Nonce + 1
	}
	head = h.mine(6, 0)
	if l := h.acquire(0); l.TargetBlock != head+1 || l.Nonce != sent[0].Nonce+1 {
		t.Fatalf("after catching up: %+v at head %d", l, head)
	}
}

func TestCutoffStillChangesTheAccountAfterALanding(t *testing.T) {
	h := newHarness(t, 3, nil)
	head := h.warm()

	// An update sent after the cut-off lands one block before its target, as
	// happens when the configured cut-off is earlier than the relayer's.
	h.nowMS += cutoffMS
	landed := h.acquire(0)
	landed.Sent()
	h.chain.nonces[landed.From] = landed.Nonce + 1
	h.mine(1, 10)

	// In the next block the updates before and after the cut-off must not
	// share a nonce: the first may land before the second is sent.
	before := h.acquire(0)
	h.nowMS += cutoffMS
	after := h.acquire(0)
	if before.TargetBlock != head+2 || after.TargetBlock != head+3 || before.From == after.From {
		t.Fatalf("before the cut-off %+v, after it %+v, at head %d", before, after, head+1)
	}
}

func TestSentAccountIsHeldUntilItLandsOrExpires(t *testing.T) {
	h := newHarness(t, 2, nil)
	head := h.warm()
	landed, expired := h.acquire(0), h.acquire(1)
	landed.Sent()
	expired.Sent()

	// The first update lands in the next block.
	h.chain.nonces[landed.From] = landed.Nonce + 1
	h.mine(1, 0)
	if s := h.status(landed.From); s.InFlight || s.Nonce != landed.Nonce+1 {
		t.Fatalf("landed account = %+v", s)
	}
	if s := h.status(expired.From); !s.InFlight || s.MaxBlockNumber != head+2 {
		t.Fatalf("pending account = %+v", s)
	}
	// A rejection or a later call must not free the pending account.
	expired.Release()
	if s := h.status(expired.From); !s.InFlight {
		t.Fatal("Release freed a sent account")
	}

	// Its deadline passes with the nonce unchanged.
	h.mine(1, 0)
	if s := h.status(expired.From); s.InFlight || s.Nonce != expired.Nonce {
		t.Fatalf("expired account = %+v", s)
	}
	// Late calls on a finished lease do not touch the account's next lease.
	next := h.acquire(7)
	landed.Release()
	expired.Release()
	if s := h.status(next.From); !s.InFlight || s.Stream != 7 {
		t.Fatalf("stale lease disturbed a new one: %+v", s)
	}
}

func TestUnsentLeaseIsReleasedOrReclaimed(t *testing.T) {
	h := newHarness(t, 1, nil)
	h.warm()
	l := h.acquire(0)
	if _, err := h.pool.Acquire(1); !errors.Is(err, ErrNoAccount) {
		t.Fatalf("second stream with one account: %v", err)
	}
	l.Release()
	if s := h.status(l.From); s.InFlight || s.Nonce != l.Nonce {
		t.Fatalf("released account = %+v", s)
	}

	// Two callers share a lease. One failing before it sent anything must not
	// free the account under the other, whose update then goes out.
	first, second := h.acquire(0), h.acquire(0)
	first.Release()
	if s := h.status(first.From); !s.InFlight {
		t.Fatal("account freed while another caller holds the lease")
	}
	second.Release()
	if s := h.status(first.From); s.InFlight {
		t.Fatal("account kept after every caller released it")
	}
	first, second = h.acquire(0), h.acquire(0)
	first.Release()
	second.Sent()
	if s := h.status(first.From); !s.InFlight {
		t.Fatal("sent account freed")
	}
	h.mine(2, 0) // Its deadline passes.

	// A lease that is neither sent nor released still frees its account once
	// its deadline has passed.
	forgotten := h.acquire(1)
	h.mine(1, 0)
	if s := h.status(forgotten.From); !s.InFlight {
		t.Fatal("unsent lease dropped before its deadline")
	}
	h.mine(1, 0)
	if s := h.status(forgotten.From); s.InFlight {
		t.Fatal("unsent lease kept past its deadline")
	}
}

func TestAcquireRefusesStaleHeadsAndUnfundedAccounts(t *testing.T) {
	h := newHarness(t, 2, func(c *Config) { c.MinBalance = big.NewInt(100) })
	h.chain.balances[h.addrs[0]] = big.NewInt(99)
	h.warm()
	if l := h.acquire(0); l.From != h.addrs[1] {
		t.Fatalf("leased the underfunded account: %+v", l)
	}
	if _, err := h.pool.Acquire(1); !errors.Is(err, ErrNoAccount) {
		t.Fatalf("only underfunded accounts left: %v", err)
	}
	// Up to MaxHeadLag the pool still derives a target block from the clock.
	h.nowMS += 7 * intervalMS
	if _, err := h.pool.Acquire(0); !errors.Is(err, ErrNoAccount) {
		t.Fatalf("head seven intervals old: %v", err)
	}
	h.nowMS++
	if _, err := h.pool.Acquire(0); !errors.Is(err, ErrHeadStale) {
		t.Fatalf("head older than seven intervals: %v", err)
	}
}

func TestMaxHeadLagIsConfigurable(t *testing.T) {
	h := newHarness(t, 2, func(c *Config) { c.MaxHeadLag = 2 * c.BlockInterval })
	h.warm()
	h.nowMS += 2 * intervalMS
	if l := h.acquire(0); l.TargetBlock == 0 {
		t.Fatalf("head two intervals old: %+v", l)
	}
	h.nowMS++
	if _, err := h.pool.Acquire(0); !errors.Is(err, ErrHeadStale) {
		t.Fatalf("head older than the configured lag: %v", err)
	}
}

func TestFailedReadKeepsAccountsLeasedAndIsReported(t *testing.T) {
	h := newHarness(t, 1, nil)
	h.warm()
	l := h.acquire(0)
	l.Sent()
	if err := h.pool.Err(); err != nil {
		t.Fatalf("error before any read failed: %v", err)
	}
	h.chain.mu.Lock()
	h.chain.failReads = true
	h.chain.mu.Unlock()
	h.mine(3, 0)
	if s := h.status(l.From); !s.InFlight {
		t.Fatal("account freed without a successful read")
	}
	if err := h.pool.Err(); err == nil || !strings.Contains(err.Error(), "node unavailable") {
		t.Fatalf("failed read not reported: %v", err)
	}
	h.chain.mu.Lock()
	h.chain.failReads = false
	h.chain.mu.Unlock()
	h.mine(1, 0)
	if s := h.status(l.From); s.InFlight {
		t.Fatal("account still leased after the read recovered")
	}
	if err := h.pool.Err(); err != nil {
		t.Fatalf("error kept after the read recovered: %v", err)
	}
}

func TestErrExplainsAPoolThatDoesNotBecomeReady(t *testing.T) {
	// The read of every account at the end of the warm-up fails.
	h := newHarness(t, 2, nil)
	h.chain.failReads = true
	h.sync()
	h.mine(int(h.pool.warmup)+2, 0)
	select {
	case <-h.pool.Ready():
		t.Fatal("ready without having read the accounts")
	default:
	}
	if err := h.pool.Err(); err == nil || !strings.Contains(err.Error(), "node unavailable") {
		t.Fatalf("failed read not reported: %v", err)
	}
	h.chain.mu.Lock()
	h.chain.failReads = false
	h.chain.mu.Unlock()
	h.mine(1, 0)
	select {
	case <-h.pool.Ready():
	default:
		t.Fatal("not ready after the read recovered")
	}
	if err := h.pool.Err(); err != nil {
		t.Fatalf("error kept after the read recovered: %v", err)
	}

	// While polling, a head that cannot be read is reported as well.
	h = newHarness(t, 1, func(c *Config) { c.PollInterval = 2 * time.Millisecond })
	h.chain.failHeads = true
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- h.pool.Run(ctx, h.client) }()
	var err error
	for deadline := time.Now().Add(10 * time.Second); err == nil; time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("unreadable head not reported")
		}
		err = h.pool.Err()
	}
	cancel()
	<-done
	if !strings.Contains(err.Error(), "head unavailable") {
		t.Fatalf("unreadable head reported as: %v", err)
	}
}

func TestIdleAccountsAreReconciledPeriodically(t *testing.T) {
	h := newHarness(t, 1, nil)
	h.warm()
	// The nonce moves without the pool having sent anything.
	h.chain.nonces[h.addrs[0]] = 9
	h.mine(reconcileBlocks-1, 0)
	if s := h.status(h.addrs[0]); s.Nonce != 5 {
		t.Fatalf("idle account read before the reconcile round: %+v", s)
	}
	h.mine(1, 0)
	if s := h.status(h.addrs[0]); s.Nonce != 9 {
		t.Fatalf("idle account not reconciled: %+v", s)
	}
}

func TestRunFollowsHeadsByPollingOrSubscription(t *testing.T) {
	for name, subscribe := range map[string]bool{"polling": false, "subscription": true} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, 1, func(c *Config) { c.PollInterval = 2 * time.Millisecond })
			client := h.client
			if subscribe {
				server := rpc.NewServer()
				if err := server.RegisterName("eth", subscribableChain{h.chain}); err != nil {
					t.Fatal(err)
				}
				client = rpc.DialInProc(server)
				t.Cleanup(func() { client.Close(); server.Stop() })
			}
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { done <- h.pool.Run(ctx, client) }()
			deadline := time.After(10 * time.Second)
			for ready := false; !ready; {
				h.chain.mine()
				select {
				case <-h.pool.Ready():
					ready = true
				case <-deadline:
					t.Fatal("pool did not become ready")
				case <-time.After(10 * time.Millisecond):
				}
			}
			if number, _ := h.pool.Head(); number < startBlock+h.pool.warmup {
				t.Fatalf("ready at head %d", number)
			}
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("Run returned %v", err)
			}
		})
	}
}

func TestBlockTimeInMilliseconds(t *testing.T) {
	milli := hexutil.Uint64(1_700_000_000_123)
	for name, c := range map[string]struct {
		h    head
		want int64
	}{
		"milliTimestamp field": {head{Time: 1_700_000_000, MilliTime: &milli}, 1_700_000_000_123},
		"BEP-520 mixHash":      {head{Time: 1_700_000_000, MixDigest: common.BigToHash(big.NewInt(900))}, 1_700_000_000_900},
		"random mixHash":       {head{Time: 1_700_000_000, MixDigest: common.HexToHash("0x8f00000000000000000000000000000000000000000000000000000000000001")}, 1_700_000_000_000},
		"seconds only":         {head{Time: 1_700_000_000}, 1_700_000_000_000},
	} {
		if got := c.h.millis(); got != c.want {
			t.Errorf("%s: %d, want %d", name, got, c.want)
		}
	}
}

func TestNewValidatesConfiguration(t *testing.T) {
	signer := func(_ common.Address, tx *types.Transaction) (*types.Transaction, error) { return tx, nil }
	account := &bind.TransactOpts{From: common.HexToAddress("0xa1"), Signer: signer}
	valid := Config{Accounts: []*bind.TransactOpts{account}, ValidBlocks: 7, BlockInterval: 450 * time.Millisecond, CutoffLead: 200 * time.Millisecond}
	if _, err := New(valid); err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*Config){
		"no accounts":         func(c *Config) { c.Accounts = nil },
		"account twice":       func(c *Config) { c.Accounts = []*bind.TransactOpts{account, account} },
		"no signer":           func(c *Config) { c.Accounts = []*bind.TransactOpts{{From: account.From}} },
		"valid blocks zero":   func(c *Config) { c.ValidBlocks = 0 },
		"beyond oracle limit": func(c *Config) { c.ValidBlocks = 8 },
		"no interval":         func(c *Config) { c.BlockInterval = 0 },
		"cut-off not inside":  func(c *Config) { c.CutoffLead = 450 * time.Millisecond },
		"negative balance":    func(c *Config) { c.MinBalance = big.NewInt(-1) },
	} {
		c := valid
		edit(&c)
		if _, err := New(c); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	p, _ := New(valid)
	if err := p.Run(t.Context(), nil); err == nil {
		t.Fatal("Run without a client")
	}
}
