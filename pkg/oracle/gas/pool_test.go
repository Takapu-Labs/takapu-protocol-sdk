package gas

import (
	"context"
	"errors"
	"math/big"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	exec "github.com/Takapu-Labs/takapu-protocol-sdk/v2/internal/execution"
	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

var publicPhrase = strings.Repeat("abandon ", 11) + "about"

func TestDerivedPayers(t *testing.T) {
	short, err := DerivePayers(publicPhrase, 1, 31337)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := DerivePayers(publicPhrase, 3, 31337)
	if err != nil {
		t.Fatal(err)
	}
	if short[0].From != keys[0].From || keys[0].From.Hex() != "0x9858EfFD232B4033E47d90003D41EC34EcaEda94" || keys[2].From.Hex() != "0xb6716976A3ebe8D39aCEB04372f22Ff8e6802D7A" {
		t.Fatal("BIP44 address mismatch")
	}
	if _, err = DerivePayers(strings.Repeat("abandon ", 12), 1, 31337); err == nil || strings.Contains(err.Error(), "abandon") {
		t.Fatal("bad checksum or secret leaked")
	}
	if _, err = NewGasPool(keys, keys[0].From, big.NewInt(0)); err == nil {
		t.Fatal("frame key reused")
	}
	if _, err = NewGasPool(append(keys, keys[0]), common.Address{}, big.NewInt(0)); err == nil {
		t.Fatal("duplicate payer")
	}
}

type gasChain struct {
	fork           byte // historic headers change only on an explicit reorg
	nonce, pending uint64
	balance        int64
	receipts       map[common.Hash]*types.Receipt
	problem        error
}

func (g gasChain) NonceAt(context.Context, common.Address, *big.Int) (uint64, error) {
	return g.nonce, nil
}

func (g gasChain) PendingNonceAt(context.Context, common.Address) (uint64, error) {
	return g.pending, nil
}

func (g gasChain) BalanceAt(context.Context, common.Address, *big.Int) (*big.Int, error) {
	return big.NewInt(g.balance), nil
}

func (g gasChain) TransactionReceipt(_ context.Context, h common.Hash) (*types.Receipt, error) {
	if g.problem != nil {
		return nil, g.problem
	}
	if r := g.receipts[h]; r != nil {
		copy := *r
		if r.BlockHash == (common.Hash{}) && r.BlockNumber != nil {
			header, _ := g.HeaderByNumber(context.Background(), r.BlockNumber)
			copy.BlockHash = header.Hash()
		}
		return &copy, nil
	}
	return nil, ethereum.NotFound
}

func testPool(t testing.TB, n int) *GasPool {
	t.Helper()
	opts, err := DerivePayers(publicPhrase, n, 31337)
	if err != nil {
		t.Fatal(err)
	}
	p, err := NewGasPool(opts, common.Address{}, big.NewInt(50))
	if err != nil {
		t.Fatal(err)
	}
	p.Reconcile(t.Context(), gasChain{balance: 100}, 10)
	return p
}

func reserve(t *testing.T, p *GasPool, slot uint8, head uint64) *Lease {
	t.Helper()
	l, err := p.Acquire(slot, head, head)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestReplacementOutcomes(t *testing.T) {
	for status, want := range []string{"reverted", "included"} {
		p := testPool(t, 1)
		original := reserve(t, p, 0, 10)
		if IsReplacement(original) {
			t.Fatal("fresh lease reported as replacement")
		}
		original.Finish(common.Hash{1}, 11)
		replacement := reserve(t, p, 0, 10)
		if !IsReplacement(replacement) || replacement.Payer.From != original.Payer.From || replacement.Payer.Nonce.Sign() != 0 {
			t.Fatal("wrong replacement")
		}
		replacement.Finish(common.Hash{2}, 11)
		reserve(t, p, 0, 10).Finish(common.Hash{}, 0)
		if _, err := p.Acquire(1, 10, 10); !errors.Is(err, ErrNoPayer) {
			t.Fatal("rejection freed old candidate")
		}
		chain := gasChain{balance: 100, nonce: 1, pending: 1, problem: context.DeadlineExceeded}
		if st := p.Reconcile(t.Context(), chain, 11)[0]; st.State != "rpc unavailable" {
			t.Fatal(st)
		}
		chain.problem = nil
		if st := p.Reconcile(t.Context(), chain, 11)[0]; st.State != "unexplained nonce" {
			t.Fatal(st)
		}
		chain.receipts = map[common.Hash]*types.Receipt{{1}: {TxHash: common.Hash{1}, BlockNumber: big.NewInt(11), Status: uint64(status)}}
		if st := p.Reconcile(t.Context(), chain, 12)[0]; st.Outcome != want || st.State != "ready" {
			t.Fatal(st)
		}
		if l := reserve(t, p, 1, 12); l.Payer.Nonce.Uint64() != 1 {
			t.Fatal("wrong nonce after execution")
		}
	}
}

func TestPendingAndExpiry(t *testing.T) {
	p := testPool(t, 1)
	reserve(t, p, 0, 10).Finish(common.Hash{3}, 11)
	if st := p.Reconcile(t.Context(), gasChain{balance: 100, pending: 1}, 11)[0]; st.State != "pending nonce" || st.Outcome != "" {
		t.Fatal(st)
	}
	if _, err := p.Acquire(1, 11, 11); err == nil {
		t.Fatal("reused pending payer")
	}
	if st := p.Reconcile(t.Context(), gasChain{balance: 1}, 17)[0]; st.Outcome != "expired" || st.State != "insufficient gas" {
		t.Fatal(st)
	}
	if st := p.Reconcile(t.Context(), gasChain{balance: 80}, 18)[0]; st.State != "ready" {
		t.Fatal(st)
	}
	if reserve(t, p, 1, 18).Payer.Nonce.Sign() != 0 {
		t.Fatal("expired transaction consumed nonce")
	}
}

func TestConcurrentLeases(t *testing.T) {
	p := testPool(t, 3)
	acquired := make(chan *Lease, 24)
	var wg sync.WaitGroup
	for i := range 24 {
		wg.Go(func() {
			if l, err := p.Acquire(uint8(i), 10, 10); err == nil {
				acquired <- l
			}
		})
	}
	wg.Wait()
	close(acquired)
	seen := map[common.Address]bool{}
	for l := range acquired {
		if seen[l.Payer.From] {
			t.Fatal("double lease")
		}
		seen[l.Payer.From] = true
	}
	if len(seen) != 3 {
		t.Fatal(len(seen))
	}
}

type delayedReader struct {
	gasChain
	started, done chan struct{}
}

func (d delayedReader) BalanceAt(context.Context, common.Address, *big.Int) (*big.Int, error) {
	close(d.started)
	<-d.done
	return big.NewInt(0), nil
}

func TestLateAccountObservation(t *testing.T) {
	p := testPool(t, 1)
	hash := common.Hash{6}
	reserve(t, p, 0, 10).Finish(hash, 11)
	d := delayedReader{started: make(chan struct{}), done: make(chan struct{})}
	d.nonce, d.pending = 1, 1
	d.receipts = map[common.Hash]*types.Receipt{hash: {TxHash: hash, BlockNumber: big.NewInt(10), Status: 1}}
	results := make(chan []GasStatus, 1)
	go func() { results <- p.Reconcile(t.Context(), d, 10) }()
	<-d.started
	reserve(t, p, 0, 10).Finish(common.Hash{7}, 11)
	close(d.done)
	st := (<-results)[0]
	if st.State != "superseded" || st.Outcome != "" || st.Nonce != 0 || len(st.Consumed)+len(st.Corrections) != 0 ||
		st.Address != p.accounts[0].payer.From || st.Balance == nil || st.Balance.Sign() != 0 {
		t.Fatal("late result applied", st)
	}
	if _, err := p.Acquire(1, 10, 10); err == nil {
		t.Fatal("lost an in-flight lease")
	}
	reserve(t, p, 0, 10)
}

func TestCostAndLateReceipt(t *testing.T) {
	p := testPool(t, 2)
	l := reserve(t, p, 1, 10)
	if l.CoversCost(big.NewInt(101)) {
		t.Fatal("cost exceeds balance")
	}
	l.Finish(common.Hash{}, 0)
	backup := reserve(t, p, 1, 10)
	if backup.Payer.From == l.Payer.From {
		t.Fatal("did not rotate")
	}
	backup.Finish(common.Hash{9}, 11)
	g := gasChain{balance: 120, nonce: 1, pending: 1}
	if st := p.Reconcile(t.Context(), g, 12)[1]; st.State != "unexplained nonce" {
		t.Fatal(st)
	}
	g.receipts = map[common.Hash]*types.Receipt{{9}: {TxHash: common.Hash{9}, BlockNumber: big.NewInt(11), Status: 1}}
	states := p.Reconcile(t.Context(), g, 13)
	if states[1].Outcome != "included" || states[0].State != "unexplained nonce" {
		t.Fatal(states)
	}
	if reserve(t, p, 1, 13).Payer.From != backup.Payer.From {
		t.Fatal("untracked nonce used")
	}
}

func TestContentionAcrossDeadlines(t *testing.T) {
	p := testPool(t, 1)
	g := gasChain{balance: 100}
	for h := uint64(10); h < 150; h += 7 {
		winner := uint8(h % 2)
		if h > 10 {
			p.Reconcile(t.Context(), g, h)
			if _, err := p.Acquire(1-winner, h, h); err == nil {
				t.Fatal("previous slot overtook waiting slot", h)
			}
		}
		reserve(t, p, winner, h).Finish(common.Hash{byte(h)}, h+1)
		if _, err := p.Acquire(1-winner, h, h); err == nil {
			t.Fatal("shared live nonce")
		}
	}
}

type pendingReader struct {
	gasChain
	address common.Address
}

func (g pendingReader) PendingNonceAt(_ context.Context, addr common.Address) (uint64, error) {
	if addr == g.address {
		return 1, nil
	}
	return 0, nil
}

func TestPendingIsolation(t *testing.T) {
	p := testPool(t, 2)
	l := reserve(t, p, 7, 10)
	l.Finish(common.Hash{1}, 11)
	g := pendingReader{gasChain{balance: 100}, l.Payer.From}
	p.Reconcile(t.Context(), g, 16)
	spare := reserve(t, p, 7, 16)
	if spare.Payer.From == l.Payer.From {
		t.Fatal("pending payer reused")
	}
	spare.Finish(common.Hash{}, 0)
	states := p.Reconcile(t.Context(), g, 17)
	if states[0].State != "pending nonce" || reserve(t, p, 7, 17).Payer.From == l.Payer.From {
		t.Fatal("expected isolated account and spare", states)
	}
}

type failedNonceRead struct{ gasChain }

func (failedNonceRead) NonceAt(context.Context, common.Address, *big.Int) (uint64, error) {
	return 0, context.DeadlineExceeded
}

func TestEstimateExpires(t *testing.T) {
	p := testPool(t, 1)
	l := reserve(t, p, 1, 10)
	l.CoversCost(big.NewInt(150))
	l.Finish(common.Hash{}, 0)
	g := gasChain{balance: 100}
	if st := p.ReconcileAccount(t.Context(), g, 10, 0); st.State != "insufficient gas" {
		t.Fatal("same block lost its shortfall", st)
	}
	if st := p.ReconcileAccount(t.Context(), failedNonceRead{g}, 11, 0); st.State != "rpc unavailable" {
		t.Fatal(st)
	}
	p.ReconcileAccount(t.Context(), g, 11, 0)
	if !reserve(t, p, 1, 11).CoversCost(big.NewInt(70)) {
		t.Fatal("stale cost")
	}
}

func (g gasChain) HeaderByNumber(_ context.Context, n *big.Int) (*types.Header, error) {
	h := &types.Header{Number: big.NewInt(0), Extra: []byte{g.fork}}
	for i := int64(1); i <= n.Int64(); i++ {
		h = &types.Header{Number: big.NewInt(i), Extra: []byte{g.fork}, ParentHash: h.Hash()}
	}
	return h, nil
}

func TestRefreshAfterBusyHead(t *testing.T) {
	p := testPool(t, 1)
	l := reserve(t, p, 0, 10)
	if state := p.Reconcile(t.Context(), gasChain{balance: 100}, 11)[0].State; state != "busy" {
		t.Fatal(state)
	}
	l.Finish(common.Hash{}, 0)
	select {
	case <-p.RefreshNeeded():
		p.Reconcile(t.Context(), gasChain{balance: 100}, 11)
		reserve(t, p, 1, 11)
	default:
		t.Fatal("missed refresh after lease completion")
	}
}

type payerChain struct {
	gasChain
	first common.Address
}

func (g payerChain) NonceAt(_ context.Context, a common.Address, _ *big.Int) (uint64, error) {
	if a == g.first {
		return g.nonce, nil
	}
	return 0, nil
}

func (g payerChain) PendingNonceAt(_ context.Context, a common.Address) (uint64, error) {
	if a == g.first {
		return g.pending, nil
	}
	return 0, nil
}

func (g payerChain) BalanceAt(_ context.Context, a common.Address, _ *big.Int) (*big.Int, error) {
	if a == g.first {
		return big.NewInt(100), nil
	}
	return big.NewInt(1000), nil
}

func TestRotateAfterShortfall(t *testing.T) {
	p := testPool(t, 2)
	g := payerChain{gasChain{}, p.accounts[0].payer.From}
	for h := uint64(11); h < 21; h++ {
		p.Reconcile(t.Context(), g, h)
		l := reserve(t, p, 0, h)
		ok := l.CoversCost(big.NewInt(150))
		l.Finish(common.Hash{}, 0)
		if h > 11 && !ok {
			t.Fatal("short account preferred over funded spare", h)
		}
	}
}

func TestReceiptProgressAcrossTimeouts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := testPool(t, 1)
		for i := 1; i <= 100; i++ {
			reserve(t, p, 1, 10).Finish(common.Hash{byte(i)}, 11)
		}
		hash := common.Hash{1}
		g := slowChain{gasChain{balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{hash: {TxHash: hash, BlockNumber: big.NewInt(11), Status: 1}}}}
		for h := uint64(11); h < 16; h++ {
			ctx, stop := context.WithTimeout(t.Context(), 200*time.Millisecond)
			st := p.Reconcile(ctx, g, h)[0]
			stop()
			if st.Outcome == "included" {
				if reserve(t, p, 2, h).Payer.Nonce.Uint64() != 1 {
					t.Fatal("wrong nonce")
				}
				return
			}
			if _, err := p.Acquire(2, h, h); err == nil || st.State == "ready" {
				t.Fatal("unproven nonce must quarantine payer", st)
			}
		}
		t.Fatal("earliest winner unreachable")
	})
}

func TestGraceIgnoresOldHeads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := testPool(t, 1)
		reserve(t, p, 0, 10).Finish(common.Hash{1}, 11)
		for i := range 12 {
			p.Acquire(uint8(i+1), 10, 10)
		}
		p.Reconcile(t.Context(), gasChain{balance: 100}, 17)
		for range 2 {
			p.Acquire(3, 10, 10)
			if _, err := p.Acquire(0, 17, 17); err == nil {
				t.Fatal("skipped grace")
			}
			time.Sleep(50 * time.Millisecond)
		}
		p.Acquire(3, 10, 10)
		reserve(t, p, 0, 17)
	})
}

func TestExpiredHistoryBound(t *testing.T) {
	p := testPool(t, 1)
	for i := range maxExpiredHashes + 5 {
		reserve(t, p, 0, 10).Finish(common.BigToHash(big.NewInt(int64(i+1))), 12)
	}
	g := gasChain{balance: 100}
	p.Reconcile(t.Context(), g, 17)
	if len(p.accounts[0].hashes) != maxExpiredHashes {
		t.Fatal("unbounded expired history")
	}
	hash := common.BigToHash(big.NewInt(maxExpiredHashes + 5))
	g.nonce, g.pending = 1, 1
	g.receipts = map[common.Hash]*types.Receipt{hash: {TxHash: hash, BlockNumber: big.NewInt(18)}}
	if st := p.Reconcile(t.Context(), g, 18)[0]; st.Outcome != "reverted" || st.State != "ready" {
		t.Fatal(st)
	}
}

type timedChain struct{ gasChain }

func (g timedChain) TransactionReceipt(ctx context.Context, h common.Hash) (*types.Receipt, error) {
	if h[0] == 5 {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return g.gasChain.TransactionReceipt(ctx, h)
}

func TestStuckReceiptDoesNotHideOlderWinner(t *testing.T) {
	p := testPool(t, 1)
	for i := byte(1); i <= 5; i++ {
		reserve(t, p, 0, 10).Finish(common.Hash{i}, 12)
	}
	g := timedChain{gasChain{nonce: 1, pending: 1, balance: 100, receipts: map[common.Hash]*types.Receipt{{1}: {TxHash: common.Hash{1}, Status: 1, BlockNumber: big.NewInt(11)}}}}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	st := p.Reconcile(ctx, g, 11)[0]
	cancel()
	if st.State != "rpc unavailable" || st.Nonce != 0 {
		t.Fatal(st)
	}
	if _, err := p.Acquire(1, 11, 11); err == nil {
		t.Fatal("released without receipt")
	}
	if st = p.Reconcile(t.Context(), g, 12)[0]; st.Outcome != "included" || st.Nonce != 1 {
		t.Fatal(st)
	}
	if lease := reserve(t, p, 1, 12); lease.Payer.Nonce.Uint64() != 1 {
		t.Fatal("wrong recovered nonce")
	}
}

func TestPartialReceiptBatchGetsFullBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := testPool(t, 1)
		for i := byte(1); i <= 8; i++ {
			reserve(t, p, 0, 10).Finish(common.Hash{i}, 12)
		}
		hash := common.Hash{1}
		g := slowChain{gasChain{nonce: 1, pending: 1, balance: 100, receipts: map[common.Hash]*types.Receipt{hash: {TxHash: hash, Status: 1, BlockNumber: big.NewInt(11)}}}}
		// Each batch takes 25 ms. An unconditional advance after 40 ms
		// would wrap to the newest four every time and skip the winner.
		for head := uint64(11); head <= 12; head++ {
			ctx, stop := context.WithTimeout(t.Context(), 40*time.Millisecond)
			st := p.Reconcile(ctx, g, head)[0]
			stop()
			if head == 11 && st.State != "rpc unavailable" || head == 12 && (st.Outcome != "included" || st.Nonce != 1) {
				t.Fatal(head, st)
			}
		}
	})
}

// A stale binding cannot be reused until a fresh poll even after the writer exits.
func TestBoundReleaseWakesEverySubscriber(t *testing.T) {
	p := testPool(t, 1)
	l := reserve(t, p, 0, 10)
	ready := []<-chan struct{}{p.Availability(), p.Availability()}
	if state := p.Reconcile(t.Context(), gasChain{balance: 100}, 11)[0].State; state != "busy" {
		t.Fatal(state)
	}
	l.Finish(common.HexToHash("0x01"), 12)
	for _, ch := range ready {
		select {
		case <-ch:
		default:
			t.Fatal("missed stale binding release")
		}
	}
	if _, err := p.Acquire(1, 11, 12); err == nil {
		t.Fatal("stale nonce leased before reconciliation")
	}
	next := p.Availability()
	select {
	case <-next:
		t.Fatal("previous generation woke a new subscriber")
	default:
	}
	if state := p.Reconcile(t.Context(), gasChain{balance: 100}, 11)[0].State; state != "in flight" {
		t.Fatal(state)
	}
	if _, err := p.Acquire(1, 11, 12); err == nil {
		t.Fatal("live binding lost")
	}
}

// The speculative read can fail before a node indexes the next height.
// A live monitor joining that request must retain its own retry budget.
type previewChain struct {
	gasChain
	calls   atomic.Int32
	release chan struct{}
	fail    bool
}

func (g *previewChain) BalanceAt(ctx context.Context, addr common.Address, block *big.Int) (*big.Int, error) {
	if g.calls.Add(1) == 1 {
		<-g.release
		if g.fail {
			return nil, ethereum.NotFound
		}
	}
	return g.gasChain.BalanceAt(ctx, addr, block)
}

func TestPreviewDoesNotOwnNonceOrHeight(t *testing.T) {
	for _, scenario := range []string{"joined", "not indexed", "lease changed", "abandoned"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := testPool(t, 1)
				g := &previewChain{gasChain: gasChain{balance: 200}, release: make(chan struct{}), fail: scenario == "not indexed"}
				speculative := context.WithValue(t.Context(), exec.PreviewHeight{}, uint64(11))
				monitor := context.WithValue(t.Context(), exec.PreviewHeight{}, uint64(0))
				done := make(chan GasStatus, 1)
				go func() { done <- p.ReconcileAccount(speculative, g, 11, 0) }()
				synctest.Wait()
				if scenario == "lease changed" || scenario == "abandoned" {
					l := reserve(t, p, 0, 10)
					if l.Balance.Int64() != 100 {
						t.Fatal("preview contributed a balance")
					}
					l.Finish(common.Hash{}, 0)
				}
				status := make(chan GasStatus, 1)
				if scenario != "abandoned" {
					go func() { status <- p.ReconcileAccount(monitor, g, 11, 0) }()
				}
				synctest.Wait()
				close(g.release)
				if st := <-done; st.State != "busy" || len(st.Consumed) > 0 {
					t.Fatalf("preview published %+v", st)
				}
				if scenario == "abandoned" {
					l := reserve(t, p, 0, 10)
					defer l.Finish(common.Hash{}, 0)
					if l.Balance.Int64() != 100 {
						t.Fatal("abandoned preview committed")
					}
					return
				}
				st := <-status
				want := int32(2)
				if scenario == "joined" {
					want = 1
				}
				if st.State != "ready" || g.calls.Load() != want {
					t.Fatalf("status=%+v reads=%d want=%d", st, g.calls.Load(), want)
				}
				l := reserve(t, p, 0, 11)
				defer l.Finish(common.Hash{}, 0)
				if l.Balance.Int64() != 200 || l.Payer.Nonce.Sign() != 0 {
					t.Fatal("incorrect payer snapshot")
				}
			})
		})
	}
}

// A delayed poll for H must not reopen a payer after H+1 retreats to a different H.
type retreatChain struct{ gasChain }

func (g retreatChain) HeaderByNumber(context.Context, *big.Int) (*types.Header, error) {
	return &types.Header{Number: big.NewInt(11)}, nil
}

func TestRetreatInvalidatesDelayedPoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := testPool(t, 2)
		stale := &previewChain{gasChain: gasChain{balance: 200}, release: make(chan struct{})}
		done := make(chan GasStatus, 1)
		go func() { done <- p.ReconcileAccount(t.Context(), stale, 11, 0) }()
		synctest.Wait()
		chain := retreatChain{gasChain{balance: 0}}
		for _, h := range []uint64{12, 11} {
			if s := p.ReconcileAccount(t.Context(), chain, h, 1); s.State != "insufficient gas" {
				t.Fatal(s)
			}
		}
		close(stale.release)
		s := <-done
		if l, err := p.Acquire(0, 11, 11); err == nil {
			t.Fatalf("stale balance %s leased after retreat, state=%s", l.Balance, s.State)
		}
		if s.State != "superseded" {
			t.Fatalf("old poll committed: %+v", s)
		}
		chain.balance = 300
		if s = p.ReconcileAccount(t.Context(), chain, 11, 0); s.State != "ready" {
			t.Fatal(s)
		}
		l := reserve(t, p, 0, 11)
		defer l.Finish(common.Hash{}, 0)
		if l.Balance.Int64() != 300 {
			t.Fatal(l.Balance)
		}
	})
}

// A lease may survive an advance and retreat to its original height. The
// monitor then needs a wake even if the old request may have been delivered.
func TestRetreatDuringLease(t *testing.T) {
	p := testPool(t, 1)
	g := retreatChain{gasChain{balance: 200}}
	p.Reconcile(t.Context(), g, 11)
	l := reserve(t, p, 0, 11)
	for _, h := range []uint64{12, 11} {
		if s := p.ReconcileAccount(t.Context(), g, h, 0); s.State != "busy" {
			t.Fatal(s)
		}
	}
	wake := p.Availability()
	l.Finish(common.Hash{1}, 13)
	select {
	case <-wake:
	default:
		t.Fatal("monitor still waiting for the old lease")
	}
	if s := p.ReconcileAccount(t.Context(), g, 11, 0); s.State != "in flight" {
		t.Fatal(s)
	}
	if _, err := p.Acquire(1, 11, 12); err == nil {
		t.Fatal("released live nonce")
	}
}

// Expiry is relative to the canonical height. A later, unused lease may
// already have replaced the slot and window recorded on the account.
func TestExpiredNonceAfterRetreat(t *testing.T) {
	for _, tc := range []struct {
		name           string
		expiry         uint64
		reuse, pending bool
	}{
		{"signed lifetime", 17, false, false}, {"trusted deadline", 12, false, false}, {"unused lease", 17, true, false}, {"pending clears", 12, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testPool(t, 1)
			if tc.expiry == 12 {
				p.TrustRelayerDeadline()
			}
			reserve(t, p, 0, 10).Finish(common.Hash{3}, 12)
			g := retreatChain{gasChain{balance: 100}}
			if st := p.Reconcile(t.Context(), g, tc.expiry)[0]; st.Outcome != "expired" {
				t.Fatal(st)
			}
			if tc.reuse {
				reserve(t, p, 1, tc.expiry).Finish(common.Hash{}, 0)
			}
			if tc.pending {
				g.pending = 1
				if st := p.Reconcile(t.Context(), g, 11)[0]; st.State != "pending nonce" {
					t.Fatal(st)
				}
				g.pending = 0
			}
			if st := p.Reconcile(t.Context(), g, 11)[0]; st.State != "nonce protected" {
				t.Fatal(st)
			}
			for _, slot := range []uint8{0, 1, 2} {
				if l, err := p.Acquire(slot, 11, tc.expiry); err != ErrNoPayer {
					t.Fatalf("slot %d leased %v: %v", slot, l, err)
				}
				p.CancelWait(slot, tc.expiry)
			}
			if st := p.Reconcile(t.Context(), g, tc.expiry)[0]; st.State != "ready" || st.Nonce != 0 {
				t.Fatal(st)
			}
			reserve(t, p, 2, tc.expiry).Finish(common.Hash{}, 0)
		})
	}
}

type countedHeaders struct {
	gasChain
	latest, pinned atomic.Int32
}

func (g *countedHeaders) HeaderByNumber(ctx context.Context, n *big.Int) (*types.Header, error) {
	if n == nil {
		g.latest.Add(1)
		n = big.NewInt(9)
	} else {
		g.pinned.Add(1)
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(10 * time.Millisecond):
	}
	return g.gasChain.HeaderByNumber(ctx, n)
}

// Only overlapping reads may share a result. A later observation must read again.
func TestSharedPoolHeaders(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const size = 8
		p := testPool(t, size)
		g := &countedHeaders{gasChain: gasChain{balance: 100, receipts: map[common.Hash]*types.Receipt{}}}
		for _, st := range p.Reconcile(t.Context(), g, 9) {
			if st.State != "ready" {
				t.Fatal(st)
			}
		}
		if g.latest.Load() != 1 {
			t.Fatalf("retreat reads %d", g.latest.Load())
		}
		for i := range size {
			hash := common.Hash{byte(i + 1)}
			reserve(t, p, uint8(i), 9).Finish(hash, 11)
			g.receipts[hash] = &types.Receipt{TxHash: hash, BlockNumber: big.NewInt(10), Status: 1}
		}
		g.nonce, g.pending = 1, 1
		for i, st := range p.Reconcile(t.Context(), g, 10) {
			if st.State != "ready" || len(st.Consumed) != 1 || st.Consumed[0].TxHash != (common.Hash{byte(i + 1)}) {
				t.Fatal(i, st)
			}
		}
		if g.pinned.Load() != 1 {
			t.Fatalf("confirmation reads %d", g.pinned.Load())
		}
		for _, st := range p.Reconcile(t.Context(), g, 10) {
			if st.State != "ready" || len(st.Consumed) != 0 {
				t.Fatal(st)
			}
		}
		if g.pinned.Load() != 2 {
			t.Fatalf("historical reads %d", g.pinned.Load())
		}
	})
}

// Monitor workers can have different deadlines. Cancellation of the first
// reader must not block a peer or force it to accept an unverified retreat.
func TestMonitorHeaderLifetime(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		cancelOwner, changeRevision bool
		calls                       int32
	}{
		{name: "shared", calls: 1},
		{name: "owner canceled", cancelOwner: true, calls: 2},
		{name: "new revision", changeRevision: true, calls: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := testPool(t, 2)
				g := &countedHeaders{gasChain: gasChain{balance: 100}}
				ctx := context.WithValue(t.Context(), exec.MonitorRevision{}, uint64(1))
				first, stop := context.WithCancel(ctx)
				defer stop()
				owner, peer := make(chan GasStatus, 1), make(chan GasStatus, 1)
				go func() { owner <- p.ReconcileAccount(first, g, 9, 0) }()
				synctest.Wait()
				if tc.changeRevision {
					ctx = context.WithValue(ctx, exec.MonitorRevision{}, uint64(2))
				}
				go func() { peer <- p.ReconcileAccount(ctx, g, 9, 1) }()
				synctest.Wait()
				if tc.cancelOwner {
					stop()
				}
				got := <-peer
				initial := <-owner
				if got.State != "ready" || g.latest.Load() != tc.calls || tc.cancelOwner && initial.State != "busy" {
					t.Fatal(got, initial, g.latest.Load())
				}
				l := reserve(t, p, 0, 9)
				l.Finish(common.Hash{}, 0)
			})
		})
	}
}
