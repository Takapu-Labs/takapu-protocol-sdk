package gas

import (
	"context"
	"math/big"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

func TestInvalidIndexedReceiptCannotConsumeNonce(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result *types.Receipt
	}{
		{"mismatched hash", &types.Receipt{TxHash: common.Hash{2}, BlockNumber: big.NewInt(11), Status: 1}},
		{"missing block", &types.Receipt{TxHash: common.Hash{1}, Status: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testPool(t, 1)
			hash := common.Hash{1}
			reserve(t, p, 0, 10).Finish(hash, 12)
			g := gasChain{nonce: 1, pending: 1, balance: 100, receipts: map[common.Hash]*types.Receipt{hash: tc.result}}
			st := p.ReconcileAccount(t.Context(), g, 11, 0)
			if len(st.Consumed) > 0 || st.Nonce != 0 || st.State == "ready" {
				t.Fatal("unverified execution published", st)
			}
			if _, e := p.Acquire(1, 11, 11); e == nil {
				t.Fatal("reserved nonce released")
			}
			g.receipts[hash] = &types.Receipt{TxHash: hash, BlockNumber: big.NewInt(11), Status: 1}
			st = p.ReconcileAccount(t.Context(), g, 12, 0)
			if len(st.Consumed) != 1 || st.Consumed[0].TxHash != hash || st.Nonce != 1 || st.State != "ready" {
				t.Fatal("failed after index recovery", st)
			}
		})
	}
}

// A load-balanced RPC can briefly serve different branches by height.
// Every receipt matches the header returned for its own height, but these
// two headers do not form a chain.
type splitView struct{ gasChain }

func (g splitView) HeaderByNumber(ctx context.Context, n *big.Int) (*types.Header, error) {
	if n.Uint64() == 20 {
		g.fork--
	}
	return g.gasChain.HeaderByNumber(ctx, n)
}

func TestRollbackRequiresConnectedReplacementBlock(t *testing.T) {
	p := testPool(t, 1)
	hash := common.Hash{1}
	reserve(t, p, 0, 10).Finish(hash, 12)
	original := gasChain{balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{
		hash: {TxHash: hash, BlockNumber: big.NewInt(11), Status: 1},
	}}
	if s := p.ReconcileAccount(t.Context(), original, 11, 0); s.Nonce != 1 || len(s.Consumed) != 1 {
		t.Fatal(s)
	}
	// The only receipt disappears on fork B, but both tip reads still
	// return A20, which descends from the original inclusion at A11.
	fork := gasChain{fork: 1, balance: 100}
	if s := p.ReconcileAccount(t.Context(), splitView{fork}, 20, 0); s.State != "nonce rollback" || s.Nonce != 1 || s.Outcome != "" {
		t.Fatal("disconnected rollback", s)
	}
	if _, err := p.Acquire(1, 20, 20); err != ErrNoPayer {
		t.Fatal("leased a nonce on conflicting branches", err)
	}
	if s := p.ReconcileAccount(t.Context(), original, 20, 0); s.State != "ready" || s.Nonce != 1 || len(s.Consumed)+len(s.Corrections) != 0 {
		t.Fatal("replayed original execution", s)
	}
	if s := p.ReconcileAccount(t.Context(), fork, 20, 0); s.Outcome != "reorg" || s.Nonce != 0 || s.State != "ready" {
		t.Fatal("connected fork did not recover", s)
	}
	if l := reserve(t, p, 1, 20); l.Payer.Nonce.Sign() != 0 {
		t.Fatal("wrong nonce after verified rollback")
	}
}

// The first view lost the receipt. A second view takes over after the
// missing receipt check and can re-include the payment above the fork point.
type retreatView struct {
	gasChain
	switched atomic.Bool
}

func (g *retreatView) NonceAt(context.Context, common.Address, *big.Int) (uint64, error) {
	if g.switched.Load() {
		return g.nonce, nil
	}
	return 0, nil
}

func (g *retreatView) PendingNonceAt(context.Context, common.Address) (uint64, error) {
	if g.switched.Load() {
		return g.pending, nil
	}
	return 0, nil
}

func (g *retreatView) TransactionReceipt(ctx context.Context, hash common.Hash) (*types.Receipt, error) {
	if !g.switched.Swap(true) {
		return nil, ethereum.NotFound
	}
	return g.gasChain.TransactionReceipt(ctx, hash)
}

func TestRetreatRechecksBothNoncesBeforeRelease(t *testing.T) {
	p, g := confirmedHistory(t, 1)
	g.fork++
	g.receipts[common.Hash{1}].BlockNumber = big.NewInt(12)
	// Even if both nonce reads lag, a reappearing receipt vetoes release.
	for _, pair := range [][2]uint64{{0, 1}, {1, 0}, {0, 0}, {1, 1}} {
		view := &retreatView{gasChain: g}
		view.nonce, view.pending = pair[0], pair[1]
		if view.pending != view.nonce {
			view.receipts = nil
		}
		st := p.ReconcileAccount(t.Context(), view, 20, 0)
		if st.Nonce != 1 || st.Outcome != "" || st.State == "ready" || len(st.Corrections)+len(st.Consumed) != 0 {
			t.Fatal("withdrew a disputed nonce", pair, st)
		}
		if _, err := p.Acquire(1, 20, 20); err != ErrNoPayer {
			t.Fatal("leased a disputed nonce", pair, err)
		}
	}
	st := p.ReconcileAccount(t.Context(), g, 20, 0)
	if st.State != "ready" || st.Nonce != 1 || len(st.Consumed) != 0 || len(st.Corrections) != 1 ||
		st.Corrections[0].Previous.Height != 11 || st.Corrections[0].Canonical.Height != 12 {
		t.Fatal("expected a correction without a second consumption", st)
	}
}

func TestResumeNewNonceProofAfterReceiptScan(t *testing.T) {
	for _, fork := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			p := testPool(t, 1)
			for i := byte(1); i <= 13; i++ {
				reserve(t, p, 0, 10).Finish(common.Hash{i}, 12)
			}
			winner := common.Hash{1}
			g := gasChain{balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{
				winner: {TxHash: winner, BlockNumber: big.NewInt(11), Status: 1},
			}}
			poll := func(head uint64) GasStatus {
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
				defer cancel()
				return p.ReconcileAccount(ctx, delayedFork{g, 380 * time.Millisecond}, head, 0)
			}
			// Four receipt batches and one header fit in a poll. The
			// remaining ancestor checks need the following poll.
			if st := poll(14); st.State != "rpc unavailable" || st.Nonce != 0 || len(st.Consumed) != 0 {
				t.Fatal("published an unanchored receipt", st)
			}
			if fork {
				g.fork++
				delete(g.receipts, winner)
				winner = common.Hash{13}
				g.receipts[winner] = &types.Receipt{TxHash: winner, BlockNumber: big.NewInt(12), Status: 1}
				if st := poll(18); st.State == "ready" || len(st.Consumed) != 0 || st.Nonce != 0 {
					t.Fatal("published a cached orphan", st)
				}
			}
			st := poll(22)
			if st.State != "ready" || st.Nonce != 1 || len(st.Consumed) != 1 || st.Consumed[0].TxHash != winner {
				t.Fatal("failed to confirm the canonical winner", st)
			}
		})
	}
}

func TestAbandonedReceiptDoesNotBlockNewWinner(t *testing.T) {
	for _, scenario := range []string{"alternate", "unavailable", "renew"} {
		synctest.Test(t, func(t *testing.T) {
			renew := scenario == "renew"
			p := testPool(t, 1)
			a, b := common.Hash{1}, common.Hash{2}
			reserve(t, p, 0, 10).Finish(a, 12)
			if !renew {
				reserve(t, p, 0, 10).Finish(b, 12)
			}
			g := gasChain{balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{
				a: {TxHash: a, BlockNumber: big.NewInt(11), Status: 1},
			}}
			stalled := int64(12)
			poll := func(head uint64) GasStatus {
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
				defer cancel()
				return p.ReconcileAccount(ctx, suffixFork{gasChain: g, through: 20, stalled: stalled}, head, 0)
			}
			if st := poll(13); st.State != "rpc unavailable" || st.Nonce != 0 || len(st.Consumed) != 0 {
				t.Fatal(st)
			}
			g.fork++
			delete(g.receipts, a)
			if scenario == "unavailable" {
				// Even the provisional receipt's own header is now unavailable.
				stalled = 11
			}
			head := uint64(14)
			if renew {
				g.nonce, g.pending = 0, 0
				if st := poll(17); st.State != "ready" || st.Outcome != "expired" || st.Nonce != 0 {
					t.Fatal(st)
				}
				reserve(t, p, 1, 17).Finish(b, 19)
				g.nonce, g.pending = 1, 1
				head = 18
			}
			g.receipts[b] = &types.Receipt{TxHash: b, BlockNumber: new(big.Int).SetUint64(head), Status: 1}
			st := poll(head)
			if !renew && st.Nonce == 0 && len(st.Consumed) == 0 {
				st = poll(head + 1)
			}
			if st.State != "ready" || st.Nonce != 1 || len(st.Consumed) != 1 || st.Consumed[0].TxHash != b {
				t.Fatal("abandoned receipt blocked the new winner", scenario, st)
			}
		})
	}
}

func TestDisplacedReceiptsCommitOnOneBranch(t *testing.T) {
	for _, mode := range []string{"mixed", "missing"} {
		t.Run(mode, func(t *testing.T) {
			p := testPool(t, 1)
			h0, h1 := common.Hash{1}, common.Hash{2}
			reserve(t, p, 0, 10).Finish(h0, 12)
			g := gasChain{balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{h0: {TxHash: h0, BlockNumber: big.NewInt(11), Status: 1}}}
			if s := p.ReconcileAccount(t.Context(), g, 11, 0); s.Nonce != 1 {
				t.Fatal(s)
			}
			reserve(t, p, 1, 11).Finish(h1, 13)
			delete(g.receipts, h0)
			g.nonce, g.pending, g.fork = 0, 0, 1
			if s := p.ReconcileAccount(t.Context(), g, 19, 0); s.Outcome != "reorg" {
				t.Fatal(s)
			}
			g.nonce, g.pending = 2, 2
			g.receipts[h0] = &types.Receipt{TxHash: h0, BlockNumber: big.NewInt(20)}
			second := &types.Receipt{TxHash: h1, BlockNumber: big.NewInt(21), Status: 1}
			var node GasReader = g
			if mode == "mixed" {
				stale, _ := gasChain{}.HeaderByNumber(t.Context(), big.NewInt(20))
				g.receipts[h0].BlockHash = stale.Hash()
				g.receipts[h1] = second
				node = splitView{g}
			}
			if s := p.ReconcileAccount(t.Context(), node, 21, 0); s.Nonce != 0 || len(s.Consumed) != 0 || s.State == "ready" {
				t.Fatalf("published incomplete or mixed history: %+v", s)
			}
			if _, err := p.Acquire(2, 21, 21); err == nil {
				t.Fatal("unexpected lease")
			}
			g.receipts[h0].BlockHash = common.Hash{}
			g.receipts[h1] = second
			s := p.ReconcileAccount(t.Context(), g, 22, 0)
			if s.State != "ready" || s.Nonce != 2 || len(s.Consumed) != 2 || s.Consumed[0].TxHash != h0 || s.Consumed[0].Outcome != "reverted" || s.Consumed[1].TxHash != h1 || s.Consumed[1].Outcome != "included" {
				t.Fatalf("wrong recovery: %+v", s)
			}
			if s := p.ReconcileAccount(t.Context(), g, 22, 0); len(s.Consumed) != 0 || len(s.Corrections) != 0 {
				t.Fatal("duplicate execution", s)
			}
		})
	}
}

// A normal nonce increment can straddle a fork before the RPC ever
// reports a rollback. Anchoring only the newest receipt would then hide
// the displaced older execution from every subsequent reconciliation.
func TestNewNonceCannotHideForkAtPreviousInclusion(t *testing.T) {
	for _, height := range []uint64{21, 26} {
		p := testPool(t, 1)
		first, second := common.Hash{1}, common.Hash{2}
		p.Reconcile(t.Context(), gasChain{balance: 100}, 19)
		reserve(t, p, 0, 19).Finish(first, 21)
		g := gasChain{balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{
			first: {TxHash: first, BlockNumber: big.NewInt(20), Status: 1},
		}}
		if s := p.ReconcileAccount(t.Context(), g, 20, 0); s.Nonce != 1 || len(s.Consumed) != 1 {
			t.Fatal(s)
		}
		// The sparse case also exercises a cached prefix on the old fork.
		for h := uint64(21); h < height; h++ {
			if s := p.ReconcileAccount(t.Context(), g, h, 0); s.State != "ready" {
				t.Fatal(s)
			}
		}
		reserve(t, p, 1, height-1).Finish(second, height+1)
		g.fork, g.nonce, g.pending = 1, 2, 2
		g.receipts[first].Status = 0
		g.receipts[second] = &types.Receipt{TxHash: second, BlockNumber: new(big.Int).SetUint64(height), Status: 1}
		// Height 20 still resolves to the previous branch while the
		// current inclusion and its header both resolve to the new branch.
		if s := p.ReconcileAccount(t.Context(), splitView{g}, height, 0); s.Nonce != 1 || s.Outcome != "" || len(s.Consumed) != 0 || s.State == "ready" {
			t.Fatalf("height=%d published mixed result %+v", height, s)
		}
		if _, err := p.Acquire(2, height, height); err == nil {
			t.Fatal("inconsistent payer available")
		}
		s := p.ReconcileAccount(t.Context(), g, height, 0)
		if s.State != "ready" || s.Nonce != 2 || s.Outcome != "included" || len(s.Corrections) != 1 ||
			s.Corrections[0].Canonical.Outcome != "reverted" || len(s.Consumed) != 1 || s.Consumed[0].TxHash != second {
			t.Fatalf("height=%d recovery %+v", height, s)
		}
	}
}

// A regularly polled but idle payer should not fetch all intervening
// blocks once it resumes. Its last inclusion is already checked each poll.
func TestIdlePayerRetainsProgressBetweenInclusions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := testPool(t, 1)
		a, b := common.Hash{1}, common.Hash{2}
		reserve(t, p, 0, 10).Finish(a, 12)
		g := gasChain{balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{
			a: {TxHash: a, BlockNumber: big.NewInt(11), Status: 1},
		}}
		for h := uint64(11); h <= 60; h++ {
			if st := p.ReconcileAccount(t.Context(), g, h, 0); st.State != "ready" {
				t.Fatal(st)
			}
		}
		reserve(t, p, 1, 60).Finish(b, 62)
		g.nonce, g.pending = 2, 2
		g.receipts[b] = &types.Receipt{TxHash: b, BlockNumber: big.NewInt(61), Status: 1}
		start := time.Now()
		const latency = 35 * time.Millisecond
		st := p.ReconcileAccount(t.Context(), delayedFork{g, latency}, 61, 0)
		if st.State != "ready" || st.Nonce != 2 || len(st.Consumed) != 1 || time.Since(start) > latency {
			t.Fatalf("steady polling required more than a single RPC round: elapsed=%s %+v", time.Since(start), st)
		}
	})
}

// A stale block-number cache may return the previous header even for an
// explicit height. It must not lower the anchor used to verify the winner.
type staleHead struct{ splitView }

func (g staleHead) HeaderByNumber(ctx context.Context, n *big.Int) (*types.Header, error) {
	if n.Uint64() == 21 {
		n = big.NewInt(20)
	}
	return g.splitView.HeaderByNumber(ctx, n)
}

// The first receipt of a new payer may arrive a block late. A matching
// receipt and block 20 from one node cannot explain a nonce on block 21
// from a different fork, even without a previous inclusion to check.
func TestDelayedWinnerMustBelongToObservedHead(t *testing.T) {
	for _, replacements := range []int{1, 5} {
		p := testPool(t, 1)
		g := gasChain{balance: 100, fork: 1}
		p.ReconcileAccount(t.Context(), g, 19, 0)
		var hash common.Hash
		for i := 1; i <= replacements; i++ {
			hash = common.Hash{byte(i)}
			reserve(t, p, 0, 19).Finish(hash, 21)
		}
		old, _ := gasChain{}.HeaderByNumber(t.Context(), big.NewInt(20))
		g.nonce, g.pending = 1, 1
		g.receipts = map[common.Hash]*types.Receipt{hash: {TxHash: hash, BlockNumber: big.NewInt(20), BlockHash: old.Hash(), Status: 1}}
		for _, rpc := range []GasReader{splitView{g}, staleHead{splitView{g}}} {
			s := p.ReconcileAccount(t.Context(), rpc, 21, 0)
			if s.State == "ready" || s.Nonce != 0 || len(s.Consumed) != 0 {
				t.Errorf("%T candidates=%d: published an orphan: %+v", rpc, replacements, s)
			}
			if _, err := p.Acquire(1, 21, 21); err == nil {
				t.Errorf("%T candidates=%d: leased against an orphan", rpc, replacements)
				break
			}
		}
		g.receipts[hash].BlockHash = common.Hash{}
		s := p.ReconcileAccount(t.Context(), g, 22, 0)
		if s.State != "ready" || s.Nonce != 1 || len(s.Consumed) != 1 || s.Consumed[0].BlockHash == old.Hash() {
			t.Errorf("candidates=%d: recovery failed: %+v", replacements, s)
		}
	}
}

// At H11 a fork changes the previous result. During the same poll the
// prefetched H12 tip is replaced again, keeping its H11 parent. Linking
// to H11 alone cannot rule out publishing the displaced H12 receipt.
type replacingTip struct {
	gasChain
	reads     atomic.Int32
	stale     *types.Header
	staleRead int32
}

func (g *replacingTip) HeaderByNumber(ctx context.Context, n *big.Int) (*types.Header, error) {
	if n.Cmp(g.stale.Number) == 0 && g.reads.Add(1) == g.staleRead {
		return g.stale, nil
	}
	return g.gasChain.HeaderByNumber(ctx, n)
}

func (g *replacingTip) TransactionReceipt(ctx context.Context, h common.Hash) (*types.Receipt, error) {
	r, err := g.gasChain.TransactionReceipt(ctx, h)
	if err == nil && r.BlockNumber.Cmp(g.stale.Number) == 0 && g.reads.Load() <= g.staleRead {
		r.BlockHash = g.stale.Hash()
		r.Status = types.ReceiptStatusSuccessful
	}
	return r, err
}

func TestReorgCannotPublishReplacedPrefetch(t *testing.T) {
	t.Run("prefetched", func(t *testing.T) { checkReplacedTip(t, 1, 1) })
	// With five replacements the current winner is read on demand. A
	// different tip at the third read used to pass after both repair reads.
	t.Run("on demand", func(t *testing.T) { checkReplacedTip(t, 5, 3) })
}

func checkReplacedTip(t *testing.T, replacements int, staleRead int32) {
	p := testPool(t, 1)
	a, b := common.Hash{1}, common.Hash{2}
	reserve(t, p, 0, 10).Finish(a, 12)
	g := gasChain{nonce: 1, pending: 1, balance: 100, receipts: map[common.Hash]*types.Receipt{
		a: {TxHash: a, BlockNumber: big.NewInt(11), Status: 1},
	}}
	if s := p.ReconcileAccount(t.Context(), g, 11, 0); s.Outcome != "included" {
		t.Fatal(s)
	}
	for i := range replacements {
		b = common.Hash{byte(i + 2)}
		reserve(t, p, 1, 11).Finish(b, 13)
	}
	g.fork, g.nonce, g.pending = 1, 2, 2
	g.receipts[a].Status = 0
	g.receipts[b] = &types.Receipt{TxHash: b, BlockNumber: big.NewInt(12)}
	stale, _ := g.HeaderByNumber(t.Context(), big.NewInt(12))
	stale.Extra = []byte{2}
	mixed := &replacingTip{gasChain: g, stale: stale, staleRead: staleRead}
	s := p.ReconcileAccount(t.Context(), mixed, 12, 0)
	if s.State == "ready" || s.Nonce != 1 || len(s.Consumed) != 0 || len(s.Corrections) != 0 {
		t.Errorf("mixed tips published: %+v", s)
	}
	if _, err := p.Acquire(2, 12, 12); err == nil {
		t.Fatal("released payer across conflicting tips")
	}
	s = p.ReconcileAccount(t.Context(), g, 12, 0)
	if s.State != "ready" || s.Nonce != 2 || len(s.Corrections) != 1 || s.Corrections[0].Canonical.Outcome != "reverted" ||
		len(s.Consumed) != 1 || s.Consumed[0].TxHash != b || s.Consumed[0].Outcome != "reverted" {
		t.Fatalf("incomplete recovery: %+v", s)
	}
}

// A stale index may return the replacement before the nonce actually advances.
// Only the winner observed on the later confirmed branch may be published.
func TestSpeculativeReceiptCannotBindNextPoll(t *testing.T) {
	p := testPool(t, 1)
	first, second := common.Hash{1}, common.Hash{2}
	for _, h := range []common.Hash{first, second} {
		reserve(t, p, 0, 10).Finish(h, 12)
	}
	view := gasChain{balance: 100, receipts: map[common.Hash]*types.Receipt{second: {TxHash: second, BlockNumber: big.NewInt(11), Status: 1}}}
	if st := p.ReconcileAccount(t.Context(), view, 11, 0); st.Nonce != 0 || len(st.Consumed) != 0 || st.State != "in flight" {
		t.Fatal(st)
	}
	view.nonce, view.pending, view.fork = 1, 1, 1
	view.receipts = map[common.Hash]*types.Receipt{first: {TxHash: first, BlockNumber: big.NewInt(12), Status: 1}}
	st := p.ReconcileAccount(t.Context(), view, 12, 0)
	if st.Nonce != 1 || len(st.Consumed) != 1 || st.Consumed[0].TxHash != first {
		t.Fatal(st)
	}
}
