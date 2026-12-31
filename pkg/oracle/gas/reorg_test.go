package gas

import (
	"context"
	"maps"
	"math/big"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

func TestNonceRecoversBeforeFirstInclusion(t *testing.T) {
	keys, err := DerivePayers(publicPhrase, 1, 31337)
	if err != nil {
		t.Fatal(err)
	}
	for _, submitted := range []bool{false, true} {
		p, err := NewGasPool(keys, common.Address{}, big.NewInt(1))
		if err != nil {
			t.Fatal(err)
		}
		g := gasChain{balance: 100, nonce: 7, pending: 7}
		p.ReconcileAccount(t.Context(), g, 10, 0)
		hash := common.Hash{1}
		if submitted {
			reserve(t, p, 0, 10).Finish(hash, 12)
		}
		stale := gasChain{balance: 100, nonce: 6, pending: 6}
		if st := p.ReconcileAccount(t.Context(), stale, 11, 0); st.State != "nonce rollback" || st.Nonce != 7 {
			t.Fatal(st)
		}
		if _, err := p.Acquire(1, 11, 11); err != ErrNoPayer {
			t.Fatal("leased an unproven lower nonce", err)
		}
		if submitted {
			g.nonce, g.pending = 8, 8
			if st := p.ReconcileAccount(t.Context(), g, 12, 0); st.State == "ready" || st.Nonce != 7 || len(st.Consumed) != 0 {
				t.Fatal("accepted a nonce jump without a receipt", st)
			}
			g.receipts = map[common.Hash]*types.Receipt{hash: {TxHash: hash, Status: 1, BlockNumber: big.NewInt(12)}}
		}
		st := p.ReconcileAccount(t.Context(), g, 12, 0)
		if st.State != "ready" || st.Nonce != g.nonce || submitted && (len(st.Consumed) != 1 || st.Consumed[0].TxHash != hash) {
			t.Fatal("failed to recover initial nonce", st)
		}
		if l := reserve(t, p, 1, 12); l.Payer.Nonce.Uint64() != g.nonce {
			t.Fatal("wrong nonce after recovery")
		}
	}
}

func TestConfirmedRollback(t *testing.T) {
	p := testPool(t, 1)
	h := common.Hash{1}
	reserve(t, p, 1, 10).Finish(h, 11)
	g := gasChain{balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{h: {TxHash: h, BlockNumber: big.NewInt(11), Status: 1}}}
	p.Reconcile(t.Context(), g, 11)
	g.fork++
	g.nonce, g.pending = 0, 0
	p.Reconcile(t.Context(), g, 12)
	if _, err := p.Acquire(2, 12, 12); err == nil {
		t.Fatal("reused during conflicting observations")
	}
	g.receipts = nil
	p.Reconcile(t.Context(), g, 15)
	if _, err := p.Acquire(2, 15, 15); err == nil {
		t.Fatal("premature reuse after rollback")
	}
	g.receipts = map[common.Hash]*types.Receipt{h: {TxHash: h}}
	if state := p.Reconcile(t.Context(), g, 17)[0].State; state != "nonce rollback" {
		t.Fatal("surviving receipt", state)
	}
	g.receipts = nil
	g.pending = 1
	if state := p.Reconcile(t.Context(), g, 18)[0].State; state != "nonce rollback" {
		t.Fatal("pending conflict", state)
	}
	g.pending = 0
	st := p.Reconcile(t.Context(), g, 19)[0]
	if st.Nonce != 0 || st.State != "ready" || reserve(t, p, 2, 19).Payer.Nonce.Sign() != 0 {
		t.Fatal(st)
	}
}

func TestShorterDeadlinePreservesRollbackProtection(t *testing.T) {
	p := testPool(t, 1)
	p.TrustRelayerDeadline()
	hash := common.Hash{1}
	reserve(t, p, 0, 10).Finish(hash, 17)
	reserve(t, p, 0, 10).Finish(common.Hash{2}, 11)
	g := gasChain{balance: 100}
	if st := p.ReconcileAccount(t.Context(), g, 11, 0); st.State != "in flight" {
		t.Fatal("replacement shortened protection for the same nonce", st)
	}
	l, err := p.Acquire(0, 11, 10)
	if err != nil {
		t.Fatal("replacement shortened the original deadline", err)
	}
	l.Finish(common.Hash{}, 0)
	g.nonce, g.pending = 1, 1
	g.receipts = map[common.Hash]*types.Receipt{hash: {TxHash: hash, BlockNumber: big.NewInt(12), Status: 1}}
	if st := p.ReconcileAccount(t.Context(), g, 12, 0); st.Outcome != "included" || st.Nonce != 1 {
		t.Fatal(st)
	}
	reserve(t, p, 1, 12).Finish(common.Hash{3}, 13)
	if st := p.ReconcileAccount(t.Context(), g, 13, 0); st.Outcome != "expired" || st.State != "ready" {
		t.Fatal("new nonce inherited the earlier deadline", st)
	}
	reused := reserve(t, p, 2, 13)
	if reused.Payer.Nonce.Uint64() != 1 {
		t.Fatal("expected to reuse nonce one")
	}
	second := common.Hash{4}
	reused.Finish(second, 14)
	g.nonce, g.pending = 2, 2
	g.receipts[second] = &types.Receipt{TxHash: second, BlockNumber: big.NewInt(14), Status: 1}
	if st := p.ReconcileAccount(t.Context(), g, 14, 0); st.Outcome != "included" || st.Nonce != 2 {
		t.Fatal(st)
	}

	// The new branch can drop nonce one while nonce zero is still protected.
	g.fork, g.nonce, g.pending = 1, 1, 1
	delete(g.receipts, second)
	if st := p.ReconcileAccount(t.Context(), g, 15, 0); st.Outcome != "reorg" || st.Nonce != 1 || len(st.Corrections) != 1 {
		t.Fatal("later nonce inherited the original rollback restriction", st)
	}
	fork := gasChain{balance: 100, fork: 2}
	if st := p.ReconcileAccount(t.Context(), fork, 16, 0); st.State != "nonce rollback" || st.Nonce != 1 || st.Outcome != "" {
		t.Fatal("retracted a still-protected nonce", st)
	}
	if _, err := p.Acquire(2, 16, 16); err != ErrNoPayer {
		t.Fatal("leased before the original deadline", err)
	}
	if st := p.ReconcileAccount(t.Context(), fork, 17, 0); st.Outcome != "reorg" || st.Nonce != 0 || st.State != "ready" {
		t.Fatal("rollback did not recover at the original deadline", st)
	}
	l = reserve(t, p, 2, 17)
	if l.Payer.Nonce.Sign() != 0 {
		t.Fatal("wrong nonce after rollback")
	}
	l.Finish(common.Hash{}, 0)
}

func TestRollbackWithPendingSwitchesSlot(t *testing.T) {
	p := testPool(t, 2)
	l := reserve(t, p, 1, 10)
	hash := common.Hash{1}
	l.Finish(hash, 11)
	g := payerChain{gasChain{nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{hash: {TxHash: hash, BlockNumber: big.NewInt(11), Status: 1}}}, l.Payer.From}
	p.Reconcile(t.Context(), g, 11)
	// Occupy the spare for this head so the just-confirmed payer is reused.
	reserve(t, p, 0, 11).Finish(common.Hash{4}, 12)
	second := reserve(t, p, 2, 11)
	if second.Payer.From != g.first || second.Payer.Nonce.Uint64() != 1 {
		t.Fatal("expected next nonce")
	}
	second.Finish(common.Hash{2}, 12)
	g.fork++
	g.nonce = 0
	g.receipts = nil

	p.Reconcile(t.Context(), g, 17)
	if _, err := p.Acquire(2, 17, 17); err == nil {
		t.Fatal("early takeover")
	}
	st := p.Reconcile(t.Context(), g, 18)
	spare := reserve(t, p, 2, 18)
	if st[0].State != "nonce rollback" || spare.Payer.From == g.first {
		t.Fatal(st)
	}
	spare.Finish(common.Hash{3}, 19)
	g.pending = 0
	if st := p.Reconcile(t.Context(), g, 18)[0]; st.Outcome != "reorg" || st.Nonce != 0 {
		t.Fatal(st)
	}
	if reserve(t, p, 2, 18).Payer.From != spare.Payer.From {
		t.Fatal("recovery stole replacement")
	}
}

type slowChain struct{ gasChain }

func (g slowChain) TransactionReceipt(ctx context.Context, h common.Hash) (*types.Receipt, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(25 * time.Millisecond):
		return g.gasChain.TransactionReceipt(ctx, h)
	}
}

func TestRetractedNonceDoesNotReleaseLivePayer(t *testing.T) {
	p := testPool(t, 1)
	first := reserve(t, p, 0, 10)
	hash := common.Hash{1}
	first.Finish(hash, 12)
	g := gasChain{balance: 100, nonce: 1, pending: 1}
	if st := p.Reconcile(t.Context(), g, 12)[0]; st.State != "unexplained nonce" {
		t.Fatal(st)
	}
	g.nonce, g.pending = 0, 0
	p.Reconcile(t.Context(), g, 13)
	if _, err := p.Acquire(1, 13, 13); err == nil {
		t.Fatal("unconfirmed payer leaked across slots")
	}
	g.pending = 1
	p.Reconcile(t.Context(), g, 17)
	if _, err := p.Acquire(1, 17, 17); err == nil {
		t.Fatal("pending conflict ignored")
	}
	g.pending = 0
	if st := p.Reconcile(t.Context(), g, 18)[0]; st.Outcome != "expired" {
		t.Fatal(st)
	}
	spare := reserve(t, p, 1, 18)
	if spare.Payer.From != first.Payer.From || spare.Payer.Nonce.Sign() != 0 {
		t.Fatal("unexpected account after expiry")
	}
	spare.Finish(common.Hash{2}, 20)
	// The old transaction can still consume the nonce after a new candidate
	// using this nonce has been sent from the same address.
	g.nonce, g.pending = 1, 1
	g.receipts = map[common.Hash]*types.Receipt{hash: {TxHash: hash, BlockNumber: big.NewInt(19), Status: 0}}
	st := p.Reconcile(t.Context(), g, 19)[0]
	if st.Outcome != "reverted" || st.Nonce != 1 || st.State != "ready" || len(p.accounts[0].hashes) != 0 {
		t.Fatal(st)
	}
	if reserve(t, p, 2, 19).Payer.Nonce.Uint64() != 1 {
		t.Fatal("lost late revert")
	}
}

func TestRollbackRecoversOtherReplacement(t *testing.T) {
	p := testPool(t, 1)
	h1, h2 := common.Hash{1}, common.Hash{2}
	for _, h := range []common.Hash{h1, h2} {
		reserve(t, p, 0, 10).Finish(h, 12)
	}
	g := gasChain{nonce: 1, pending: 1, balance: 100, receipts: map[common.Hash]*types.Receipt{h2: {TxHash: h2, Status: 1, BlockNumber: big.NewInt(11)}}}
	if got := p.Reconcile(t.Context(), g, 11)[0].Outcome; got != "included" {
		t.Fatal(got)
	}
	g.fork++
	g.nonce, g.pending = 0, 0
	g.receipts = nil
	if got := p.Reconcile(t.Context(), g, 17)[0].Outcome; got != "reorg" {
		t.Fatal(got)
	}
	g.nonce, g.pending = 1, 1
	g.receipts = map[common.Hash]*types.Receipt{h1: {TxHash: h1, BlockNumber: big.NewInt(18)}}
	if got := p.Reconcile(t.Context(), g, 18)[0].Outcome; got != "reverted" {
		t.Fatal(got)
	}
	if lease := reserve(t, p, 1, 18); lease.Payer.Nonce.Uint64() != 1 {
		t.Fatal("wrong post-reorg nonce")
	}
}

func TestReorgRestoresDisplacedNonce(t *testing.T) {
	for _, combined := range []bool{false, true} {
		p := testPool(t, 1)
		a, b, c := common.Hash{1}, common.Hash{2}, common.Hash{3}
		reserve(t, p, 0, 10).Finish(a, 12)
		g := gasChain{balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{a: {TxHash: a, BlockNumber: big.NewInt(11), Status: 1}}}
		if st := p.Reconcile(t.Context(), g, 11)[0]; st.Outcome != "included" {
			t.Fatal(st)
		}
		reserve(t, p, 1, 11).Finish(b, 13)
		g = gasChain{fork: 1, balance: 100}
		if st := p.Reconcile(t.Context(), g, 18)[0]; st.Outcome != "reorg" {
			t.Fatal(st)
		}
		reserve(t, p, 2, 18).Finish(c, 20)
		g = gasChain{fork: 1, balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{c: {TxHash: c, BlockNumber: big.NewInt(19), Status: 1}}}
		if !combined {
			if st := p.Reconcile(t.Context(), g, 19)[0]; st.Outcome != "included" {
				t.Fatal(st)
			}
		}
		g.nonce, g.pending = 2, 2
		g.receipts[b] = &types.Receipt{TxHash: b, BlockNumber: big.NewInt(20)}
		if st := p.Reconcile(t.Context(), g, 20)[0]; st.Outcome != "reverted" || st.Nonce != 2 || st.State != "ready" {
			t.Fatal(combined, st)
		}
		if reserve(t, p, 0, 20).Payer.Nonce.Uint64() != 2 {
			t.Fatal("wrong nonce after delayed revert")
		}
	}
}

func TestOrphanReceiptCannotReleasePayer(t *testing.T) {
	p := testPool(t, 1)
	h := common.Hash{1}
	reserve(t, p, 0, 10).Finish(h, 12)
	g := gasChain{balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{h: {TxHash: h, BlockNumber: big.NewInt(11), BlockHash: common.Hash{9}, Status: 1}}}
	if st := p.Reconcile(t.Context(), g, 11)[0]; st.State != "unexplained nonce" || st.Outcome != "" {
		t.Fatal(st)
	}
	if _, err := p.Acquire(1, 11, 11); err == nil {
		t.Fatal("orphan released payer")
	}
	header, _ := g.HeaderByNumber(t.Context(), big.NewInt(11))
	g.receipts[h].BlockHash = header.Hash()
	if st := p.Reconcile(t.Context(), g, 12)[0]; st.Outcome != "included" || st.Nonce != 1 {
		t.Fatal(st)
	}
}

func TestRollbackReboundNeedsCanonicalWinner(t *testing.T) {
	for _, replacement := range []bool{false, true} {
		p := testPool(t, 1)
		first, other := common.Hash{1}, common.Hash{2}
		for _, hash := range []common.Hash{first, other} {
			reserve(t, p, 0, 10).Finish(hash, 12)
		}
		g := gasChain{balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{first: {TxHash: first, BlockNumber: big.NewInt(11), Status: 1}}}
		if st := p.Reconcile(t.Context(), g, 11)[0]; st.Outcome != "included" {
			t.Fatal(st)
		}
		reserve(t, p, 1, 11).Finish(common.Hash{3}, 13)
		g = gasChain{balance: 100}
		if st := p.Reconcile(t.Context(), g, 12)[0]; st.State != "nonce rollback" {
			t.Fatal(st)
		}
		g.nonce, g.pending = 1, 1
		g.problem = context.DeadlineExceeded
		p.Reconcile(t.Context(), g, 13)
		g.problem = nil
		g.receipts = map[common.Hash]*types.Receipt{first: {TxHash: first, BlockHash: common.Hash{77}, BlockNumber: big.NewInt(11)}}
		if st := p.Reconcile(t.Context(), g, 18)[0]; st.State != "nonce rollback" {
			t.Fatal("unproven rebound", st)
		}
		if _, err := p.Acquire(2, 18, 18); err == nil {
			t.Fatal("unknown replacement released payer")
		}
		winner := first
		if replacement {
			winner = other
		}
		g.receipts[winner] = &types.Receipt{TxHash: winner, BlockNumber: big.NewInt(13), Status: 1}
		if st := p.Reconcile(t.Context(), g, 19)[0]; st.State != "ready" || st.Nonce != 1 {
			t.Fatal(st)
		}
		g.nonce, g.pending = 2, 2
		g.receipts[common.Hash{3}] = &types.Receipt{TxHash: common.Hash{3}, BlockNumber: big.NewInt(20)}
		if st := p.Reconcile(t.Context(), g, 20)[0]; st.Outcome != "reverted" || st.Nonce != 2 {
			t.Fatal(st)
		}
	}
}

func TestSameNonceReorgNeedsKnownWinner(t *testing.T) {
	p := testPool(t, 1)
	old, replacement, next := common.Hash{1}, common.Hash{2}, common.Hash{3}
	for _, hash := range []common.Hash{old, replacement} {
		reserve(t, p, 0, 10).Finish(hash, 12)
	}
	g := gasChain{balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{old: {TxHash: old, BlockNumber: big.NewInt(11), Status: 1}}}
	if st := p.Reconcile(t.Context(), g, 11)[0]; st.Outcome != "included" {
		t.Fatal(st)
	}
	reserve(t, p, 1, 11).Finish(next, 13)
	// The old inclusion is gone but the intervening nonce drop was never polled.
	g.fork++
	delete(g.receipts, old)
	if st := p.Reconcile(t.Context(), g, 12)[0]; st.State != "nonce rollback" {
		t.Fatal(st)
	}
	g.nonce, g.pending = 2, 2
	g.receipts[next] = &types.Receipt{TxHash: next, BlockNumber: big.NewInt(13)}
	if st := p.Reconcile(t.Context(), g, 13)[0]; st.State != "nonce rollback" || st.Nonce != 1 {
		t.Fatal(st)
	}
	if _, err := p.Acquire(2, 13, 13); err == nil {
		t.Fatal("unverified prior nonce released")
	}
	g.receipts[replacement] = &types.Receipt{TxHash: replacement, BlockNumber: big.NewInt(12), Status: 1}
	if st := p.Reconcile(t.Context(), g, 14)[0]; st.State != "ready" || st.Nonce != 2 || st.Outcome != "reverted" || len(st.Corrections) != 1 || st.Corrections[0].Canonical.TxHash != replacement || st.Corrections[0].Canonical.Outcome != "included" {
		t.Fatal(st)
	}
	if l := reserve(t, p, 2, 14); l.Payer.Nonce.Uint64() != 2 {
		t.Fatal(l.Payer.Nonce)
	}
}

func TestReorgCorrectsExecutionWithoutNonceChange(t *testing.T) {
	p := testPool(t, 1)
	a, b := common.Hash{1}, common.Hash{2}
	for _, hash := range []common.Hash{a, b} {
		reserve(t, p, 0, 10).Finish(hash, 12)
	}
	g := gasChain{balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{}}
	previous := a
	for i, hash := range []common.Hash{a, b, a} {
		g.fork = byte(i)
		delete(g.receipts, previous)
		g.receipts[hash] = &types.Receipt{TxHash: hash, BlockNumber: big.NewInt(11), Status: uint64(1 - i%2)}
		st := p.Reconcile(t.Context(), g, uint64(11+i))[0]
		want := []string{"included", "reverted", "included"}
		if st.State != "ready" || st.Nonce != 1 || st.Outcome != want[i] {
			t.Fatal(st)
		}
		if i > 0 {
			if len(st.Corrections) != 1 {
				t.Fatal(st)
			}
			c := st.Corrections[0]
			if c.Nonce != 0 || c.Previous.TxHash != previous || c.Canonical.TxHash != hash || c.Previous.BlockHash == c.Canonical.BlockHash || c.Previous.Outcome != want[i-1] || c.Canonical.Outcome != want[i] {
				t.Fatal(c)
			}
		}
		previous = hash
	}
	if st := p.Reconcile(t.Context(), g, 14)[0]; len(st.Corrections) != 0 || st.Outcome != "" {
		t.Fatal("repeated correction", st)
	}
}

func TestImplicitForkRechecksEarlierNonce(t *testing.T) {
	p := testPool(t, 1)
	first, alternate, last := common.Hash{1}, common.Hash{2}, common.Hash{3}
	for _, hash := range []common.Hash{first, alternate} {
		reserve(t, p, 0, 10).Finish(hash, 12)
	}
	g := gasChain{balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{first: {TxHash: first, BlockNumber: big.NewInt(11), Status: 1}}}
	if st := p.Reconcile(t.Context(), g, 11)[0]; st.Outcome != "included" {
		t.Fatal(st)
	}
	reserve(t, p, 1, 11).Finish(last, 13)
	g.nonce, g.pending = 2, 2
	g.receipts[last] = &types.Receipt{TxHash: last, BlockNumber: big.NewInt(12), Status: 1}
	if st := p.Reconcile(t.Context(), g, 12)[0]; st.Outcome != "included" {
		t.Fatal(st)
	}
	// The latest hash was replayed, but nonce zero now has an unknown winner.
	g.fork++
	delete(g.receipts, first)
	if st := p.Reconcile(t.Context(), g, 12)[0]; st.State != "nonce rollback" || len(st.Corrections) != 0 {
		t.Fatal(st)
	}
	if _, err := p.Acquire(2, 12, 12); err != ErrNoPayer {
		t.Fatal("unknown spend released account", err)
	}
	g.receipts[alternate] = &types.Receipt{TxHash: alternate, BlockNumber: big.NewInt(11)}
	st := p.Reconcile(t.Context(), g, 13)[0]
	if st.State != "ready" || st.Nonce != 2 || len(st.Corrections) != 2 {
		t.Fatal(st)
	}
	a, b := st.Corrections[0], st.Corrections[1]
	if a.Nonce != 0 || a.Previous.TxHash != first || a.Canonical.TxHash != alternate || a.Canonical.Outcome != "reverted" || b.Nonce != 1 || b.Canonical.TxHash != last || b.Canonical.BlockHash == b.Previous.BlockHash {
		t.Fatal(a, b)
	}
	if st := p.Reconcile(t.Context(), g, 14)[0]; len(st.Corrections) != 0 {
		t.Fatal(st)
	}
	if l := reserve(t, p, 2, 14); l.Payer.Nonce.Uint64() != 2 {
		t.Fatal(l.Payer.Nonce)
	}
}

func confirmedHistory(t *testing.T, count uint64) (*GasPool, gasChain) {
	t.Helper()
	p := testPool(t, 1)
	g := gasChain{balance: 100, receipts: map[common.Hash]*types.Receipt{}}
	for i := uint64(0); i < count; i++ {
		h := common.Hash{byte(i + 1)}
		reserve(t, p, 0, 10+i).Finish(h, 12+i)
		g.nonce, g.pending = i+1, i+1
		g.receipts[h] = &types.Receipt{TxHash: h, BlockNumber: new(big.Int).SetUint64(11 + i), Status: 1}
		if st := p.Reconcile(t.Context(), g, 11+i)[0]; st.State != "ready" {
			t.Fatal(st)
		}
	}
	return p, g
}

func TestForkBeyondRetainedHistory(t *testing.T) {
	p, g := confirmedHistory(t, historyDepth+2)
	g.fork++
	if st := p.Reconcile(t.Context(), g, 30)[0]; st.State != "reorg beyond history" {
		t.Fatal(st)
	}
	if _, err := p.Acquire(0, 30, 30); err != ErrNoPayer {
		t.Fatal(err)
	}
}

// Blocks after through move to a new branch. An unavailable older header
// can stall until the caller cancels its request.
type suffixFork struct {
	gasChain
	through, stalled int64
}

func (g suffixFork) HeaderByNumber(ctx context.Context, n *big.Int) (*types.Header, error) {
	if n.Int64() == g.stalled {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	h, err := g.gasChain.HeaderByNumber(ctx, big.NewInt(min(g.through, n.Int64())))
	for i := g.through + 1; i <= n.Int64(); i++ {
		h = &types.Header{Number: big.NewInt(i), ParentHash: h.Hash(), Extra: []byte{byte(g.through)}}
	}
	return h, err
}

func TestRepairStopsAtUnchangedAncestor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, g := confirmedHistory(t, 4)
		fork := suffixFork{gasChain: g, through: 12, stalled: 11}
		for _, hash := range []common.Hash{{3}, {4}} {
			r := fork.receipts[hash]
			h, _ := fork.HeaderByNumber(t.Context(), r.BlockNumber)
			r.BlockHash = h.Hash()
		}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		st := p.ReconcileAccount(ctx, fork, 20, 0)
		if st.State != "ready" || len(st.Corrections) != 2 || st.Corrections[0].Nonce != 2 || st.Corrections[1].Nonce != 3 {
			t.Fatal("unrelated header blocked repair", st)
		}
	})
}

func TestReturnToOriginalHistoryBoundary(t *testing.T) {
	p, original := confirmedHistory(t, historyDepth+1)
	fork := suffixFork{gasChain: original}
	fork.receipts = maps.Clone(original.receipts)
	for i := uint64(historyDepth); ; i-- {
		delete(fork.receipts, common.Hash{byte(i + 1)})
		fork.through = int64(10 + i)
		fork.nonce, fork.pending = i, i
		st := p.ReconcileAccount(t.Context(), fork, 40-i, 0)
		if i == 0 {
			if st.State == "ready" || st.Outcome != "" || st.Nonce != 1 {
				t.Fatal("withdrew the boundary", st)
			}
			break
		}
		if st.Outcome != "reorg" || st.Nonce != i {
			t.Fatal(i, st)
		}
	}
	st := p.ReconcileAccount(t.Context(), original, 41, 0)
	if st.State != "ready" || st.Nonce != historyDepth+1 || len(st.Corrections) != 0 || len(st.Consumed) != historyDepth {
		t.Fatal("did not restore the original branch", st)
	}
	for i, c := range st.Consumed {
		if c.Nonce != uint64(i+1) || c.TxHash != (common.Hash{byte(i + 2)}) {
			t.Fatal("wrong restored nonce", c)
		}
	}
}

func TestLaterForkRetiresEarlierProvisionalWinners(t *testing.T) {
	for _, restored := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			p, original := confirmedHistory(t, 2)
			a, b := common.Hash{1}, common.Hash{2}
			fork := gasChain{balance: 100, nonce: 2, pending: 2, fork: 1, receipts: map[common.Hash]*types.Receipt{
				a: {TxHash: a, BlockNumber: big.NewInt(13), Status: 1},
			}}
			if st := p.ReconcileAccount(t.Context(), fork, 18, 0); st.State == "ready" || len(st.Corrections) != 0 {
				t.Fatal("incomplete branch published", st)
			}
			if restored {
				if st := p.ReconcileAccount(t.Context(), original, 19, 0); st.State != "ready" || len(st.Corrections) != 0 {
					t.Fatal("original branch did not recover", st)
				}
			}
			// Only the abandoned proof from block 13 would need block 15.
			fork.fork++
			fork.receipts[a] = &types.Receipt{TxHash: a, BlockNumber: big.NewInt(16)}
			fork.receipts[b] = &types.Receipt{TxHash: b, BlockNumber: big.NewInt(17)}
			later := suffixFork{gasChain: fork, through: 21, stalled: 15}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			st := p.ReconcileAccount(ctx, later, 20, 0)
			if !restored && st.State != "ready" && len(st.Corrections) == 0 {
				st = p.ReconcileAccount(ctx, later, 21, 0)
			}
			if st.State != "ready" || st.Nonce != 2 || len(st.Consumed) != 0 || len(st.Corrections) != 2 {
				t.Fatal("abandoned proof blocked the later branch", restored, st)
			}
			for i, c := range st.Corrections {
				if c.Nonce != uint64(i) || c.Previous.Height != uint64(11+i) || c.Canonical.Height != uint64(16+i) || c.Canonical.Outcome != "reverted" {
					t.Fatal(c)
				}
			}
		})
	}
}

func TestConsecutiveDropsKeepDisplacedCandidates(t *testing.T) {
	for _, combined := range []bool{false, true} {
		p := testPool(t, 1)
		g := gasChain{balance: 100, receipts: map[common.Hash]*types.Receipt{}}
		hashes := []common.Hash{{1}, {2}, {3}, {4}}
		consume := func(i int, height int64, status uint64) {
			h := hashes[i]
			g.receipts[h] = &types.Receipt{TxHash: h, BlockNumber: big.NewInt(height), Status: status}
			g.nonce, g.pending = uint64(i+1), uint64(i+1)
		}
		for i, h := range hashes {
			height := uint64(10 + i)
			reserve(t, p, 0, height).Finish(h, height+2)
			if i < 3 {
				consume(i, int64(height+1), 1)
				if st := p.Reconcile(t.Context(), g, height+1)[0]; st.Outcome != "included" {
					t.Fatal(st)
				}
			}
		}
		// The replacement fork re-includes nonce 1 above the old nonce 2
		// block. Proving the rollback must preserve the new receipt order.
		consume(1, 15, 1)
		// Three separate canonical one-step drops with nonce 3 still outstanding.
		for i := 2; i >= 0; i-- {
			delete(g.receipts, hashes[i])
			g.fork++
			g.nonce, g.pending = uint64(i), uint64(i)
			if st := p.Reconcile(t.Context(), g, uint64(22-i))[0]; st.Outcome != "reorg" || st.Nonce != uint64(i) {
				t.Fatal(st)
			} else if i == 2 && (len(st.Corrections) != 2 || st.Corrections[1].Canonical.Height != 15) {
				t.Fatal("missing corrected inclusion", st)
			}
		}
		for i := range hashes {
			status := uint64(0)
			if i == 3 {
				status = 1
			}
			consume(i, int64(23+i), status)
			if !combined || i == 3 {
				st := p.Reconcile(t.Context(), g, uint64(23+i))[0]
				first := i
				if combined {
					first = 0
				}
				if len(st.Consumed) != i-first+1 {
					t.Fatal(st)
				}
				for j, result := range st.Consumed {
					want := first + j
					if result.Nonce != uint64(want) || result.TxHash != hashes[want] || result.Height != uint64(23+want) || result.BlockHash == (common.Hash{}) || result.Outcome != map[bool]string{true: "included", false: "reverted"}[want == 3] {
						t.Fatal(result)
					}
				}
				if st.State != "ready" || st.Outcome != st.Consumed[i-first].Outcome || st.Nonce != uint64(i+1) {
					t.Fatal(combined, i, st)
				}
			}
		}
		if st := p.Reconcile(t.Context(), g, 26)[0]; len(st.Consumed) != 0 {
			t.Fatal("duplicate executions", st)
		}
		if l := reserve(t, p, 1, 26); l.Payer.Nonce.Uint64() != 4 {
			t.Fatal("wrong nonce after delayed reverts", l.Payer.Nonce)
		}
	}
}

func TestSupersededForkCannotRewriteHistory(t *testing.T) {
	p := testPool(t, 1)
	hash := common.Hash{1}
	reserve(t, p, 0, 10).Finish(hash, 12)
	g := gasChain{balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{
		hash: {TxHash: hash, BlockNumber: big.NewInt(11), Status: 1},
	}}
	if st := p.ReconcileAccount(t.Context(), g, 11, 0); st.Outcome != "included" {
		t.Fatal(st)
	}
	// Both polls see the original history. Only the first to commit may change it.
	late := delayedReader{gasChain: g, started: make(chan struct{}), done: make(chan struct{})}
	late.fork = 1
	result := make(chan GasStatus, 1)
	go func() { result <- p.ReconcileAccount(t.Context(), late, 12, 0) }()
	<-late.started
	g.fork = 2
	current := p.ReconcileAccount(t.Context(), g, 12, 0)
	close(late.done)
	stale := <-result
	if len(current.Corrections) != 1 || stale.State != "superseded" || len(stale.Corrections) != 0 {
		t.Fatal("unexpected fork observations", current, stale)
	}
	if st := p.ReconcileAccount(t.Context(), g, 12, 0); st.State != "ready" || len(st.Corrections) != 0 || st.Outcome != "" {
		t.Fatal("late poll changed the committed execution", st)
	}
}

func TestForkReturnAfterPartialProof(t *testing.T) {
	p := testPool(t, 1)
	g := gasChain{balance: 100, receipts: map[common.Hash]*types.Receipt{}}
	a, b, c, d := common.Hash{1}, common.Hash{2}, common.Hash{3}, common.Hash{4}
	reserve(t, p, 0, 10).Finish(d, 12)
	for i, h := range []common.Hash{a, b, c} {
		reserve(t, p, 0, uint64(10+i)).Finish(h, uint64(12+i))
		g.nonce++
		g.pending++
		g.receipts[h] = &types.Receipt{TxHash: h, Status: 1, BlockNumber: big.NewInt(int64(11 + i))}
		if st := p.Reconcile(t.Context(), g, uint64(11+i))[0]; st.State != "ready" {
			t.Fatal(st)
		}
	}
	alt := gasChain{fork: 1, balance: 100, nonce: 3, pending: 3, receipts: map[common.Hash]*types.Receipt{d: {TxHash: d, Status: 0, BlockNumber: big.NewInt(11)}, c: g.receipts[c]}}
	switching := &switchingFork{gasChain: alt, views: []gasChain{alt, g}}
	st := p.Reconcile(t.Context(), switching, 14)[0]
	if st.State != "nonce rollback" || len(st.Corrections) != 0 || p.accounts[0].history[0].receipt.TxHash != a {
		t.Fatal("published mixed fork", st)
	}
	if next := p.Reconcile(t.Context(), g, 14)[0]; next.State != "ready" || len(next.Corrections) != 0 {
		t.Fatal(next)
	}
	st = p.Reconcile(t.Context(), alt, 14)[0]
	if st.State != "nonce rollback" || len(st.Corrections) != 0 || st.Outcome != "" || p.accounts[0].history[0].receipt.TxHash != a {
		t.Fatal(st)
	}
	for h := uint64(15); h < 18; h++ {
		st = p.Reconcile(t.Context(), g, h)[0]
		if st.State != "ready" || len(st.Corrections) != 0 {
			t.Fatal(st)
		}
	}
	// Begin and end on B but read the first winner from A. The
	// two outer hashes agree, so only the parent links expose the mix.
	alt.receipts[b] = g.receipts[b]
	for _, views := range [][]gasChain{{g, alt}, {g, alt, g, alt}} {
		mixed := &switchingFork{gasChain: alt, views: views}
		st = p.Reconcile(t.Context(), mixed, 18)[0]
		if st.State != "nonce rollback" || len(st.Corrections) != 0 || len(st.Consumed) != 0 || p.accounts[0].history[0].receipt.TxHash != a {
			t.Fatal("mixed branch committed", st)
		}
		if _, err := p.Acquire(1, 18, 18); err != ErrNoPayer {
			t.Fatal("unverified lease", err)
		}
	}
	st = p.Reconcile(t.Context(), alt, 19)[0]
	if st.State != "ready" || len(st.Corrections) != 3 {
		t.Fatal(st)
	}
	for i, h := range []common.Hash{d, b, c} {
		change := st.Corrections[i]
		if change.Nonce != uint64(i) || change.Canonical.TxHash != h || change.Canonical.Outcome != []string{"reverted", "included", "included"}[i] {
			t.Fatal(change)
		}
	}
	if next := p.Reconcile(t.Context(), alt, 20)[0]; next.State != "ready" || len(next.Corrections) != 0 {
		t.Fatal(next)
	}
	if l := reserve(t, p, 1, 20); l.Payer.Nonce.Uint64() != 3 {
		t.Fatal(l.Payer.Nonce)
	}
	if p.accounts[0].history[0].receipt.TxHash != d {
		t.Error("replacement not retained")
	}
}

// Switch views on successive reads of the affected heights.
type switchingFork struct {
	gasChain
	views   []gasChain
	started bool
}

func (f *switchingFork) HeaderByNumber(ctx context.Context, n *big.Int) (*types.Header, error) {
	h, e := f.gasChain.HeaderByNumber(ctx, n)
	if len(f.views) > 0 && (n.Uint64() == 11 || (f.started && n.Uint64() <= 13)) {
		f.started = true
		f.gasChain, f.views = f.views[0], f.views[1:]
	}
	return h, e
}

type delayedHeaders struct {
	gasChain
	headers []*types.Header
}

func (g delayedHeaders) HeaderByNumber(ctx context.Context, n *big.Int) (*types.Header, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(35 * time.Millisecond):
		return g.headers[n.Uint64()], nil
	}
}

func TestSparseForkRecovery(t *testing.T) {
	for _, span := range []uint64{64, 70, 128, 256} {
		synctest.Test(t, func(t *testing.T) {
			p := testPool(t, 1)
			a := common.Hash{1}
			reserve(t, p, 0, 10).Finish(a, 12)
			g := gasChain{balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{a: {TxHash: a, Status: 1, BlockNumber: big.NewInt(11)}}}
			p.Reconcile(t.Context(), g, 11)
			g.fork++
			head := 11 + span
			// Build the header sequence once so concurrent reads reuse the same chain.
			delayed := delayedHeaders{g, make([]*types.Header, head+2)}
			delayed.headers[0], _ = g.HeaderByNumber(t.Context(), big.NewInt(0))
			for h := 1; h < len(delayed.headers); h++ {
				delayed.headers[h] = &types.Header{Number: big.NewInt(int64(h)), Extra: []byte{g.fork}, ParentHash: delayed.headers[h-1].Hash()}
			}
			if span == 256 {
				ctx, stop := context.WithTimeout(t.Context(), 250*time.Millisecond)
				st := p.Reconcile(ctx, delayed, head)[0]
				stop()
				if st.State != "rpc unavailable" || len(st.Corrections) > 0 || p.accounts[0].proof[0].height <= 11 {
					t.Fatal(st, p.accounts[0].proof)
				}
				head++
			}
			ctx, done := context.WithTimeout(t.Context(), 2*time.Second)
			defer done()
			st := p.Reconcile(ctx, delayed, head)[0]
			header, _ := g.HeaderByNumber(t.Context(), big.NewInt(11))
			if st.State != "ready" || st.Nonce != 1 || len(st.Corrections) != 1 || st.Corrections[0].Canonical.BlockHash != header.Hash() {
				t.Fatal(span, st)
			}
			if st := p.Reconcile(t.Context(), g, head+1)[0]; len(st.Corrections) != 0 {
				t.Fatal(st)
			}
		})
	}
}

// The receipt is shared but the cached path above it was orphaned.
func TestSparseProofRejectsDisconnectedSuffix(t *testing.T) {
	g := gasChain{fork: 1}
	header := func(h int64) *types.Header {
		v, err := g.HeaderByNumber(t.Context(), big.NewInt(h))
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	path := []blockRef{{11, header(11).Hash()}}
	var a account
	a.proof[0] = branchProof{start: path[0].hash, height: 27, hash: common.Hash{42}}
	anchor := header(45)
	if ok, err := a.sameBranch(t.Context(), g, anchor, path); ok || err != nil || a.proof[0].height != 0 {
		t.Fatal("disconnected cached prefix accepted or retained", ok, err)
	}
	if ok, err := a.sameBranch(t.Context(), g, anchor, path); !ok || err != nil {
		t.Fatal("stable chain did not recover", ok, err)
	}
}

type delayedFork struct {
	gasChain
	latency time.Duration
}

func (g delayedFork) HeaderByNumber(ctx context.Context, n *big.Int) (*types.Header, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(g.latency):
		return g.gasChain.HeaderByNumber(ctx, n)
	}
}

func (g delayedFork) TransactionReceipt(ctx context.Context, h common.Hash) (*types.Receipt, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(g.latency):
		return g.gasChain.TransactionReceipt(ctx, h)
	}
}

func TestDeepForkMakesProgressWithinPollBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, g := confirmedHistory(t, historyDepth)
		g.fork++
		for h := uint64(20); h <= 60; h += 4 {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			st := p.ReconcileAccount(ctx, delayedFork{g, 220 * time.Millisecond}, h, 0)
			cancel()
			if st.State == "ready" {
				if len(st.Corrections) != historyDepth || st.Nonce != historyDepth {
					t.Fatal(st)
				}
				return
			}
			if len(st.Corrections) != 0 || st.Outcome != "" {
				t.Fatal("published partial proof", st)
			}
		}
		t.Fatal("repeated polls could not repair retained history")
	})
}

func TestResumeLongForkWithManyReplacements(t *testing.T) {
	for _, latency := range []time.Duration{35 * time.Millisecond, 120 * time.Millisecond, 170 * time.Millisecond} {
		synctest.Test(t, func(t *testing.T) {
			p := testPool(t, 1)
			g := gasChain{balance: 100, receipts: map[common.Hash]*types.Receipt{}}
			for i := 1; i <= 8; i++ {
				h := uint64(i + 9)
				for j := 0; j < 21; j++ {
					reserve(t, p, 0, h).Finish(common.Hash{byte(i), byte(j)}, h+2)
				}
				g.nonce++
				g.pending++
				tx := common.Hash{byte(i)}
				g.receipts[tx] = &types.Receipt{Status: 1, TxHash: tx, BlockNumber: big.NewInt(int64(h + 1))}
				if st := p.Reconcile(t.Context(), g, h+1)[0]; st.State != "ready" {
					t.Fatal(st)
				}
			}
			g.fork++
			limit := uint64(280)
			if latency == 120*time.Millisecond {
				limit = 294
			}
			step := uint64(1)
			if latency == 170*time.Millisecond {
				limit = 274 + 4*60
				step = 4
			}
			for h := uint64(274); h < limit; h += step {
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
				st := p.Reconcile(ctx, delayedFork{g, latency}, h)[0]
				cancel()
				if st.State == "ready" {
					t.Logf("RPC %s, recovered in %d polls", latency, (h-274)/step+1)
					if len(st.Corrections) != 8 || st.Nonce != 8 {
						t.Fatal(st)
					}
					for i, c := range st.Corrections {
						header, _ := g.HeaderByNumber(t.Context(), big.NewInt(int64(i+11)))
						if c.Nonce != uint64(i) || c.Canonical.BlockHash != header.Hash() {
							t.Fatal(c)
						}
					}
					if again := p.Reconcile(t.Context(), g, h+1)[0]; len(again.Corrections) != 0 {
						t.Fatal(again)
					}
					return
				}
				if len(st.Corrections) != 0 || st.Nonce != 8 {
					t.Fatal(st)
				}
			}
			t.Fatal("reconciliation did not progress")
		})
	}
}

// Two signatures share the first nonce. Each fork changes the winner, and
// the first receipt read on each branch exceeds the reconciliation budget.
func TestReplacementAfterConsecutiveForkTimeouts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := testPool(t, 1)
		a, b := common.Hash{1}, common.Hash{2}
		reserve(t, p, 0, 10).Finish(a, 12)
		reserve(t, p, 0, 10).Finish(b, 12)
		g := gasChain{balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{
			a: {TxHash: a, BlockNumber: big.NewInt(11), Status: 1},
		}}
		if st := p.ReconcileAccount(t.Context(), g, 11, 0); st.Nonce != 1 || len(st.Consumed) != 1 || st.Consumed[0].TxHash != a {
			t.Fatal(st)
		}
		for i, winner := range []common.Hash{b, a} {
			head := uint64(13 + i)
			g.fork++
			g.receipts = map[common.Hash]*types.Receipt{
				winner: {TxHash: winner, BlockNumber: new(big.Int).SetUint64(head), Status: uint64(i)},
			}
			poll, stop := context.WithTimeout(t.Context(), 10*time.Millisecond)
			st := p.ReconcileAccount(poll, slowChain{g}, head, 0)
			stop()
			if st.State != "rpc unavailable" || st.Nonce != 1 || len(st.Corrections)+len(st.Consumed) != 0 {
				t.Fatal("published incomplete repair", st)
			}
			if _, err := p.Acquire(1, head, 20); err != ErrNoPayer {
				t.Fatal("leased during incomplete repair", err)
			}
			st = p.ReconcileAccount(t.Context(), g, head, 0)
			if st.State != "ready" || len(st.Consumed) != 0 || len(st.Corrections) != 1 || st.Corrections[0].Nonce != 0 || st.Corrections[0].Canonical.TxHash != winner || st.Corrections[0].Canonical.Outcome != []string{"reverted", "included"}[i] {
				t.Fatal("wrong correction", st)
			}
		}
		l, err := p.Acquire(1, 14, 20)
		if err != nil || l.Payer.Nonce.Uint64() != 1 {
			t.Fatal("wrong next nonce", err)
		}
		l.Finish(common.Hash{}, 0)
	})
}

// Retraction is final even if a separate balance read fails. Rotation must
// skip that payer until the monitor sees it ready at the current height.
type missingBalance struct{ gasChain }

func (missingBalance) BalanceAt(context.Context, common.Address, *big.Int) (*big.Int, error) {
	return nil, context.DeadlineExceeded
}

func TestReorgOutcomeIsNotPayerReadiness(t *testing.T) {
	p := testPool(t, 3)
	for i := range 3 {
		l := reserve(t, p, uint8(i), 10)
		h := common.Hash{byte(i + 1)}
		l.Finish(h, 11)
	}
	for i := range 3 {
		h := common.Hash{byte(i + 1)}
		g := gasChain{balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{h: {TxHash: h, BlockNumber: big.NewInt(11), Status: 1}}}
		if st := p.ReconcileAccount(t.Context(), g, 11, i); st.Outcome != "included" {
			t.Fatal(st)
		}
	}
	g := gasChain{balance: 100, fork: 1}
	for i := range 3 {
		var reader GasReader = g
		want := "ready"
		if i == 0 {
			reader = missingBalance{g}
			want = "rpc unavailable"
		}
		if st := p.ReconcileAccount(t.Context(), reader, 18, i); st.Outcome != "reorg" || st.State != want || st.Nonce != 0 {
			t.Fatal(st)
		}
	}
	next := reserve(t, p, 0, 18)
	if next.index != 1 {
		t.Fatalf("expected first healthy payer, got %d", next.index)
	}
	next.Finish(common.Hash{}, 0)
	if st := p.ReconcileAccount(t.Context(), g, 18, 0); st.State != "ready" || st.Outcome != "" {
		t.Fatal(st)
	}
	recovered := reserve(t, p, 0, 18)
	defer recovered.Finish(common.Hash{}, 0)
	if recovered.index != 0 || recovered.Payer.Nonce.Sign() != 0 {
		t.Fatal("lost LRU order or restored nonce")
	}
}
