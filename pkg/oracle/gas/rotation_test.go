package gas

import (
	"errors"
	"fmt"
	"math/big"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/quote"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

func TestEightSlotsFourPayers(t *testing.T) {
	// Assert fairness while all eight writers are present. A race-instrumented
	// scheduler pause must not consume the 100 ms absent-writer grace.
	synctest.Test(t, func(t *testing.T) {
		p := testPool(t, 4)
		hits := [8]int{}
		for h := uint64(10); h < 30; h++ {
			g := gasChain{balance: 100, nonce: h - 10, pending: h - 10, receipts: map[common.Hash]*types.Receipt{}}
			for id := range hits {
				hash := common.Hash{byte(h - 1), byte(id), 31}
				g.receipts[hash] = &types.Receipt{TxHash: hash, BlockNumber: new(big.Int).SetUint64(h), Status: 1}
			}
			p.Reconcile(t.Context(), g, h)
			var wg sync.WaitGroup
			for i := range hits {
				wg.Go(func() {
					slot := uint8(i)
					l, err := p.Acquire(slot, h, h)
					if err != nil {
						return
					}
					hits[i]++
					from := l.Payer.From
					for j := range 32 {
						if j > 0 {
							l, err = p.Acquire(slot, h, h)
						}
						if err != nil || l.Payer.From != from || l.Payer.Nonce.Uint64() != h-10 {
							t.Errorf("slot %d lost live nonce", slot)
							return
						}
						l.Finish(common.Hash{byte(h), slot, byte(j)}, h+1)
					}
				})
			}
			wg.Wait()
		}
		for _, n := range hits {
			if n != 10 {
				t.Fatal(hits)
			}
		}
	})
}

func TestWindowRotationWithStalledHead(t *testing.T) {
	p := testPool(t, 3)
	s := quote.Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	at := func(ms int64) quote.Window { return s.Next(time.UnixMilli(ms), 10) }
	if at(199).CutoffMS != 200 || at(200).CutoffMS != 650 || at(650).CutoffMS != 1100 || at(200).Deadline != 12 {
		t.Fatal("cutoff")
	}
	get := func(ms int64) *Lease {
		l, err := p.Acquire(0, 10, at(ms).CutoffMS)
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	a := get(10)
	a.Finish(common.Hash{1}, 12)
	b := get(199)
	if b.Payer.From != a.Payer.From {
		t.Fatal("replacement rotated early")
	}
	b.Finish(common.Hash{2}, 12)
	c := get(200)
	if c.Payer.From == a.Payer.From {
		t.Fatal("stale head pinned slot")
	}
	d := get(650)
	if d.Payer.From == a.Payer.From || d.Payer.From == c.Payer.From {
		t.Fatal("late lease stole account")
	}
	d.Finish(common.Hash{4}, 12)
	c.Finish(common.Hash{3}, 12)
	if _, err := p.Acquire(0, 10, 650); err == nil {
		t.Fatal("reopened old window")
	}
	g := payerChain{gasChain{}, a.Payer.From}
	p.Reconcile(t.Context(), g, 12)
	if _, err := p.Acquire(0, 12, 1550); err == nil {
		t.Fatal("reused an unconfirmed payer after relay expiry")
	}
	g.nonce = 1
	g.pending = 1
	hash := common.Hash{1}
	g.receipts = map[common.Hash]*types.Receipt{hash: {TxHash: hash, BlockNumber: big.NewInt(12), Status: 1}}
	st := p.Reconcile(t.Context(), g, 13)
	l, err := p.Acquire(0, 13, 2000)
	if err != nil || st[0].Outcome != "included" || l.Payer.From != a.Payer.From || l.Payer.Nonce.Uint64() != 1 {
		t.Fatalf("missed late winner %+v %v", st, err)
	}
}

func TestConcurrentSlotsWithoutNewHeads(t *testing.T) {
	const slots = 3
	p := testPool(t, slots*8)
	seen := make(map[common.Address]bool)
	for round := range 8 {
		var wg sync.WaitGroup
		var owners [slots]common.Address
		for slot := range slots {
			wg.Go(func() {
				for n := range 32 {
					l, err := p.Acquire(uint8(slot), 10, uint64(200+450*round))
					if err != nil {
						t.Error(err)
						return
					}
					if n == 0 {
						owners[slot] = l.Payer.From
					}
					if owners[slot] != l.Payer.From || l.Payer.Nonce.Sign() != 0 {
						t.Error("unexpected replacement")
					}
					l.Finish(common.Hash{1, byte(slot), byte(round), byte(n)}, 12)
				}
			})
		}
		wg.Wait()
		for _, addr := range owners {
			if seen[addr] {
				t.Fatal("nonce reused across slots/windows", addr)
			}
			seen[addr] = true
		}
	}
	if _, err := p.Acquire(0, 10, 3800); !errors.Is(err, ErrNoPayer) {
		t.Fatal("pool exhaustion bypassed")
	}
	p.Reconcile(t.Context(), gasChain{balance: 100}, 17)
	if _, err := p.Acquire(0, 17, 4250); err != nil {
		t.Fatal(err)
	}
}

func TestWindowClockAndChainScope(t *testing.T) {
	s := quote.Schedule{EpochMS: 1000, IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	w := s.Next(time.UnixMilli(1199), 100)
	if w.Closed(time.UnixMilli(1199)) || !w.Closed(time.UnixMilli(1200)) || s.Next(time.UnixMilli(1200), 100).CutoffMS != 1650 {
		t.Fatal(w)
	}
	for _, invalid := range []quote.Schedule{{}, {IntervalMS: 450, CutoffMS: 450, ValidBlocks: 2}, {IntervalMS: 450, ValidBlocks: 8}} {
		if invalid.Validate() == nil {
			t.Fatal(invalid)
		}
	}
	if quote.StreamUUID(1, common.Address{}, 0) == quote.StreamUUID(56, common.Address{}, 0) {
		t.Fatal("cross-chain UUID collision")
	}
}

// At cutoff a spare can be leased on the old head, then abandoned when
// the signing RPC observes a new block. This must not consume its turn.
func TestRotationAfterAbortedSpare(t *testing.T) {
	p := testPool(t, 4)
	used := map[common.Address]bool{}
	for head := uint64(10); head < 14; head++ {
		for slot := range uint8(3) {
			l := reserve(t, p, slot, head)
			used[l.Payer.From] = true
			l.Finish(common.Hash{byte(head), slot}, head+2)
		}
		spare, err := p.Acquire(0, head, head+1)
		if err != nil {
			t.Fatal(err)
		}
		spare.Finish(common.Hash{}, 0)
		for i, a := range p.accounts {
			g := gasChain{balance: 100, nonce: a.nonce}
			if a.bound {
				g.nonce++
				h := a.hashes[0]
				g.receipts = map[common.Hash]*types.Receipt{h: {TxHash: h, BlockNumber: new(big.Int).SetUint64(head + 1), Status: 1}}
			}
			g.pending = g.nonce
			if st := p.ReconcileAccount(t.Context(), g, head+1, i); st.State != "ready" {
				t.Fatal(st)
			}
		}
	}
	if len(used) != 4 {
		t.Fatal("payer rotation", len(used))
	}
}

func TestRotationIgnoresACKOrder(t *testing.T) {
	p := testPool(t, 3)
	var leases []*Lease
	for i := range uint8(3) {
		leases = append(leases, reserve(t, p, i, 10))
	}
	g := gasChain{balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{}}
	for i := 2; i >= 0; i-- {
		hash := common.Hash{byte(i + 1)}
		leases[i].Finish(hash, 12)
		g.receipts[hash] = &types.Receipt{TxHash: hash, BlockNumber: big.NewInt(11), Status: 1}
	}
	p.Reconcile(t.Context(), g, 11)
	for i, want := range leases {
		got := reserve(t, p, uint8(i), 11)
		if got.Payer.From != want.Payer.From || got.Payer.Nonce.Uint64() != 1 {
			t.Fatal(i, got.Payer.From)
		}
	}
}

func TestIsolatePayerForOneWindow(t *testing.T) {
	p := testPool(t, 2)
	first := reserve(t, p, 0, 10)
	first.Isolate()
	first.Finish(common.Hash{}, 0)
	p.Reconcile(t.Context(), gasChain{balance: 100}, 10)
	spare := reserve(t, p, 0, 10)
	if spare.Payer.From == first.Payer.From {
		t.Fatal("reselected failed payer")
	}
	spare.Finish(common.Hash{1}, 12)
	replacement := reserve(t, p, 0, 10)
	replacement.Isolate()
	replacement.Finish(common.Hash{}, 0)
	if _, err := p.Acquire(0, 10, 10); err == nil {
		t.Fatal("replacement escaped live binding")
	}
	recovered, err := p.Acquire(0, 10, 11)
	if err != nil || recovered.Payer.From != first.Payer.From || recovered.Payer.Nonce.Sign() != 0 {
		t.Fatal("failed payer did not recover on stalled head", err)
	}
}

func TestSlowPayerBackoffAcrossCutoffs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := testPool(t, 1)
		s := quote.Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
		for index, skip := range []uint64{1, 2, 4, 4} {
			w := s.Next(time.Now(), 10)
			l, err := p.Acquire(1, 10, w.CutoffMS)
			if err != nil {
				t.Fatal(err)
			}
			if l.Recovering != (index != 0) {
				t.Fatal("incorrect recovery budget", index, l.Recovering)
			}
			// Return after the lease's own cutoff, on a stalled chain.
			time.Sleep(500 * time.Millisecond)
			cutoff := s.Next(time.Now(), 10).CutoffMS + skip*450
			if got := l.IsolateSlow(s); got != cutoff {
				t.Fatalf("cutoff %d want %d", got, cutoff)
			}
			l.Finish(common.Hash{}, 0)
			if _, err := p.Acquire(1, 10, cutoff); err != ErrNoPayer {
				t.Fatal("early reuse", err)
			}
			time.Sleep(time.Until(time.UnixMilli(int64(cutoff))))
		}
		w := s.Next(time.Now(), 10)
		l, err := p.Acquire(1, 10, w.CutoffMS)
		if err != nil {
			t.Fatal(err)
		}
		l.Finish(common.Hash{1}, 12)
		next, err := p.Acquire(1, 10, w.CutoffMS)
		if err != nil {
			t.Fatal(err)
		}
		if next.Recovering {
			t.Fatal("submitted payer still using backoff budget")
		}
		if got := next.IsolateSlow(s); got != w.CutoffMS+450 {
			t.Fatal("successful use must reset backoff", got)
		}
		next.Finish(common.Hash{}, 0)
	})
}

func TestWaitingSlotWakesOnReleaseAndReconcile(t *testing.T) {
	p := testPool(t, 1)
	l := reserve(t, p, 0, 10)
	for _, head := range []uint64{10, 11} {
		ready := p.Availability()
		if _, err := p.Acquire(1, head, head); err != ErrNoPayer {
			t.Fatal("unexpected access before payer ready", err)
		}
		if head == 10 {
			l.Finish(common.Hash{}, 0)
		} else {
			p.Reconcile(t.Context(), gasChain{balance: 100}, head)
		}
		select {
		case <-ready:
		default:
			t.Fatal("waiting slot missed payer availability", head)
		}
		reserve(t, p, 1, head).Finish(common.Hash{}, 0)
	}
}

func TestDeadlineReuseAndBuffer(t *testing.T) {
	s := quote.Schedule{IntervalMS: 450, CutoffMS: 200, BufferMS: 20, ValidBlocks: 1}
	if s.Validate() != nil || s.Next(time.UnixMilli(179), 10).CutoffMS != 180 || s.Next(time.UnixMilli(180), 10).CutoffMS != 630 {
		t.Fatal("incorrect rollover")
	}
	for _, blocks := range []uint64{1, 2} {
		p := testPool(t, 1)
		p.TrustRelayerDeadline()
		reserve(t, p, 1, 10).Finish(common.Hash{1}, 10+blocks)
		g := gasChain{balance: 100, pending: 1}
		if st := p.Reconcile(t.Context(), g, 10+blocks)[0]; st.State != "pending nonce" {
			t.Fatal(st)
		}
		g.pending = 0
		if st := p.Reconcile(t.Context(), g, 10+blocks)[0]; st.State != "ready" || st.Outcome != "expired" {
			t.Fatal(st)
		}
	}
}

func TestReplacementDeadlineIsScopedToNonce(t *testing.T) {
	p := testPool(t, 1)
	hash := common.Hash{1}
	reserve(t, p, 0, 10).Finish(hash, 17)
	g := gasChain{balance: 100, nonce: 1, pending: 1, receipts: map[common.Hash]*types.Receipt{
		hash: {TxHash: hash, BlockNumber: big.NewInt(11), Status: 1},
	}}
	if st := p.ReconcileAccount(t.Context(), g, 11, 0); st.Nonce != 1 || st.State != "ready" {
		t.Fatal(st)
	}
	reserve(t, p, 1, 11).Finish(common.Hash{2}, 12)
	if st := p.ReconcileAccount(t.Context(), g, 12, 0); st.State != "in flight" {
		t.Fatal("unspent nonce lost its seven-block protection", st)
	}
	// The slot still has the same cutoff, but its replacement deadline passed.
	if _, err := p.Acquire(1, 12, 11); err != ErrNoPayer {
		t.Fatal("previous nonce extended the replacement deadline", err)
	}
	p.CancelWait(1, 11)
}

func TestBufferedBoundaryRotatesBeforeRelayerCutoff(t *testing.T) {
	for _, buffer := range []int64{0, 20, 45} {
		p := testPool(t, 2)
		s := quote.Schedule{IntervalMS: 450, CutoffMS: 200, BufferMS: buffer, ValidBlocks: 2}
		send := func(ms int64) common.Address {
			w := s.Next(time.UnixMilli(ms), 10)
			l, err := p.Acquire(0, 10, w.CutoffMS)
			if err != nil {
				t.Fatal(err)
			}
			l.Finish(common.Hash{byte(ms)}, w.Deadline)
			return l.Payer.From
		}
		boundary := 200 - buffer
		first := send(boundary - 2)
		if send(boundary-1) != first || send(boundary) == first {
			t.Fatal("wrong lease boundary", buffer)
		}
	}
}

func TestProbeAfterMissingPeer(t *testing.T) {
	for _, tc := range []struct {
		name           string
		noPeer, missAt int
		want           string
	}{
		{"two missed controls", 0, 5, "[1 3 5 7]"},
		{"confirmed", 0, 0, "[1 3 6 11]"},
		{"missing control on recovery", 0, 6, "[1 3 6 9]"},
		{"late evidence", 1, 0, "[1 2 5 10]"},
		{"global stall", 12, 0, "[1 2 3 4 5 6 7 8 9 10 11 12]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testPool(t, 1)
			s := quote.Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
			base := s.Next(time.Now(), 10).CutoffMS + 450
			var hits []int
			for i := 1; i <= 12; i++ {
				w := base + uint64(i-1)*450
				l, e := p.Acquire(0, 10, w)
				if e == ErrNoPayer {
					continue
				}
				if e != nil {
					t.Fatal(e)
				}
				hits = append(hits, i)
				if i <= tc.noPeer || i == tc.missAt || (tc.missAt == 5 && i == 3) {
					if l.Recovering != (tc.missAt != 0) {
						t.Fatal("uncorroborated probe penalized")
					}
					l.IsolateUnconfirmed()
				} else {
					l.IsolateSlow(s)
				}
				l.Finish(common.Hash{}, 0)
				if _, e := p.Acquire(0, 10, w); e != ErrNoPayer {
					t.Fatal("same-window repeat", e)
				}
			}
			if fmt.Sprint(hits) != tc.want {
				t.Fatal(hits)
			}
		})
	}
}

func TestTimeoutAcrossSkippedRotation(t *testing.T) {
	p := testPool(t, 1)
	s := quote.Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	base := s.Next(time.Now(), 10).CutoffMS + 450
	var hits []int
	for i := 1; i <= 12; i++ {
		if i == 2 {
			continue
		} // Another payer handled this window.
		l, err := p.Acquire(0, 10, base+uint64(i-1)*450)
		if err == ErrNoPayer {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		hits = append(hits, i)
		if l.RepeatedTimeout(s) {
			l.IsolateSlow(s)
		} else {
			l.IsolateUnconfirmed()
		}
		l.Finish(common.Hash{}, 0)
	}
	if fmt.Sprint(hits) != "[1 3 6 11]" {
		t.Fatal(hits)
	}
}

func TestSpareAvoidsRecentTimeoutOnRotationTie(t *testing.T) {
	p := testPool(t, 3)
	var payers [3]common.Address
	for i := range payers {
		l := reserve(t, p, uint8(i), 10)
		payers[i] = l.Payer.From
		if i < 2 {
			l.IsolateUnconfirmed()
		}
		l.Finish(common.Hash{}, 0)
	}
	primary, err := p.Acquire(0, 10, 11)
	if err != nil {
		t.Fatal(err)
	}
	defer primary.Finish(common.Hash{}, 0)
	spare, err := primary.TrySpare()
	if err != nil {
		t.Fatal(err)
	}
	defer spare.Finish(common.Hash{}, 0)
	if primary.Payer.From != payers[0] || spare.Payer.From != payers[2] {
		t.Fatal("primary order changed or spare repeated a timeout", primary.Payer.From, spare.Payer.From)
	}
}

func TestSpareLeaseDoesNotReplaceLiveCandidate(t *testing.T) {
	p := testPool(t, 3)
	primary, err := p.Acquire(0, 10, 100)
	if err != nil {
		t.Fatal(err)
	}
	spare, err := primary.TrySpare()
	if err != nil || spare.Payer.From == primary.Payer.From {
		t.Fatal("invalid spare", err)
	}
	if _, err = primary.TrySpare(); err != ErrNoPayer {
		t.Fatal("second spare", err)
	}
	if _, err = p.Acquire(0, 10, 100); err != ErrNoPayer {
		t.Fatal("duplicate writer", err)
	}
	other, err := p.Acquire(1, 10, 100)
	if err != nil || other.Payer.From == spare.Payer.From || other.Payer.From == primary.Payer.From {
		t.Fatal("lost independence", err)
	}
	primary.Finish(common.Hash{}, 0)
	spare.Finish(common.Hash{1}, 12)
	other.Finish(common.Hash{}, 0)
	if _, err = primary.TrySpare(); err != ErrNoPayer {
		t.Fatal("expired lease", err)
	}
	live, err := p.Acquire(0, 10, 100)
	if err != nil || live.Payer.From != spare.Payer.From {
		t.Fatal("replacement changed payer", err)
	}
	if _, err = live.TrySpare(); err != ErrNoPayer {
		t.Fatal("live replacement used spare", err)
	}
	live.Finish(common.Hash{}, 0)
}

// A best-effort preflight cannot reserve a turn after it returns no lease.
func TestSpareMissDoesNotBlockAnotherSlot(t *testing.T) {
	p := testPool(t, 2)
	primary, other := reserve(t, p, 0, 10), reserve(t, p, 1, 10)
	defer primary.Finish(common.Hash{}, 0)
	if _, err := primary.TrySpare(); err != ErrNoPayer {
		t.Fatal("expected busy pool", err)
	}
	other.Finish(common.Hash{}, 0)
	next, err := p.Acquire(2, 10, 10)
	if err != nil || next.Payer.From != other.Payer.From {
		t.Fatal("speculative request kept queue priority", err)
	}
	next.Finish(common.Hash{}, 0)
}

func TestSpareWakesWhenLastPrimaryAcquires(t *testing.T) {
	p := testPool(t, 3)
	primary := reserve(t, p, 0, 10)
	defer primary.Finish(common.Hash{}, 0)
	first, second := reserve(t, p, 1, 10), reserve(t, p, 2, 10)
	if _, err := p.Acquire(3, 10, 10); err != ErrNoPayer {
		t.Fatal("expected a queued primary", err)
	}
	first.Finish(common.Hash{}, 0)
	second.Finish(common.Hash{}, 0)

	ready := p.Availability()
	if _, err := primary.TrySpare(); err != ErrNoPayer {
		t.Fatal("spare bypassed the queue", err)
	}
	waiter := reserve(t, p, 3, 10)
	defer waiter.Finish(common.Hash{}, 0)
	select {
	case <-ready:
	default:
		t.Fatal("spare not notified when the last primary took its turn")
	}
	spare, err := primary.TrySpare()
	if err != nil || spare.Payer.From == waiter.Payer.From || spare.Payer.From == primary.Payer.From {
		t.Fatal("expected a distinct free payer", err)
	}
	spare.Finish(common.Hash{}, 0)
}

func TestCancelWaitPreservesOtherSlotsAndLaterWindows(t *testing.T) {
	p := testPool(t, 1)
	held := reserve(t, p, 0, 10)
	for _, slot := range []uint8{1, 2} {
		if _, err := p.Acquire(slot, 10, 11); err != ErrNoPayer {
			t.Fatal(err)
		}
	}
	held.Finish(common.Hash{}, 0)
	ready := p.Availability()
	p.CancelWait(1, 11)
	select {
	case <-ready:
	default:
		t.Fatal("next slot not notified")
	}
	p.CancelWait(2, 10)
	if _, err := p.Acquire(3, 10, 11); err != ErrNoPayer {
		t.Fatal("late cancellation cleared another window")
	}
	next, err := p.Acquire(2, 10, 11)
	if err != nil {
		t.Fatal("remaining waiter lost priority", err)
	}
	next.Finish(common.Hash{}, 0)
}

// A stalled prefix expires together. A live writer behind it retains priority.
func TestExpiredQueuePreservesLiveOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := new(GasPool)
		for i := range 64 {
			if p.turn(uint8(i), 0) {
				t.Fatal("grant with no capacity")
			}
		}
		if p.turn(65, 1) {
			t.Fatal("new writer bypassed queue")
		}
		time.Sleep(80 * time.Millisecond)
		if p.turn(62, 1) {
			t.Fatal("earlier leases still protected")
		}
		time.Sleep(21 * time.Millisecond)
		if p.turn(65, 1) {
			t.Fatal("live writer lost priority")
		}
		if !p.turn(62, 1) || !p.turn(65, 1) || len(p.waiting) != 0 {
			t.Fatalf("queue after expiration: %v", p.waiting)
		}
	})
}

// No transaction lands. Only expiry can free a nonce for another window.
func TestContinuousSlotCapacity(t *testing.T) {
	for _, tc := range []struct {
		size  int
		trust bool
		want  int
	}{{4, false, 8}, {7, false, 12}, {8, false, 12}, {2, true, 12}} {
		t.Run(fmt.Sprintf("payers%d/trust%t", tc.size, tc.trust), func(t *testing.T) {
			p := testPool(t, tc.size)
			if tc.trust {
				p.TrustRelayerDeadline()
			}
			count := 0
			for h := uint64(10); h < 22; h++ {
				p.Reconcile(t.Context(), gasChain{balance: 100}, h)
				w := h*450 + 180
				l, err := p.Acquire(0, h, w)
				if errors.Is(err, ErrNoPayer) {
					p.CancelWait(0, w)
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				count++
				l.Finish(common.Hash{byte(h)}, h+2)
			}
			if count != tc.want {
				t.Fatal(count, tc.want)
			}
		})
	}
}
