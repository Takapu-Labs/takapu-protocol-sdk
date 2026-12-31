package oracle

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/maker"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/transport"
	pb "github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/types"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
)

type cutoffReader struct {
	started, release chan struct{}
	calls            atomic.Int32
}

func (h *cutoffReader) BlockNumber() hexutil.Uint64 {
	if h.calls.Add(1) == 1 {
		close(h.started)
		<-h.release
		return 10
	}
	return 11
}

func TestPostCutoffPriceGetsFreshHead(t *testing.T) { checkQueuedHead(t, true) }

func TestQueuedPriceUsesAdvancedHead(t *testing.T) { checkQueuedHead(t, false) }

func checkQueuedHead(t *testing.T, cross bool) {
	h := &cutoffReader{started: make(chan struct{}), release: make(chan struct{})}
	d := Publisher{chain: testChain(t, h), layout: Layout{0: {1}}}
	now := time.Now()
	d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, EpochMS: now.UnixMilli() - 210, ValidBlocks: 2}
	s := &slotWorker{}
	s.started.Store(true)
	q := make(chan []quoteJob, 1)
	out := make(chan quoteJob, 1)
	push := func(at time.Time, head uint64, tick uint32) Window {
		d.head.Store(head)
		j, err := d.prepare(s, marketEvent{received: at, Ticks: map[uint32]uint32{1: tick}})
		if err != nil {
			t.Fatal(err)
		}
		q <- []quoteJob{j}
		return j.window
	}
	first, cached, wantHead, reads := now, uint64(9), uint64(10), int32(1)
	if cross {
		first, cached, wantHead, reads = now.Add(-35*time.Millisecond), 11, 11, 2
	}
	push(first, min(10, cached), 3000)
	s.queue = q
	d.cfg.OnError = func(_ uint8, e error) { t.Error(e) }
	go s.prepareJobs(t.Context(), &d, out)
	<-h.started
	push(now, cached, 3001)
	want := d.cfg.Schedule.Next(now, wantHead)
	close(q)
	close(h.release)
	j := <-out
	_, block, ticks, err := Unpack(j.word)
	if err != nil || uint64(block) != wantHead || ticks[0] != 3001 || j.head != wantHead || h.calls.Load() != reads || j.window != want || s.readyRevision.Load() != j.revision {
		t.Fatal(j, err)
	}
	if _, more := <-out; more {
		t.Fatal("stale price forwarded")
	}
}

func TestSigningSamplesOnlyCompatiblePrices(t *testing.T) {
	keys, err := DerivePayers(strings.Repeat("abandon ", 11)+"about", 1, 31337)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := NewGasPool(keys, common.Address{}, big.NewInt(1))
	if err != nil {
		t.Fatal(err)
	}
	chain := testChain(t, new(monitorRPC))
	if status := pool.Reconcile(t.Context(), chain, 10)[0]; status.State != "ready" {
		t.Fatal(status)
	}

	for _, change := range []string{"same", "window", "head", "cancel", "frame", "qty", "partial"} {
		t.Run(change, func(t *testing.T) {
			now := time.Now()
			d := Publisher{layout: Layout{0: {1, 2}}}
			d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, EpochMS: now.UnixMilli(), ValidBlocks: 2}
			d.head.Store(10)
			slot := new(slotWorker)
			price := marketEvent{received: now, Ticks: map[uint32]uint32{1: 3000, 2: 3001}}
			j, err := d.prepare(slot, price)
			if err != nil {
				t.Fatal(err)
			}
			switch change {
			case "window":
				price.received = now.Add(300 * time.Millisecond)
			case "head":
				d.head.Store(11)
			case "cancel":
				_, err = d.prepare(slot, marketEvent{received: now, Cancel: true})
			case "frame", "qty":
				event := price
				event.Frame = change == "frame"
				if change == "qty" {
					event.Qty = 100
				}
				_, err = d.prepare(slot, event)
			case "partial":
				if _, e := d.prepare(slot, marketEvent{received: now, Ticks: map[uint32]uint32{1: 3002}}); e == nil {
					t.Fatal("partial accepted")
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			price.Ticks = map[uint32]uint32{1: 3002, 2: 3010}
			n, err := d.prepare(slot, price)
			if err != nil {
				t.Fatal(err)
			}
			want := j
			if change == "same" {
				want = n
			}
			if got := slot.sample(j); got.revision != want.revision || got.word.Cmp(want.word) != 0 || got.window != want.window {
				t.Fatal(got, want)
			}
			d.pool = pool
			slot.readyRevision.Store(n.revision)
			lease, err := d.lease(t.Context(), slot, j)
			if err != nil || (lease != nil) != (change == "same") {
				t.Fatal("incompatible lease decision", change, err)
			}
			if lease != nil {
				lease.Finish(common.Hash{}, 0)
			}
		})
	}
}

func TestLastReplacementSamplesThroughOneRemainingAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		checkLastSample(t, 192*time.Millisecond, 35650*time.Microsecond, 35650*time.Microsecond, 3*time.Millisecond, false)
	})
}

// A lease that arrives after binding checks reduces the time remaining
// for sampling and signing in the next window.
func TestRotationIncludesLeaseWaitWhenSampling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		checkLastSample(t, 275*time.Millisecond, 50833*time.Microsecond, 63*time.Millisecond, 24*time.Millisecond, true)
	})
}

func checkLastSample(t *testing.T, remaining, elapsed, ready, after time.Duration, rotating bool) {
	d := Publisher{}
	d.cfg.Schedule.IntervalMS = 450
	j := quoteJob{head: 117, revision: 1, marketEvent: marketEvent{received: time.Now()}, word: big.NewInt(1)}
	j.window.CutoffMS = uint64(time.Now().Add(remaining).UnixMilli())
	s := &slotWorker{
		validHead: j.head, submitted: submission{head: j.head, cutoff: j.window.CutoffMS},
		submissionTime: 72 * time.Millisecond, latestInput: j,
	}
	if rotating {
		s.submitted.head--
		s.submitted.cutoff -= 450
	}
	s.latestInput.revision = 2
	time.AfterFunc(after, func() {
		s.validation.Lock()
		defer s.validation.Unlock()
		s.latestInput.revision, s.latestInput.word = 3, big.NewInt(3)
	})
	p := priceAttempt{job: j, elapsed: elapsed, leaseWait: ready}
	if !d.waitForSample(t.Context(), s, &p) {
		t.Fatal("sampling canceled")
	}
	if got := s.sample(j); got.revision != 3 || got.word.Int64() != 3 {
		t.Fatalf("sampled revision %d, missed final tick", got.revision)
	}
	if s.replacementTooLate(j, time.Until(time.UnixMilli(int64(j.window.CutoffMS))), 0) {
		t.Fatal("no time left to submit the sampled replacement")
	}
}

func TestSampleDelay(t *testing.T) {
	for _, tc := range []struct {
		remaining, latency, previous, want time.Duration
		recovering                         bool
	}{
		{360, 35, 75, 0, false},
		{352, 35, 169, 0, false}, // preserve the full signing budget after slow estimates
		{195, 35, 169, 0, false}, // a delayed head must use the remaining budget now
		{288, 36, 159, 0, true},  // first retry after a spare signed the previous update
		{250, 36, 75, 0, false},  // enough time for early admission and replacement
		{210, 36, 75, 0, false},
		{210, 36, 75, 0, true}, // leave room to switch payers
		{170, 36, 75, 0, false},
		{210, 50, 108, 30, false},
		{188, 51, 79, 8, false}, // late input still fits before signing
		{210, 25, 75, 0, false},
		{210, 25, 110, 30, false},
	} {
		p := priceAttempt{elapsed: tc.latency * time.Millisecond, leaseWait: tc.latency * time.Millisecond, reprobe: tc.recovering}
		if got := p.sampleDelay(tc.remaining*time.Millisecond, tc.previous*time.Millisecond, 450*time.Millisecond, false); got.Round(time.Millisecond) != tc.want*time.Millisecond {
			t.Fatal(tc, got)
		}
	}
}

func TestCarryOnlyLatestUnsentPrice(t *testing.T) {
	d := Publisher{layout: Layout{0: {1, 2}}}
	d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	d.head.Store(10)
	for _, change := range []string{"new", "frame", "qty", "partial", "cancel", "expired", "submitted", "unknown"} {
		t.Run(change, func(t *testing.T) {
			slot := new(slotWorker)
			e := marketEvent{received: time.Now(), Ticks: map[uint32]uint32{1: 3000, 2: 3001}}
			j, err := d.prepare(slot, e)
			if err != nil || !slot.canCarry(j) {
				t.Fatal("fresh price rejected", err)
			}
			switch change {
			case "expired":
				j.received = j.received.Add(-maxPriceAge)
			case "submitted":
				slot.remember(j)
			case "unknown":
				slot.remember(j)
				slot.uncertain = true
			default:
				switch change {
				case "frame":
					e.Frame = true
				case "qty":
					e.Qty = 1
				case "partial":
					delete(e.Ticks, 2)
				case "cancel":
					e = marketEvent{received: time.Now(), Cancel: true}
				}
				_, err = d.prepare(slot, e)
				if (err != nil) != (change == "partial") {
					t.Fatal(err)
				}
				j.carried = true
				if !slot.invalid(j) {
					t.Fatal("obsolete carry still sendable")
				}
			}
			if slot.canCarry(j) {
				t.Fatal("obsolete price retained")
			}
			if err := d.carry(t.Context(), slot, &j); err != nil || j.word != nil {
				t.Fatal("obsolete price kept its signed block", j.word, err)
			}
		})
	}
}

func TestTransitionReadsAreBoundedAndShared(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &latePayerRPC{monitorRPC: new(monitorRPC), headDelay: 45 * time.Millisecond}
		h.head.Store(10)
		d := Publisher{chain: testChain(t, h)}
		d.cfg.Schedule = Schedule{IntervalMS: 1000, ValidBlocks: 2}
		d.head.Store(10)
		cutoff := uint64(time.Now().Add(460 * time.Millisecond).UnixMilli())
		j := quoteJob{head: 10, window: Window{CutoffMS: cutoff}}
		prev := submission{head: 10, cutoff: cutoff - 1000}

		// All slots are waiting on the same transition, even on a stalled chain.
		for range 8 {
			go func() {
				got, err := d.priceHead(t.Context(), &slotWorker{submitted: prev}, j)
				if err != nil || got != 10 {
					t.Error(got, err)
				}
			}()
		}
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		if calls := h.headCalls.Load(); calls != 2 {
			t.Fatalf("unchanged head took %d RPC calls", calls)
		}
		// Both reads fail. Only an independent, newer observation can
		// salvage the price. A later waiter should reuse it without RPC.
		h.headErr = errors.New("head unavailable")
		if _, err := d.priceHead(t.Context(), &slotWorker{submitted: prev}, j); err == nil || h.headCalls.Load() != 4 {
			t.Fatal("failed probes reused the previous height", err, h.headCalls.Load())
		}
		time.AfterFunc(10*time.Millisecond, func() { d.head.Store(11) })
		if got, err := d.priceHead(t.Context(), &slotWorker{submitted: prev}, j); err != nil || got != 11 || h.headCalls.Load() != 6 {
			t.Fatal("lost concurrent head update", got, err, h.headCalls.Load())
		}
		if got, err := d.priceHead(t.Context(), &slotWorker{submitted: prev}, j); err != nil || got != 11 || h.headCalls.Load() != 6 {
			t.Fatal("missed observed head", got, err, h.headCalls.Load())
		}
	})
}

// The first request is still reading the previous block when H+1 appears.
type lateHeadRPC struct{ calls atomic.Int32 }

func (h *lateHeadRPC) BlockNumber() (hexutil.Uint64, error) {
	if h.calls.Add(1) == 1 {
		time.Sleep(175 * time.Millisecond)
		return 10, nil
	}
	time.Sleep(35 * time.Millisecond)
	return 11, nil
}

func TestLateHeadWakesAllPayers(t *testing.T) {
	for _, left := range []int{190, 320} {
		t.Run(fmt.Sprint(left), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := Publisher{chain: testChain(t, new(lateHeadRPC)), wakes: []chan struct{}{make(chan struct{}, 1), make(chan struct{}, 1)}}
				d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
				d.head.Store(10)
				s := new(slotWorker)
				cutoff := uint64(time.Now().UnixMilli() + int64(left))
				s.remember(quoteJob{head: 10, word: big.NewInt(1), window: Window{CutoffMS: cutoff - 450}})
				ctx, stop := context.WithTimeout(t.Context(), 150*time.Millisecond)
				defer stop()
				h, err := d.priceHead(ctx, s, quoteJob{head: 10, window: Window{CutoffMS: cutoff}})
				time.Sleep(180 * time.Millisecond) // The older response has now returned.
				if err != nil || h != 11 || d.head.Load() != 11 || len(d.wakes[0]) != 1 || len(d.wakes[1]) != 1 {
					t.Fatal(h, err, d.head.Load())
				}
			})
		})
	}
}

func TestReconnectRejectsQueuedCarry(t *testing.T) {
	m, _, _ := frameTestClient(t)
	d := Publisher{layout: Layout{0: {1}}}
	d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	d.head.Store(10)
	s := &slotWorker{session: m, frameGeneration: m.Status().Generation}
	s.started.Store(true)
	j, e := d.prepare(s, marketEvent{received: time.Now(), Ticks: map[uint32]uint32{1: 3000}})
	if e != nil {
		t.Fatal(e)
	}
	s.readyRevision.Store(j.revision)
	if !s.canCarry(j) || s.invalid(j) {
		t.Fatal("fresh job unexpectedly invalid")
	}
	if e = m.Reconnect(t.Context()); e != nil {
		t.Fatal(e)
	}
	if !s.invalid(j) {
		t.Fatal("old generation still eligible for a lease")
	}
	_, e = m.UpdateOracleAtGeneration(t.Context(), &pb.OracleUpdate{Tx: []byte{1}}, j.generation)
	var fail *maker.PublishError
	if !errors.As(e, &fail) || fail.Outcome != maker.NotSent {
		t.Fatal("stale request selected new socket", e)
	}
	h := new(monitorRPC)
	h.head.Store(11)
	d.chain = testChain(t, h)
	j.window.CutoffMS = uint64(time.Now().UnixMilli() - 1)
	if e = d.carry(t.Context(), s, &j); e != nil {
		t.Fatal(e)
	}
	if j.word != nil || s.canCarry(j) {
		t.Fatal("old price remains eligible for carry", s.frameGeneration, m.Status().Generation)
	}
}

type oneFailedHeadRead struct {
	stale bool
	n     atomic.Int32
	delay time.Duration
}

func (h *oneFailedHeadRead) BlockNumber() (hexutil.Uint64, error) {
	if h.n.Add(1) == 1 {
		time.Sleep(h.delay)
		if h.stale {
			return 9, nil
		}
		return 0, errors.New("one lost response")
	}
	time.Sleep(16 * time.Millisecond)
	return 11, nil
}

func TestLateHeadSurvivesOneFailedRead(t *testing.T) {
	t.Run("immediate", func(t *testing.T) { checkFailedRead(t, &oneFailedHeadRead{}) })
	t.Run("in flight", func(t *testing.T) { checkFailedRead(t, &oneFailedHeadRead{delay: 15 * time.Millisecond}) })
	t.Run("stale replica", func(t *testing.T) { checkFailedRead(t, &oneFailedHeadRead{delay: 15 * time.Millisecond, stale: true}) })
}

func checkFailedRead(t *testing.T, reader *oneFailedHeadRead) {
	d := Publisher{chain: testChain(t, reader), wakes: []chan struct{}{make(chan struct{}, 1), make(chan struct{}, 1)}}
	d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	d.head.Store(10)
	s := new(slotWorker)
	cutoff := uint64(time.Now().UnixMilli() + 190)
	s.remember(quoteJob{head: 10, word: big.NewInt(1), window: Window{CutoffMS: cutoff - 450}})
	ctx, stop := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer stop()
	h, err := d.priceHead(ctx, s, quoteJob{head: 10, window: Window{CutoffMS: cutoff}})
	if err != nil || h != 11 || d.head.Load() != 11 || len(d.wakes[0]) != 1 || len(d.wakes[1]) != 1 {
		t.Fatal(h, err, d.head.Load())
	}
}

func TestSharedHeadSurvivesFirstSlotCancellation(t *testing.T) {
	h := &cutoffReader{started: make(chan struct{}), release: make(chan struct{})}
	defer close(h.release)
	d := Publisher{chain: testChain(t, h)}
	d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	d.head.Store(10)
	s, u := new(slotWorker), new(slotWorker)
	cutoff := uint64(time.Now().UnixMilli() + 190)
	prev := quoteJob{head: 10, word: big.NewInt(1), window: Window{CutoffMS: cutoff - 450}}
	j := quoteJob{head: 10, window: Window{CutoffMS: cutoff}}
	s.remember(prev)
	u.remember(prev)
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { _, e := d.priceHead(ctx, s, j); done <- e }()
	<-h.started
	defer stop()
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	v, err := d.priceHead(t.Context(), u, j)
	if v != 11 || err != nil {
		t.Fatal(v, err, t.Context().Err())
	}
}

func TestReplacementNeedsSlackButFirstPriceDoesNot(t *testing.T) {
	s := slotWorker{submitted: submission{head: 10, cutoff: 450}, submissionTime: 71554 * time.Microsecond}
	j := quoteJob{head: 10, window: Window{CutoffMS: 450}}
	if !s.replacementTooLate(j, 71699*time.Microsecond, 0) || s.replacementTooLate(j, 90*time.Millisecond, 0) {
		t.Fatal("ACK jitter was not included in the replacement budget")
	}
	// A previous ACK joined an in-flight relay read. The next request
	// needs its own signature and admission, even if that ACK was fast.
	s.submissionTime = 45507 * time.Microsecond
	if !s.replacementTooLate(j, 55621*time.Microsecond, 51*time.Millisecond) || s.replacementTooLate(j, 120*time.Millisecond, 51*time.Millisecond) {
		t.Fatal("replacement ignored current RPC latency")
	}
	// One preparation spike during the last burst must not be counted
	// again for both signing and admission. Preserve one full slow leg.
	s.submissionTime = 13420 * time.Microsecond
	if s.replacementTooLate(j, 224*time.Millisecond, 108*time.Millisecond) ||
		!s.replacementTooLate(j, 125*time.Millisecond, 108*time.Millisecond) {
		t.Fatal("transient preparation delay suppressed the final replacement or lost its ACK reserve")
	}
	j.window.CutoffMS += 450
	if s.replacementTooLate(j, 71699*time.Microsecond, 51*time.Millisecond) {
		t.Fatal("first candidate in a new window suppressed")
	}
}

type expiredHeadRead struct{}

func (expiredHeadRead) BlockNumber() hexutil.Uint64 {
	time.Sleep(2 * maxPriceAge)
	return 11
}

// A long manual snapshot window must not extend the lifetime of a detached
// shared read after its price and the last listener have expired.
func TestExpiredSharedHeadDoesNotWakeAccounts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := Publisher{chain: testChain(t, expiredHeadRead{}), wakes: []chan struct{}{make(chan struct{}, 1)}}
		d.cfg.Schedule = Schedule{IntervalMS: 300000, CutoffMS: 240000, ValidBlocks: 1}
		d.head.Store(10)
		s := new(slotWorker)
		cutoff := uint64(time.Now().Add(2 * time.Minute).UnixMilli())
		s.remember(quoteJob{head: 10, word: big.NewInt(1), window: Window{CutoffMS: cutoff - 300000}})
		ctx, cancel := context.WithTimeout(t.Context(), maxPriceAge)
		defer cancel()
		_, err := d.priceHead(ctx, s, quoteJob{marketEvent: marketEvent{received: time.Now()}, head: 10, window: Window{CutoffMS: cutoff}})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		time.Sleep(2 * maxPriceAge)
		if d.head.Load() != 10 || len(d.wakes[0]) != 0 {
			t.Fatal("expired probe published a late head", d.head.Load())
		}
	})
}

func testWindow(t *testing.T, cutoff int64) (*Publisher, *monitorRPC) {
	t.Helper()
	h := new(monitorRPC)
	h.head.Store(10)
	d := &Publisher{chain: testChain(t, h), layout: Layout{0: {1, 2}}}
	d.head.Store(10)
	d.cfg.Schedule = Schedule{EpochMS: time.Now().UnixMilli(), IntervalMS: 450, CutoffMS: cutoff, ValidBlocks: 2}
	return d, h
}

// A Maker session may reconnect after a cutoff. The same
// input must never become eligible for a third window, even before its
// one-second freshness limit and on a stalled chain.
func TestReconnectCannotExtendCarry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, _ := testWindow(t, 200)
		slot := new(slotWorker)
		j, err := d.prepare(slot, marketEvent{received: time.Now(), Ticks: map[uint32]uint32{1: 3000, 2: 3001}})
		if err != nil {
			t.Fatal(err)
		}
		slot.readyRevision.Store(j.revision)
		queued := j
		time.Sleep(200 * time.Millisecond)
		if err := d.carry(t.Context(), slot, &j); err != nil || !j.carried {
			t.Fatalf("missed first carry, err=%v", err)
		}
		if ok, err := d.assignWindow(t.Context(), slot, &j); err != nil || !ok || j.window.CutoffMS != queued.window.CutoffMS+450 {
			t.Fatalf("valid carry rejected, ok=%v window=%v err=%v", ok, j.window, err)
		}
		time.Sleep(450 * time.Millisecond)
		for _, delayed := range []quoteJob{queued, j} {
			if ok, err := d.assignWindow(t.Context(), slot, &delayed); err != nil || ok {
				t.Errorf("age=%s carried=%v admitted=%v err=%v", time.Since(delayed.received), delayed.carried, ok, err)
			}
		}
	})
}

func TestPriceExpiresAtLastCutoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, _ := testWindow(t, 200)
		slot := new(slotWorker)
		j, err := d.prepare(slot, marketEvent{received: time.Now(), Ticks: map[uint32]uint32{1: 5, 2: 6}})
		if err != nil {
			t.Fatal(err)
		}
		if expiry := d.priceExpiry(j); expiry.Sub(j.received) != 650*time.Millisecond {
			t.Fatal(expiry.Sub(j.received))
		}
		time.Sleep(650 * time.Millisecond)
		ready, err := d.assignWindow(t.Context(), slot, &j)
		if ready || err != nil || slot.submitted != (submission{}) {
			t.Fatal(err, slot.submitted)
		}
	})
}

func TestLongWindowPreservesTimeToSignAfterRotation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := new(latePayerRPC)
		d := latePayerDemo(t, 2, h)
		h.head.Store(11)
		d.head.Store(11)
		d.pool.Reconcile(t.Context(), d.chain, 11)
		now := time.Now()
		d.cfg.Schedule = Schedule{EpochMS: now.UnixMilli(), IntervalMS: 4000, CutoffMS: 3900, ValidBlocks: 2}
		s := &slotWorker{stream: NewStream(31337, h.address, 0)}
		price := func(at time.Time, tick uint32) quoteJob {
			j, err := d.prepare(s, marketEvent{received: at, Ticks: map[uint32]uint32{1: tick}})
			if err != nil {
				t.Fatal(err)
			}
			s.markReady(j.revision)
			return j
		}
		old := price(now.Add(-200*time.Millisecond), 3000)
		lease, err := d.pool.Acquire(0, 11, old.window.CutoffMS)
		if err != nil {
			t.Fatal(err)
		}
		lease.Finish(common.Hash{1}, old.window.Deadline)
		s.remember(old)

		// No more inputs or blocks arrive. Waiting for half a four-second
		// window would consume the entire lifetime of this price.
		fresh := price(now, 3001)
		req := drainFinalPrice(t, d, s, fresh)
		if time.Since(now) >= maxPriceAge || s.submitted.revision != fresh.revision || req.Deadline != 13 {
			t.Fatal("rotation missed the input deadline", time.Since(now), s.submitted)
		}
	})
}

func TestDelayedRepackCannotTurnPriceIntoCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &latePayerRPC{headDelay: 30 * time.Millisecond}
		d := latePayerDemo(t, 2, h)
		d.head.Store(10)
		d.cfg.Schedule.EpochMS = time.Now().UnixMilli()
		d.cfg.Schedule.CutoffMS = 20
		s := &slotWorker{stream: NewStream(31337, h.address, 0)}
		j, err := d.prepare(s, marketEvent{received: time.Now(), Ticks: map[uint32]uint32{1: 3000}})
		if err != nil {
			t.Fatal(err)
		}
		s.markReady(j.revision)
		// The fee header and monitor see H+1. The first repack reads the
		// old height after cutoff, leaving a price without a packed word.
		time.AfterFunc(10*time.Millisecond, func() { d.head.Store(11) })
		time.AfterFunc(45*time.Millisecond, func() {
			h.head.Store(11)
			if st := d.pool.ReconcileAccount(t.Context(), d.chain, 11, 1); st.State != "ready" {
				t.Error(st.State)
			}
		})
		req := drainFinalPrice(t, d, s, j)
		word, err := d.layout.Pack(s.id, 11, j.Ticks)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Contains(req.Tx, common.BigToHash(word).Bytes()) || req.Deadline != 13 || s.submitted.head != 11 || s.submitted.revision != j.revision {
			t.Fatal("expected the original price at the new height", len(req.Tx), req.Deadline, s.submitted)
		}
	})
}

// After the final input the preceding snapshot may still be mining.
// Wait for its new block without occupying a payer or bypassing a cancel.
func TestStoppedInputDuringPreviousSnapshot(t *testing.T) {
	for _, change := range []string{"quiet", "cancel", "new price"} {
		t.Run(change, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, h := testWindow(t, 400)
				slot := new(slotWorker)
				slot.remember(quoteJob{head: 10, word: big.NewInt(1), window: d.cfg.Schedule.Next(time.Now().Add(-100*time.Millisecond), 10)})
				j, err := d.prepare(slot, marketEvent{received: time.Now(), Ticks: map[uint32]uint32{1: 3000, 2: 3001}})
				if err != nil {
					t.Fatal(err)
				}
				slot.readyRevision.Store(j.revision)
				cutoff := j.window.CutoffMS
				time.AfterFunc(100*time.Millisecond, func() {
					h.head.Store(11)
					if change == "quiet" {
						return
					}
					e := marketEvent{received: time.Now(), Cancel: change == "cancel"}
					if !e.Cancel {
						e.Ticks = map[uint32]uint32{1: 3002, 2: 3003}
					}
					if _, err := d.prepare(slot, e); err != nil {
						t.Error(err)
					}
				})
				ok, err := d.assignWindow(t.Context(), slot, &j)
				if err != nil || ok != (change == "quiet") {
					t.Fatalf("admitted=%v err=%v", ok, err)
				}
				if ok {
					_, block, ticks, err := Unpack(j.word)
					if err != nil || j.head != 11 || block != 11 || ticks != [8]uint32{3000, 3001} || j.window.CutoffMS != cutoff || j.window.Deadline != 13 {
						t.Fatal(j.head, block, ticks, j.window, err)
					}
				}
			})
		})
	}
}

// The final burst may go quiet while the preceding snapshot is being mined.
func TestQuietRotationUsesObservedHead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &latePayerRPC{}
		d := latePayerDemo(t, 2, h)
		start := time.Now()
		d.cfg.Schedule.EpochMS = start.UnixMilli() - 250
		d.head.Store(10)
		s := &slotWorker{submitted: submission{head: 10}}
		s.started.Store(true)
		j, err := d.prepare(s, marketEvent{received: start, Ticks: map[uint32]uint32{1: 3000}})
		if err != nil {
			t.Fatal(err)
		}
		s.readyRevision.Store(j.revision)
		s.submitted.cutoff = j.window.CutoffMS - 450
		s.wake = make(chan struct{}, 1)
		d.slots = map[uint8]*slotWorker{0: s}
		time.AfterFunc(125*time.Millisecond, func() { h.head.Store(11); d.observePriceHead(10, 11) })
		ok, err := d.assignWindow(t.Context(), s, &j)
		if err != nil || !ok || j.head != 11 || j.window.Deadline != 13 || time.Since(start) > 150*time.Millisecond {
			t.Fatalf("quiet rotation: head=%d deadline=%d ready=%v elapsed=%s err=%v", j.head, j.window.Deadline, ok, time.Since(start), err)
		}
	})
}

// A queued price can cross the cutoff during a handshake. Use the first
// fresh head directly, without bouncing through errNewHead for another read.
func TestHandshakeCrossingRebuildsLatestPrice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, h := testWindow(t, 200)
		s := new(slotWorker)
		now := time.Now()
		j, err := d.prepare(s, marketEvent{received: now, Ticks: map[uint32]uint32{1: 3000, 2: 3001}})
		if err != nil {
			t.Fatal(err)
		}
		s.markReady(j.revision)
		time.Sleep(201 * time.Millisecond)
		h.head.Store(11)
		ok, err := d.assignWindow(t.Context(), s, &j)
		if err != nil || !ok || !j.carried || j.word == nil || j.received != now || j.window.Deadline != 13 {
			t.Fatalf("ok=%v job=%+v err=%v", ok, j, err)
		}
		_, head, ticks, err := Unpack(j.word)
		if err != nil || head != 11 || ticks != [8]uint32{3000, 3001} {
			t.Fatal(head, ticks, err)
		}
	})
}

// A quiet slot may already have a head notification queued when a newer price arrives.
func TestCoalescedWakeSupersedesQuietRotation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := latePayerDemo(t, 2, new(latePayerRPC))
		start := time.Now()
		d.cfg.Schedule.EpochMS = start.UnixMilli() - 250
		d.head.Store(10)
		s := &slotWorker{wake: make(chan struct{}, 1), submitted: submission{head: 10}}
		j, err := d.prepare(s, marketEvent{received: start, Ticks: map[uint32]uint32{1: 3000}})
		if err != nil {
			t.Fatal(err)
		}
		s.submitted.cutoff = j.window.CutoffMS - 450
		s.markReady(j.revision)
		time.AfterFunc(13*time.Millisecond, func() {
			s.markReady(j.revision + 1)
			s.markReady(j.revision + 2)
		})
		ok, err := d.assignWindow(t.Context(), s, &j)
		if err != nil || ok || s.readyRevision.Load() != j.revision+2 || time.Since(start) != 13*time.Millisecond {
			t.Fatalf("stale rotation ready=%v latest=%d wait=%s err=%v", ok, s.readyRevision.Load(), time.Since(start), err)
		}
	})
}

// Slots at one cutoff can share a live read. A cancelled leader cannot
// poison a follower and a different window must observe the new height.
func TestOrdinaryReadIsScopedToWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &cutoffReader{started: make(chan struct{}), release: make(chan struct{})}
		d := Publisher{chain: testChain(t, h)}
		d.cfg.Schedule.IntervalMS = 450
		j := quoteJob{head: 10, window: Window{CutoffMS: uint64(time.Now().Add(450 * time.Millisecond).UnixMilli())}}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		first := make(chan error, 1)
		go func() { _, err := d.priceHead(ctx, new(slotWorker), j); first <- err }()
		<-h.started
		next := make(chan uint64, 1)
		go func() {
			v, err := d.priceHead(t.Context(), new(slotWorker), j)
			if err != nil {
				t.Error(err)
			}
			next <- v
		}()
		synctest.Wait()
		cancel()
		if err := <-first; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		other := j
		other.window.CutoffMS += 450
		if v, err := d.priceHead(t.Context(), new(slotWorker), other); err != nil || v != 11 {
			t.Fatal(v, err)
		}
		close(h.release)
		if got := <-next; got != 10 || h.calls.Load() != 2 {
			t.Fatal(got, h.calls.Load())
		}
		if v, err := d.priceHead(t.Context(), new(slotWorker), j); err != nil || v != 11 || h.calls.Load() != 3 {
			t.Fatal(v, err, h.calls.Load())
		}
	})
}

type refusedWrite struct{}

func (*refusedWrite) Send(context.Context, transport.Message) (transport.Reply, bool, error) {
	return transport.Reply{}, false, context.DeadlineExceeded
}

// Selection happens after the writer dequeues a job. An unsent signed sample
// must retain its actual revision and lifetime when the socket misses cutoff.
func TestCarryUsesSampledRevision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, h := signingDemo(t, 1)
		s := &slotWorker{stream: NewStream(31337, h.address, 0)}
		price := func(tick uint32) quoteJob {
			j, err := d.prepare(s, marketEvent{received: time.Now(), Ticks: map[uint32]uint32{1: tick}})
			if err != nil {
				t.Fatal(err)
			}
			s.markReady(j.revision)
			return j
		}
		j := price(3000)
		time.Sleep(time.Millisecond)
		latest := price(3001)
		err := d.submit(t.Context(), new(refusedWrite), s, &j)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		time.Sleep(time.Until(time.UnixMilli(int64(latest.window.CutoffMS))))
		if j.revision != latest.revision || !j.received.Equal(latest.received) || j.word.Cmp(latest.word) != 0 || !s.deferUnsent(j, err) || s.uncertain || s.submitted.head != 0 {
			t.Fatal("lost unsent sample or consumed nonce", j.revision, s.submitted)
		}
	})
}

// A slow ACK followed by fast RPCs used to leave less time than the
// replacement guard requires. The two decisions must share one budget.
func TestLateSampleCannotConsumeReplacementBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := Publisher{}
		d.cfg.Schedule.IntervalMS = 450
		j := quoteJob{head: 84, revision: 75, word: big.NewInt(6409), marketEvent: marketEvent{received: time.Now()}}
		cutoff := time.Now().Add(244 * time.Millisecond)
		j.window.CutoffMS = uint64(cutoff.UnixMilli())
		s := slotWorker{validHead: j.head, submitted: submission{head: j.head, cutoff: j.window.CutoffMS}, submissionTime: 137480 * time.Microsecond, latestInput: j}
		s.latestInput.revision, s.latestInput.word = 97, big.NewInt(6431)
		p := priceAttempt{job: j, elapsed: 751 * time.Microsecond, leaseWait: 752 * time.Microsecond}
		if !d.waitForSample(t.Context(), &s, &p) || s.sample(j).word.Int64() != 6431 || s.replacementTooLate(j, time.Until(cutoff), p.elapsed) {
			t.Fatalf("last tick cannot be submitted with %s left", time.Until(cutoff))
		}
	})
}

// A delayed first observation can still report the previous Snapshot.
// Do not cancel the already running second observation on that response.
type crossingRPC struct{ calls atomic.Int32 }

func (r *crossingRPC) BlockNumber() hexutil.Uint64 {
	n := r.calls.Add(1)
	time.Sleep(35 * time.Millisecond)
	if n == 1 {
		return 10
	}
	return 11
}

func TestTransitionKeepsSecondObservation(t *testing.T) {
	for _, left := range []time.Duration{190, 220} {
		synctest.Test(t, func(t *testing.T) {
			r := new(crossingRPC)
			d := Publisher{chain: testChain(t, r), wakes: []chan struct{}{make(chan struct{}, 1)}}
			d.cfg.Schedule = Schedule{IntervalMS: 450, ValidBlocks: 2}
			d.head.Store(10)
			cutoff := uint64(time.Now().Add(left * time.Millisecond).UnixMilli())
			j := quoteJob{head: 10, window: Window{CutoffMS: cutoff}}
			var slots [8]slotWorker
			for i := range slots {
				slots[i].submitted = submission{head: 10, cutoff: cutoff - 450}
				go func() {
					h, err := d.priceHead(t.Context(), &slots[i], j)
					if err != nil || h != 11 {
						t.Errorf("slot %d used head=%d err=%v", i, h, err)
					}
				}()
			}
			time.Sleep(80 * time.Millisecond)
			synctest.Wait()
			if d.head.Load() != 11 || r.calls.Load() < 2 || r.calls.Load() > 7 || left == 220 && r.calls.Load() != 2 || len(d.wakes[0]) != 1 {
				t.Fatalf("head=%d calls=%d wakes=%d", d.head.Load(), r.calls.Load(), len(d.wakes[0]))
			}
		})
	}
}

func TestBarriersRetirePriorSample(t *testing.T) {
	for _, barrier := range []marketEvent{{Cancel: true}, {Frame: true, Ticks: map[uint32]uint32{1: 3, 2: 4}}, {Ticks: map[uint32]uint32{1: 3}}} {
		d, _ := testWindow(t, 400)
		s := new(slotWorker)
		e := marketEvent{received: time.Now(), Ticks: map[uint32]uint32{1: 1, 2: 2}}
		old, err := d.prepare(s, e)
		if err != nil {
			t.Fatal(err)
		}
		barrier.received = time.Now()
		barrierJob, err := d.prepare(s, barrier)
		if (err != nil) != (len(barrier.Ticks) == 1) {
			t.Fatal(err)
		}
		newer, err := d.prepare(s, e)
		if err != nil || !s.invalid(old) || s.sample(old).revision != old.revision || s.canCarry(old) || s.canCarry(barrierJob) || !s.canCarry(newer) {
			t.Fatalf("barrier %+v left stale work eligible: %v", barrier, err)
		}
	}
}

// A late Snapshot changes height between the second and third responses.
// Eight slots share the burst and join all outstanding calls before return.
type delayedSnapshotRPC struct {
	calls, active atomic.Int32
	advanced      time.Time
}

func (r *delayedSnapshotRPC) BlockNumber(ctx context.Context) (hexutil.Uint64, error) {
	r.calls.Add(1)
	r.active.Add(1)
	defer r.active.Add(-1)
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-time.After(35 * time.Millisecond):
	}
	if !r.advanced.IsZero() && !time.Now().Before(r.advanced) {
		return 11, nil
	}
	return 10, nil
}

func TestLateSnapshotSharedBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := new(delayedSnapshotRPC)
		d := Publisher{chain: testChain(t, r)}
		d.cfg.Schedule = Schedule{IntervalMS: 450, ValidBlocks: 2}
		d.head.Store(10)
		cutoff := uint64(time.Now().UnixMilli() + 220)
		j := quoteJob{head: 10, window: Window{CutoffMS: cutoff}}
		s := &slotWorker{submitted: submission{head: 10, cutoff: cutoff - 450}}
		if got, err := d.priceHead(t.Context(), s, j); err != nil || got != 10 || r.calls.Load() != 2 {
			t.Fatal(got, err, r.calls.Load())
		}
		start := time.Now()
		r.advanced = start.Add(48 * time.Millisecond)
		for range 8 {
			go func() {
				got, err := d.priceHead(t.Context(), s, j)
				if err != nil || got != 11 || time.Since(start) > 55*time.Millisecond {
					t.Errorf("head=%d err=%v after %s", got, err, time.Since(start))
				}
			}()
		}
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		if r.calls.Load() > 14 || r.active.Load() != 0 || d.head.Load() != 11 {
			t.Fatal(r.calls.Load(), r.active.Load(), d.head.Load())
		}
	})
}

// A 35ms read must not invalidate the last input at the transition boundary.
// Stop input, pass the original cutoff and require exactly one usable carry.
func TestTransitionRetainsFinalInput(t *testing.T) {
	for _, left := range []int64{89, 90, 95, 110, 112} {
		t.Run(fmt.Sprint(left), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := new(delayedSnapshotRPC)
				d := Publisher{chain: testChain(t, r), layout: Layout{0: {1}}}
				now := time.Now()
				d.cfg.Schedule = Schedule{EpochMS: now.UnixMilli(), IntervalMS: 450, CutoffMS: left, ValidBlocks: 2}
				d.head.Store(10)
				cutoff := uint64(now.UnixMilli() + left)
				s := &slotWorker{submitted: submission{head: 10, cutoff: cutoff - 450, revision: 1}}
				s.latestInput.revision = 1
				j, err := d.prepare(s, marketEvent{received: now, Ticks: map[uint32]uint32{1: 3000}})
				if err != nil {
					t.Fatal(err)
				}
				if h, err := d.readHead(t.Context(), s, j); err != nil || h != 10 || !s.canCarry(j) {
					t.Fatalf("input lost at %dms: head=%d err=%v", left, h, err)
				}
				time.Sleep(time.Until(now.Add(time.Duration(left) * time.Millisecond)))
				r.advanced = time.Now()
				ok, err := d.assignWindow(t.Context(), s, &j)
				_, head, ticks, decode := Unpack(j.word)
				if err != nil || !ok || !j.carried || j.received != now || j.window.CutoffMS != cutoff+450 || head != 11 || decode != nil || ticks[0] != 3000 || s.deferUnsent(j, nil) {
					t.Fatalf("wrong carry: %+v err=%v", j, err)
				}
			})
		})
	}
}

// A first probe starting with 186ms left used to end just before mining.
// Starting a new flight then cost another full RPC round.
func TestFirstLateProbeCoversMiningGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		r := &delayedSnapshotRPC{advanced: start.Add(58 * time.Millisecond)}
		d := Publisher{chain: testChain(t, r)}
		d.cfg.Schedule = Schedule{IntervalMS: 450, ValidBlocks: 2}
		d.head.Store(10)
		cutoff := uint64(start.UnixMilli() + 186)
		j := quoteJob{head: 10, window: Window{CutoffMS: cutoff}}
		s := &slotWorker{submitted: submission{head: 10, cutoff: cutoff - 450}}
		got, err := d.priceHead(t.Context(), s, j)
		elapsed := time.Since(start)
		time.Sleep(100 * time.Millisecond)
		if err != nil || got != 11 || elapsed > 65*time.Millisecond || r.calls.Load() > 7 || r.active.Load() != 0 {
			t.Fatalf("head=%d elapsed=%s calls=%d active=%d err=%v", got, elapsed, r.calls.Load(), r.active.Load(), err)
		}
	})
}
