package oracle

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
)

func TestSlowPayerRequiresIndependentWindowEvidence(t *testing.T) {
	s, other := new(slotWorker), new(slotWorker)
	d := Publisher{slots: map[uint8]*slotWorker{0: s, 1: other}}
	now := time.Now()
	s.probe.Store(&signProbe{cutoff: 1100, start: now, end: now})
	other.probe.Store(&signProbe{cutoff: 650, start: now, end: now})
	if d.healthyPeer(t.Context(), s, 1100, now, now.Add(70*time.Millisecond), 35*time.Millisecond) {
		t.Fatal("prior window or same payer used as control")
	}
	other.probe.Store(&signProbe{cutoff: 1100, start: now.Add(-time.Second), end: now.Add(-time.Millisecond)})
	if d.healthyPeer(t.Context(), s, 1100, now, now.Add(70*time.Millisecond), 35*time.Millisecond) {
		t.Fatal("stale success within the same window")
	}
	other.probe.Store(&signProbe{cutoff: 1100, start: now.Add(80 * time.Millisecond), end: now.Add(115 * time.Millisecond)})
	if d.healthyPeer(t.Context(), s, 1100, now, now.Add(70*time.Millisecond), 35*time.Millisecond) {
		t.Fatal("non-overlapping peer accepted")
	}
	other.probe.Store(&signProbe{cutoff: 1100, start: now, end: now})
	if !d.healthyPeer(t.Context(), s, 1100, now, now.Add(70*time.Millisecond), 35*time.Millisecond) {
		t.Fatal("missing successful peer")
	}
	slow := new(slotWorker)
	d.slots[2] = slow
	end := now.Add(120 * time.Millisecond)
	for _, finished := range []time.Time{{}, now.Add(95 * time.Millisecond)} {
		slow.probe.Store(&signProbe{cutoff: 1100, start: now, end: finished})
		if d.healthyPeer(t.Context(), s, 1100, now, end, 35*time.Millisecond) {
			t.Fatal("one fast peer masked a shared slowdown", finished)
		}
	}
}

func TestRecoveringPayerReservesSpareAndAdmission(t *testing.T) {
	const rpcTime = 36 * time.Millisecond
	// A recovering payer must leave room for a spare to sign and reach
	// admission even when the binding checks took longer than expected.
	for _, tc := range []struct{ left, prep, healthy time.Duration }{{134, 103, 73}, {165, 101, 80}} {
		probe := probeBudget(tc.left*time.Millisecond, tc.prep*time.Millisecond, 0, true)
		if probe <= 40*time.Millisecond || probe+tc.healthy*time.Millisecond >= tc.left*time.Millisecond {
			t.Fatal("recovery probe consumed spare budget", tc, probe)
		}
	}
	const left = 172 * time.Millisecond
	if budget := probeBudget(left, rpcTime, 0, true); budget+2*rpcTime > left || budget <= rpcTime {
		t.Fatal("no room for healthy failover", budget)
	}
	if budget := probeBudget(left, rpcTime, 0, false); budget < 90*time.Millisecond {
		t.Fatal("shared estimate slow path cut short", budget)
	}
}

// The recovery probe can time out before a healthy slot has sampled.
func TestLatePeerEvidenceLeavesFailoverBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, peer := new(slotWorker), new(slotWorker)
		d := Publisher{slots: map[uint8]*slotWorker{0: s, 1: peer}}
		const rpcTime = 35 * time.Millisecond
		deadline := time.Now().Add(165 * time.Millisecond)
		cutoff := uint64(deadline.UnixMilli())
		time.AfterFunc(40*time.Millisecond, func() { peer.probe.Store(&signProbe{cutoff: cutoff, start: time.Now().Add(-rpcTime), end: time.Now()}) })
		if !d.healthyPeer(t.Context(), s, cutoff, time.Now(), time.Now().Add(70*time.Millisecond), rpcTime) || time.Until(deadline) < 2*rpcTime {
			t.Fatal("late peer confirmation did not preserve spare budget")
		}
		peer.probe.Store(nil)
		if d.healthyPeer(t.Context(), s, cutoff, time.Now(), time.Now().Add(70*time.Millisecond), rpcTime) || time.Until(deadline) != 2*rpcTime+schedulingSlack {
			t.Fatal("a common outage must not isolate the payer")
		}
		ctx, stop := context.WithCancel(t.Context())
		stop()
		before := time.Now()
		if d.healthyPeer(ctx, s, cutoff+450, time.Now(), time.Now().Add(70*time.Millisecond), rpcTime) || time.Now() != before {
			t.Fatal("cancellation must preempt the wait")
		}
	})
}

func TestReturningPayerSharedTimeoutCountsOnce(t *testing.T) {
	keys, err := DerivePayers(strings.Repeat("abandon ", 11)+"about", 1, 31337)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := NewGasPool(keys, common.Address{}, big.NewInt(1))
	if err != nil {
		t.Fatal(err)
	}
	h := new(monitorRPC)
	h.head.Store(10)
	chain := testChain(t, h)
	if status := pool.Reconcile(t.Context(), chain, 10)[0]; status.State != "ready" {
		t.Fatal(status)
	}
	cfg := Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	start := cfg.Next(time.Now(), 10).CutoffMS
	var hits []int
	for i := 0; i <= 12; i++ {
		win := start + 450*uint64(i)
		l, e := pool.Acquire(0, 10, win)
		if e == ErrNoPayer {
			continue
		}
		if e != nil {
			t.Fatal(e)
		}
		if i == 0 {
			for _, peer := range []bool{false, true} {
				if _, retry := probeTimeout(l, cfg, win, false, peer); retry {
					t.Fatal("provider outage charged to a payer")
				}
			}
			l.Finish(common.Hash{}, 0)
			same, err := pool.Acquire(0, 10, win)
			if err != nil || same.Recovering {
				t.Fatal("shared timeout blocked a healthy lease", err)
			}
			same.Finish(common.Hash{}, 0)
			continue
		}
		hits = append(hits, i)
		through, retry := probeTimeout(l, cfg, win, i != 5, true)
		l.Finish(common.Hash{}, 0)
		if !retry || (i == 5 && through != win+900) {
			t.Fatal(i, through, win)
		}
		if _, e = pool.Acquire(0, 10, win); e != ErrNoPayer {
			t.Fatal("same window reprobe", i)
		}
	}
	if fmt.Sprint(hits) != "[1 2 5 8]" {
		t.Fatal(hits)
	}
}

type latePayerRPC struct {
	*monitorRPC
	recoveryOverlapRPC
	suspect      common.Address
	headDelay    time.Duration
	headCalls    atomic.Int32
	headErr      error
	suspectDelay time.Duration
	nonceDelay   time.Duration
	suspectNonce hexutil.Uint64
	estimateErr  error
	stallUntil   time.Time
	fast         int32
	estimates    atomic.Int32
	delay        time.Duration
	active       sync.WaitGroup
}

func (r *latePayerRPC) GetTransactionCount(ctx context.Context, a common.Address, block string) (hexutil.Uint64, error) {
	if a == r.suspect && block == "latest" {
		time.Sleep(r.nonceDelay)
		return r.suspectNonce, nil
	}
	return r.monitorRPC.GetTransactionCount(ctx, a, block)
}

func (r *latePayerRPC) GetBalance(common.Address, string) hexutil.Uint64 { return 1000000000 }

func (r *latePayerRPC) EstimateGas(arg struct{ From common.Address }) (hexutil.Uint64, error) {
	r.active.Add(1)
	defer r.active.Done()
	if arg.From == r.suspect && r.suspectDelay > 0 {
		time.Sleep(r.suspectDelay)
	} else if time.Now().Before(r.stallUntil) && r.estimates.Add(1) > r.fast {
		time.Sleep(r.delay)
	} else if arg.From == r.suspect {
		time.Sleep(8 * time.Millisecond)
	}
	time.Sleep(36 * time.Millisecond)
	return 100000, r.estimateErr
}

func latePayerDemo(t *testing.T, n int, h *latePayerRPC) *Publisher {
	t.Helper()
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	d := &Publisher{cfg: Config{Signer: signer{key}}, layout: Layout{0: {1}}}
	d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	keys, err := DerivePayers(strings.Repeat("abandon ", 11)+"about", n, 31337)
	if err != nil {
		t.Fatal(err)
	}
	d.pool, err = NewGasPool(keys, common.Address{}, big.NewInt(1))
	if err != nil {
		t.Fatal(err)
	}
	h.monitorRPC = &monitorRPC{}
	h.recoveryOverlapRPC = recoveryOverlapRPC{&recoveryRPC{address: d.cfg.Signer.Address()}}
	h.suspect = keys[0].From
	h.head.Store(10)
	d.head.Store(10)
	d.chain = testChain(t, h)
	// A canceled in-process call may still be entering EstimateGas.
	t.Cleanup(func() {
		synctest.Wait()
		h.active.Wait()
	})
	d.client, err = NewClient(t.Context(), d.chain, 31337, h.address, h.address, d.cfg.Signer)
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range d.pool.Reconcile(t.Context(), d.chain, 10) {
		if a.State != "ready" {
			t.Fatal(a)
		}
	}
	return d
}

func payerAttempt(t *testing.T, d *Publisher, id uint8, window uint64, elapsed time.Duration) priceAttempt {
	t.Helper()
	lease, err := d.pool.Acquire(id, 10, window)
	if err != nil {
		t.Fatal(err)
	}
	pair := uint32(id) + 1
	d.layout[id] = [8]uint32{pair}
	word, err := d.layout.Pack(id, 10, map[uint32]uint32{pair: 3000})
	if err != nil {
		t.Fatal(err)
	}
	update, err := d.client.PrepareUpdate(t.Context(), common.Hash{}, word)
	if err != nil {
		t.Fatal(err)
	}
	return priceAttempt{
		lease: lease, job: quoteJob{head: 10, window: Window{CutoffMS: window, Deadline: 11}},
		update: update, elapsed: elapsed, reprobe: lease.Recovering || lease.RepeatedTimeout(d.cfg.Schedule),
		feeQuote: feeQuote{anchor: payerHeader(10).Hash(), tip: big.NewInt(1), twiceBase: big.NewInt(2)},
	}
}

// A delayed block can leave enough time for a healthy spare to sign and
// reach admission only if the recovering payer skips its probe.
func TestLateCutoffUsesAvailableSpareBeforeRecoveryProbe(t *testing.T) {
	for _, tc := range []struct{ left, prep, ready int }{
		{79, 36, 0},
		{106, 124, 1},
		{144, 99, 34}, // 35 ms RPC and staggered reconciliation after a delayed block
	} {
		delay := time.Duration(tc.ready) * time.Millisecond
		t.Run(delay.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := &latePayerRPC{}
				d := latePayerDemo(t, 2, h)
				left := time.Duration(tc.left) * time.Millisecond
				elapsed := time.Duration(tc.prep) * time.Millisecond
				if delay != 0 {
					h.suspectDelay = 600 * time.Millisecond
				}
				window := uint64(time.Now().Add(left).UnixMilli())
				prior, err := d.pool.Acquire(0, 10, window-450)
				if err != nil {
					t.Fatal(err)
				}
				prior.IsolateUnconfirmed()
				prior.Finish(common.Hash{}, 0)
				p := payerAttempt(t, d, 0, window, elapsed)
				if !p.reprobe || p.lease.Payer.From != h.suspect {
					t.Fatal("expected unconfirmed payer")
				}
				if delay != 0 {
					busy, err := d.pool.Acquire(1, 10, window)
					if err != nil {
						t.Fatal(err)
					}
					time.AfterFunc(delay, func() { busy.Finish(common.Hash{}, 0) })
				}
				ctx, stop := context.WithTimeout(t.Context(), left)
				defer stop()
				a, err := d.signPayer(ctx, &slotWorker{submissionTime: 72 * time.Millisecond}, &p)
				if err != nil || a.tx == nil || a.lease.Payer.From == h.suspect {
					t.Fatal("spare not signed", err)
				}
				time.Sleep(36 * time.Millisecond) // Relayer admission
				if ctx.Err() != nil {
					t.Fatal("spare missed cutoff", ctx.Err())
				}
				p.lease.Finish(a.tx.Hash(), 12)
				next, err := d.pool.Acquire(1, 10, window+450)
				if err != nil || next.Payer.From != h.suspect || next.Recovering {
					t.Fatal("probe incorrectly charged", next, err)
				}
				next.Finish(common.Hash{}, 0)
			})
		})
	}
}

// Keep a healthy primary when only one signing round fits after a late block.
func TestLateMineKeepsHealthyPrimary(t *testing.T) {
	for _, left := range []time.Duration{60 * time.Millisecond, 77 * time.Millisecond} {
		t.Run(fmt.Sprint(left), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := latePayerDemo(t, 1, &latePayerRPC{})
				ctx, stop := context.WithTimeout(t.Context(), left)
				defer stop()
				window := uint64(time.Now().Add(left).UnixMilli())
				p := payerAttempt(t, d, 0, window, 51*time.Millisecond)
				a, err := d.signPayer(ctx, new(slotWorker), &p)
				time.Sleep(10 * time.Millisecond) // finish the shared admission read
				if err != nil || a.tx == nil || ctx.Err() != nil {
					t.Fatal("healthy primary cut short", err, ctx.Err())
				}
				p.lease.Finish(a.tx.Hash(), 12)
			})
		})
	}
}

// With no active peers to trigger preflight, a spare needs time for
// sequential signing and admission after the primary times out.
func TestLateCutoffWithQuietPeersAllowsSpareAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const left = 179 * time.Millisecond
		const rpcTime = 36 * time.Millisecond
		h := &latePayerRPC{stallUntil: time.Now().Add(75 * time.Millisecond), delay: 600 * time.Millisecond}
		d := latePayerDemo(t, 2, h)
		d.slots = map[uint8]*slotWorker{0: {}, 1: {}, 2: {}}
		window := uint64(time.Now().Add(left).UnixMilli())
		p := payerAttempt(t, d, 0, window, rpcTime)
		primary := p.lease.Payer.From
		ctx, cancel := context.WithTimeout(t.Context(), left)
		defer cancel()
		a, err := d.signPayer(ctx, d.slots[0], &p)
		if err != nil || a.tx == nil || a.lease.Payer.From == primary {
			t.Fatal("no spare signed", err)
		}
		time.Sleep(rpcTime)
		if ctx.Err() != nil {
			t.Fatal("spare missed admission", ctx.Err())
		}
		p.lease.Finish(a.tx.Hash(), 12)
	})
}

// A healthy primary can finish after the peer observations but before the
// spare delay. Only the primary should consume a nonce read and gas estimate.
func TestHealthyPrimaryAvoidsSpareEstimate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const left = 450 * time.Millisecond
		h := &latePayerRPC{stallUntil: time.Now().Add(left), delay: 130 * time.Millisecond, headDelay: 36 * time.Millisecond}
		d := latePayerDemo(t, 2, h)
		window := uint64(time.Now().Add(left).UnixMilli())
		p := payerAttempt(t, d, 0, window, 35*time.Millisecond)
		d.slots = map[uint8]*slotWorker{0: {submissionTime: 36 * time.Millisecond}, 1: {}, 2: {}}
		fastPeerSignatures(d, window)
		ctx, stop := context.WithTimeout(t.Context(), left)
		defer stop()
		a, err := d.signPayer(ctx, d.slots[0], &p)
		if err != nil || a.tx == nil || a.lease.Payer.From != h.suspect || h.estimates.Load() != 1 || h.headCalls.Load() != 1 {
			t.Fatalf("primary result=%v estimates=%d headers=%d err=%v", a.tx, h.estimates.Load(), h.headCalls.Load(), err)
		}
		a.lease.Finish(a.tx.Hash(), 12)
	})
}

// Recompute the remaining signing budget after waiting for a busy spare.
func TestSpareWaitPreservesAdmissionBudget(t *testing.T) {
	for _, tc := range []struct{ left, prep, admission, header time.Duration }{
		{250, 38, 36, 0},
		// A previous slow admission must not consume the time needed to wait for a busy spare.
		{250, 38, 36, 36},
		// A 190 ms remainder and a 26 ms delay during admission.
		// A full probe after a prior timeout consumed the spare's margin.
		{190, 36, 62, 0},
	} {
		t.Run(fmt.Sprintf("window%d/header%d", tc.left, tc.header), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				left := tc.left * time.Millisecond
				h := &latePayerRPC{suspectDelay: 600 * time.Millisecond, headDelay: tc.header * time.Millisecond}
				d := latePayerDemo(t, 2, h)
				window := uint64(time.Now().Add(left).UnixMilli())
				prior := payerAttempt(t, d, 0, window-450, tc.prep*time.Millisecond)
				prior.lease.IsolateUnconfirmed()
				prior.lease.Finish(common.Hash{}, 0)
				p := payerAttempt(t, d, 0, window, tc.prep*time.Millisecond)
				busy, err := d.pool.Acquire(1, 10, window)
				if err != nil {
					t.Fatal(err)
				}
				time.AfterFunc(60*time.Millisecond, func() { busy.Finish(common.Hash{}, 0) })
				ctx, stop := context.WithTimeout(t.Context(), left)
				defer stop()
				slot := &slotWorker{submissionTime: 193 * time.Millisecond}
				if tc.header > 0 {
					d.slots = map[uint8]*slotWorker{0: slot, 1: {}, 2: {}}
					fastPeerSignatures(d, window)
				}
				a, err := d.signPayer(ctx, slot, &p)
				if err != nil || a.tx == nil || a.lease.Payer.From == h.suspect {
					t.Fatal("spare not signed", err)
				}
				time.Sleep(tc.admission * time.Millisecond)
				if ctx.Err() != nil {
					t.Fatal("spare missed admission after waiting", ctx.Err())
				}
				p.lease.Finish(a.tx.Hash(), 12)
			})
		})
	}
}

// Even with a free account, switching a bound replacement would
// leave two nonces competing for the same slot.
func TestBoundReplacementUsesItsFullSigningWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const left = 235 * time.Millisecond
		const elapsed = 36 * time.Millisecond
		d := latePayerDemo(t, 2, &latePayerRPC{stallUntil: time.Now().Add(100 * time.Millisecond), delay: 145 * time.Millisecond})
		window := uint64(time.Now().Add(left).UnixMilli())
		first := payerAttempt(t, d, 0, window, elapsed)
		slot := &slotWorker{
			submitted: submission{head: 10, cutoff: window},
		}
		original := first.lease.Payer
		first.lease.Finish(common.Hash{1}, 12)
		p := payerAttempt(t, d, 0, window, elapsed)
		ctx, cancel := context.WithTimeout(t.Context(), left)
		defer cancel()
		// A concurrent payer started just before the first signature
		// returned. The replacement is now in the same RPC stall.
		other := new(slotWorker)
		d.slots = map[uint8]*slotWorker{0: slot, 1: other}
		start := time.Now().Add(-8 * time.Millisecond)
		slot.probe.Store(&signProbe{cutoff: window, start: time.Now().Add(-elapsed), end: time.Now()})
		peers := make(chan int, 2)
		sample := func() { peers <- d.healthyPeers(other, window, start, time.Now(), elapsed) }
		time.AfterFunc(5*time.Millisecond, sample)
		time.AfterFunc(120*time.Millisecond, sample)
		a, err := d.signPayer(ctx, slot, &p)
		if <-peers != 1 {
			t.Fatal("a new replacement is not yet a shared slowdown")
		}
		if <-peers != 0 {
			t.Fatal("prior signature masked the stalled replacement")
		}
		if err != nil || a.tx == nil || a.lease.Payer.From != original.From || a.tx.Nonce() != original.Nonce.Uint64() {
			t.Fatal("bound replacement failed", err)
		}
		time.Sleep(elapsed)
		if ctx.Err() != nil {
			t.Fatal("replacement missed cutoff")
		}
		p.lease.Finish(a.tx.Hash(), 12)
	})
}

// A single signing window can outlast an earlier candidate. The old nonce
// stays protected while the new lease is free to use a faster spare.
func TestFreshLeaseAfterSameWindowDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const round = 36 * time.Millisecond
		h := &latePayerRPC{suspectDelay: 600 * time.Millisecond, headDelay: round}
		d := latePayerDemo(t, 3, h)
		d.cfg.Schedule = Schedule{EpochMS: time.Now().UnixMilli(), IntervalMS: 1000, CutoffMS: 300, ValidBlocks: 1}
		win := d.cfg.Schedule.Next(time.Now(), 10)
		held := payerAttempt(t, d, 1, win.CutoffMS, round)
		prev := payerAttempt(t, d, 0, win.CutoffMS, round)
		s := &slotWorker{
			submitted: submission{head: 10, cutoff: win.CutoffMS},
		}
		oldPayer := prev.lease.Payer.From
		prev.lease.Finish(common.Hash{1}, win.Deadline)
		held.lease.Finish(common.Hash{}, 0)
		h.head.Store(11)
		d.head.Store(11)
		if st := d.pool.Reconcile(t.Context(), d.chain, 11); st[1].State != "in flight" {
			t.Fatal(st)
		}
		j, err := d.prepare(s, marketEvent{received: time.Now(), Ticks: map[uint32]uint32{1: 3000}})
		if err != nil {
			t.Fatal(err)
		}
		s.markReady(j.revision)

		s.stream = NewStream(31337, h.address, 0)
		req := drainFinalPrice(t, d, s, j)
		var tx types.Transaction
		if err := tx.UnmarshalBinary(req.Tx); err != nil {
			t.Fatal(err)
		}
		from, err := types.Sender(types.LatestSignerForChainID(tx.ChainId()), &tx)
		if err != nil || s.submitted.cutoff != win.CutoffMS || req.Deadline != 12 || from == oldPayer || from == h.suspect {
			t.Fatal("new lease missed the eligible spare", s.submitted, from, req.Deadline, err)
		}
	})
}

func TestFastRPCFailurePreservesPool(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &latePayerRPC{stallUntil: time.Now().Add(time.Second), estimateErr: errors.New("service unavailable")}
		d := latePayerDemo(t, 4, h)
		ctx, stop := context.WithTimeout(t.Context(), 450*time.Millisecond)
		defer stop()
		window := uint64(time.Now().Add(450 * time.Millisecond).UnixMilli())
		p := payerAttempt(t, d, 0, window, 36*time.Millisecond)
		a, err := d.signPayer(ctx, new(slotWorker), &p)
		if a.tx != nil || !errors.Is(err, ErrPayerRPC) || h.estimates.Load() != 2 {
			t.Fatal("provider failure should stop after one spare", err, h.estimates.Load())
		}
		p.lease.Finish(common.Hash{}, 0)
		h.estimateErr = nil
		// Recovery needs no head change, reconciliation or new window.
		for id := range uint8(4) {
			p = payerAttempt(t, d, id, window, 36*time.Millisecond)
			a, err = d.signPayer(ctx, &slotWorker{id: id}, &p)
			if err != nil || a.tx == nil {
				t.Fatal("payer unavailable after recovery", id, err)
			}
			p.lease.Finish(a.tx.Hash(), 12)
		}
	})
}

func TestNonceChangeIsolatesOnlyAffectedPayer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &latePayerRPC{suspectNonce: 1}
		d := latePayerDemo(t, 2, h)
		window := uint64(time.Now().Add(450 * time.Millisecond).UnixMilli())
		p := payerAttempt(t, d, 0, window, 36*time.Millisecond)
		a, err := d.signPayer(t.Context(), new(slotWorker), &p)
		if err != nil || a.tx == nil || a.lease.Payer.From == h.suspect {
			t.Fatal("nonce change did not rotate the payer", err)
		}
		p.lease.Finish(a.tx.Hash(), 12)
		if _, err := d.pool.Acquire(1, 10, window); err != ErrNoPayer {
			t.Fatal("leased an account with a changed nonce", err)
		}
		d.pool.CancelWait(1, window)
	})
}

// Once the prior candidate expires, a shared slowdown must not consume
// the new window on a redundant second attempt.
func TestRotationPreservesBudgetForSlowEstimates(t *testing.T) {
	for _, tc := range []struct{ left, prep, ready, estimate, prior, admission int }{
		{261, 36, 66, 160, 73, 36},
		{250, 52, 52, 166, 73, 36},
		{256, 40, 78, 91, 73, 36},
		{175, 37, 46, 91, 73, 36},
		{178, 53, 53, 98, 73, 36},
		{310, 82, 82, 181, 37, 2},
	} {
		t.Run(fmt.Sprint(tc.left), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				left := time.Duration(tc.left) * time.Millisecond
				h := &latePayerRPC{stallUntil: time.Now().Add(left), delay: time.Duration(tc.estimate-36) * time.Millisecond}
				d := latePayerDemo(t, 2, h)
				window := uint64(time.Now().Add(left).UnixMilli())
				p := payerAttempt(t, d, 0, window, time.Duration(tc.prep)*time.Millisecond)
				p.leaseWait = time.Duration(tc.ready) * time.Millisecond
				p.job.revision = 1
				s := &slotWorker{validHead: 10, submitted: submission{head: 9, cutoff: window - 450}, submissionTime: time.Duration(tc.prior) * time.Millisecond, latestInput: p.job}
				s.latestInput.revision++
				ctx, stop := context.WithTimeout(t.Context(), left)
				defer stop()
				if !d.waitForSample(ctx, s, &p) {
					t.Fatal("no sample")
				}
				a, err := d.signPayer(ctx, s, &p)
				time.Sleep(time.Duration(tc.admission) * time.Millisecond)
				if err != nil || a.tx == nil || ctx.Err() != nil || h.estimates.Load() != 1 {
					t.Fatal("lost first candidate during shared slowdown", err, ctx.Err(), h.estimates.Load())
				}
				p.lease.Finish(a.tx.Hash(), 12)
			})
		})
	}
}

// Two successful primary signatures precede a shared slowdown. The
// replacements may already be slow when the standby needs to start.
func TestSpareSurvivesMidwindowSlowdown(t *testing.T) {
	for _, tc := range []struct {
		left, prep, first, replacement, extra, head time.Duration
	}{
		{357, 46, 45, 110, 135, 0},
		// The first replacement had been in flight for 75 ms at
		// preflight. Waiting until timeout left 111 ms to sign and send.
		{345, 36, 36, 40, 0, 108},
	} {
		t.Run(fmt.Sprintf("replacement%d", tc.replacement), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const ms = time.Millisecond
				left := tc.left * ms
				h := &latePayerRPC{stallUntil: time.Now().Add(left), delay: tc.extra * ms, suspectDelay: 600 * ms, headDelay: tc.head * ms}
				d := latePayerDemo(t, 2, h)
				window := uint64(time.Now().Add(left).UnixMilli())
				p := payerAttempt(t, d, 0, window, tc.prep*ms)
				d.slots = map[uint8]*slotWorker{0: {}, 1: {}, 2: {}}
				start := time.Now()
				time.AfterFunc(tc.replacement*ms, func() {
					for _, peer := range []*slotWorker{d.slots[1], d.slots[2]} {
						peer.probe.Store(&signProbe{cutoff: window, start: start, end: start.Add(tc.first * ms), replacement: time.Now()})
					}
				})
				ctx, stop := context.WithTimeout(t.Context(), left)
				defer stop()
				a, err := d.signPayer(ctx, d.slots[0], &p)
				time.Sleep(36 * ms)
				if err != nil || a.tx == nil || a.lease.Payer.From == h.suspect || ctx.Err() != nil {
					t.Fatal("no timely spare", err, ctx.Err())
				}
				p.lease.Finish(a.tx.Hash(), 12)
				next, err := d.pool.Acquire(0, 10, window+450)
				if err != nil || next.Payer.From != h.suspect || !next.RepeatedTimeout(d.cfg.Schedule) || next.Recovering {
					t.Fatal("expected one unconfirmed timeout on the original payer", err)
				}
				next.Finish(common.Hash{}, 0)
			})
		})
	}
}

type estimateStall struct {
	fast                                 int32
	prepMS, extraMS, leftMS, admissionMS int
	prior                                bool
}

// Three concurrent leases share a node. A transient method-wide delay
// can outlast the normal probe for all three with just one spare available.
func TestConcurrentEstimateStallCannotExhaustPool(t *testing.T) {
	for _, tc := range []estimateStall{
		// A 64ms scheduling pause hit all three 36ms estimates. With
		// 179ms left after preparation a healthy first call still fits.
		{0, 51, 64, 179, 51, false},
		{0, 43, 145, 360, 43, false},
		{1, 36, 145, 360, 36, false},
		{2, 36, 145, 360, 36, false},
		{1, 36, 200, 360, 36, true},
		// Two quick estimates preceded a shared 200ms stall. A prior
		// unconfirmed timeout is not evidence of a slow account.
		{2, 36, 200, 345, 36, true},
		{1, 36, 300, 360, 36, true},
		{2, 36, 300, 360, 36, false},
		// The standby must not hit the same burst after a late head.
		{2, 36, 165, 252, 36, false},
		{2, 36, 200, 257, 36, false},
		// Two estimates stall after slow preparation, with one spare for both.
		{1, 94, 145, 282, 36, false},
	} {
		name := fmt.Sprintf("fast%d/prep%d/delay%d/prior%t", tc.fast, tc.prepMS, tc.extraMS, tc.prior)
		t.Run(name, func(t *testing.T) { synctest.Test(t, tc.check) })
	}
}

func (s estimateStall) check(t *testing.T) {
	elapsed, left := time.Duration(s.prepMS)*time.Millisecond, time.Duration(s.leftMS)*time.Millisecond
	const previous = 170 * time.Millisecond
	const interval = 450 * time.Millisecond
	p := priceAttempt{elapsed: elapsed, leaseWait: elapsed, reprobe: s.prior}
	wait := p.sampleDelay(left, previous, interval, true)
	h := &latePayerRPC{stallUntil: time.Now().Add(wait + 100*time.Millisecond), fast: s.fast, delay: time.Duration(s.extraMS) * time.Millisecond}
	d := latePayerDemo(t, 4, h)
	window := uint64(time.Now().Add(left).UnixMilli())
	ctx, cancel := context.WithTimeout(t.Context(), left)
	defer cancel()
	d.slots = map[uint8]*slotWorker{}
	attempts := make([]priceAttempt, 3)
	if s.prior {
		for i := range attempts {
			lease, err := d.pool.Acquire(uint8(i), 10, window-450)
			if err != nil {
				t.Fatal(err)
			}
			lease.IsolateUnconfirmed()
			lease.Finish(common.Hash{}, 0)
		}
	}
	for i := range attempts {
		id := uint8(i)
		d.slots[id] = &slotWorker{id: id, submissionTime: previous}
		attempts[i] = payerAttempt(t, d, id, window, elapsed)
	}
	time.Sleep(wait)
	var wg sync.WaitGroup
	for i := range attempts {
		wg.Go(func() {
			p := &attempts[i]
			a, err := d.signPayer(ctx, d.slots[uint8(i)], p)
			if err != nil || a.tx == nil {
				t.Errorf("slot %d signing failed at %s: %v", i, left-time.Until(time.UnixMilli(int64(window))), err)
				return
			}
			time.Sleep(time.Duration(s.admissionMS) * time.Millisecond)
			if ctx.Err() != nil {
				t.Errorf("slot %d missed admission: %v", i, ctx.Err())
			}
		})
	}
	wg.Wait()
	// Release all unsubmitted leases before checking next-window eligibility.
	for _, p := range attempts {
		if p.lease != nil {
			p.lease.Finish(common.Hash{}, 0)
		}
	}
	for i := range 4 {
		if _, err := d.pool.Acquire(uint8(i), 10, window+450); err != nil {
			t.Errorf("lost healthy payer after shared delay: %v", err)
			break
		}
	}
	if h.estimates.Load() <= s.fast {
		t.Fatal("estimate stall did not run")
	}
}

// When a cancel preempts a slot still waiting for gas, that slot never
// retries its old lease. Another slot must be able to use a released payer.
func TestCanceledWaitReleasesPayerPriority(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &latePayerRPC{}
		d := latePayerDemo(t, 2, h)
		h.both = make(chan struct{})
		h.head.Store(11)
		d.head.Store(11)
		d.pool.Reconcile(t.Context(), d.chain, 11)
		d.layout[2] = [8]uint32{3}
		slot := &slotWorker{id: 2}
		job, err := d.prepare(slot, marketEvent{received: time.Now(), Ticks: map[uint32]uint32{3: 3000}})
		if err != nil {
			t.Fatal(err)
		}
		slot.readyRevision.Store(job.revision)
		busy, err := d.pool.Acquire(0, 11, job.window.CutoffMS)
		if err != nil {
			t.Fatal(err)
		}
		defer busy.Finish(common.Hash{}, 0)
		other, err := d.pool.Acquire(1, 11, job.window.CutoffMS)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			d.cfg.OnError = func(_ uint8, err error) { t.Error(err) }
			slot.sendPrice(t.Context(), d, &refusedWrite{}, job)
		}()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("request ended before cancellation")
		default:
		}
		if _, err := d.prepare(slot, marketEvent{received: time.Now(), Cancel: true}); err != nil {
			t.Fatal(err)
		}
		<-done
		other.Finish(common.Hash{}, 0)
		spare, err := busy.TrySpare()
		if err != nil {
			t.Fatalf("canceled slot blocked the free payer: %v", err)
		}
		spare.Finish(common.Hash{}, 0)
	})
}

func payerHeader(height uint64) *types.Header {
	return &types.Header{Number: new(big.Int).SetUint64(height), Difficulty: new(big.Int), BaseFee: big.NewInt(1)}
}

func (r *latePayerRPC) GetBlockByNumber(tag string, full bool) (*types.Header, error) {
	if tag != "latest" {
		h := r.recoveryOverlapRPC.GetBlockByNumber(tag, full)
		h.ParentHash = payerHeader(10).Hash()
		return h, nil
	}
	n, err := r.BlockNumber()
	h := payerHeader(uint64(n))
	if n == 11 {
		h.ParentHash = payerHeader(10).Hash()
	}
	return h, err
}

func (r *latePayerRPC) BlockNumber() (hexutil.Uint64, error) {
	r.headCalls.Add(1)
	time.Sleep(r.headDelay)
	return r.monitorRPC.BlockNumber(), r.headErr
}

func (*latePayerRPC) MaxPriorityFeePerGas() hexutil.Uint64 { return 1 }

func fastPeerSignatures(d *Publisher, cutoff uint64) {
	start := time.Now()
	time.AfterFunc(36*time.Millisecond, func() {
		for _, id := range []uint8{1, 2} {
			d.slots[id].probe.Store(&signProbe{cutoff: cutoff, start: start, end: time.Now()})
		}
	})
}

// A scheduling pause can delay a timeout even after a spare is ready.
// Both initial and repeated attempts need time for admission.
func TestSlowPayerLeavesRoomForAdmission(t *testing.T) {
	for _, tc := range []struct {
		left, prep, previous, admission int
		repeated                        bool
	}{
		{364, 38, 2, 103, false},
		// Slow preparation in the opening window. The other accounts
		// signed in 36 ms, even though the binding check took 145 ms.
		{256, 146, 4, 36, false},
		{257, 144, 0, 36, false},
		{230, 170, 4, 36, false},
		{190, 210, 0, 36, false},
		{251, 37, 73, 60, true},
		{211, 37, 73, 53, true},
	} {
		t.Run(fmt.Sprintf("remaining%d", tc.left), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := &latePayerRPC{headDelay: 36 * time.Millisecond, suspectDelay: 600 * time.Millisecond}
				d := latePayerDemo(t, 2, h)
				left := time.Duration(tc.left) * time.Millisecond
				window := uint64(time.Now().Add(left).UnixMilli())
				if tc.repeated {
					old := payerAttempt(t, d, 0, window-450, 36*time.Millisecond)
					old.lease.IsolateUnconfirmed()
					old.lease.Finish(common.Hash{}, 0)
				}
				p := payerAttempt(t, d, 0, window, time.Duration(tc.prep)*time.Millisecond)
				d.slots = map[uint8]*slotWorker{0: {submissionTime: time.Duration(tc.previous) * time.Millisecond}, 1: {}, 2: {}}
				start := time.Now()
				fastPeerSignatures(d, window)
				ctx, stop := context.WithTimeout(t.Context(), left)
				defer stop()
				a, err := d.signPayer(ctx, d.slots[0], &p)
				if err != nil || a.tx == nil || a.lease.Payer.From == h.suspect {
					t.Fatal("no spare", err)
				}
				if h.headCalls.Load() != 1 {
					t.Fatalf("expected one final height check across both payers, got %d", h.headCalls.Load())
				}
				time.Sleep(time.Duration(tc.admission) * time.Millisecond)
				if ctx.Err() != nil {
					t.Errorf("spare missed cutoff by %s", time.Since(start)-left)
				}
				p.lease.Finish(a.tx.Hash(), 12)
			})
		})
	}
}

// The input can expire before the next slot cutoff. A single slot must
// leave time for sequential failover without relying on peer observations.
func TestPayerFailoverRespectsInputDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &latePayerRPC{suspectDelay: 2 * time.Second, headDelay: 36 * time.Millisecond}
		d := latePayerDemo(t, 2, h)
		d.cfg.Schedule.IntervalMS = 2000
		d.slots = map[uint8]*slotWorker{0: {}}
		win := uint64(time.Now().Add(1800 * time.Millisecond).UnixMilli())
		p := payerAttempt(t, d, 0, win, 100*time.Millisecond)
		ctx, stop := context.WithTimeout(t.Context(), 900*time.Millisecond)
		defer stop()
		a, err := d.signPayer(ctx, d.slots[0], &p)
		time.Sleep(36 * time.Millisecond) // Relayer admission
		if err != nil || a.tx == nil || a.lease.Payer.From == h.suspect || ctx.Err() != nil {
			t.Fatal("missed the input deadline", err, ctx.Err())
		}
		p.lease.Finish(a.tx.Hash(), 12)
	})
}

// Earlier peer signatures allow preflight but do not establish that the
// primary caused both RPC timeouts. Its nonce must remain available.
func TestReadySpareAfterBothPayerReadsTimeOut(t *testing.T) {
	for _, tc := range []struct {
		name string
		base *big.Int
		err  error
	}{
		{name: "funded"},
		{name: "insufficient", base: big.NewInt(10000)},
		{name: "failed", err: errors.New("execution reverted")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const left = 300 * time.Millisecond
				const round = 36 * time.Millisecond
				h := &latePayerRPC{suspectDelay: left, nonceDelay: left, headDelay: round, stallUntil: time.Now().Add(left)}
				h.estimateErr = tc.err
				d := latePayerDemo(t, 3, h)
				d.slots = map[uint8]*slotWorker{0: {}, 1: {}, 2: {}}
				win := uint64(time.Now().Add(left).UnixMilli())
				p := payerAttempt(t, d, 0, win, round)
				if tc.base != nil {
					p.twiceBase = tc.base
				}
				for _, id := range []uint8{1, 2} {
					end := time.Now().Add(-time.Millisecond)
					d.slots[id].probe.Store(&signProbe{cutoff: win, start: end.Add(-round), end: end})
				}
				ctx, stop := context.WithTimeout(t.Context(), left)
				defer stop()
				a, err := d.signPayer(ctx, d.slots[0], &p)
				if h.estimates.Load() != 1 || ctx.Err() != nil {
					t.Fatal("expected only one spare signature within the input budget", h.estimates.Load(), ctx.Err())
				}
				if tc.err == nil && tc.base == nil {
					if err != nil || a.tx == nil || a.lease.Payer.From == h.suspect || h.headCalls.Load() != 1 {
						t.Fatal("ready spare did not pass the final head check", err)
					}
					p.lease.Finish(a.tx.Hash(), 12)
				} else {
					if !errors.Is(err, context.DeadlineExceeded) || a.tx != nil || h.headCalls.Load() != 0 {
						t.Fatal("unusable spare displaced the primary timeout", err)
					}
					p.lease.Finish(common.Hash{}, 0)
				}
				l, err := d.pool.Acquire(1, 10, win)
				if err != nil || l.Payer.From != h.suspect || l.Recovering || l.RepeatedTimeout(d.cfg.Schedule) {
					t.Fatal("primary retained or penalized without evidence", err)
				}
				l.Finish(common.Hash{}, 0)
			})
		})
	}
}

// A caller cancellation can race the late spare. Neither signature is
// publishable and both leases must be reusable in the next window.
func TestCancelWhileLateSpareSigns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := latePayerDemo(t, 2, &latePayerRPC{suspectDelay: 600 * time.Millisecond})
		d.slots = map[uint8]*slotWorker{0: {}, 1: {}, 2: {}}
		win := uint64(time.Now().Add(190 * time.Millisecond).UnixMilli())
		p := payerAttempt(t, d, 0, win, 210*time.Millisecond)
		fastPeerSignatures(d, win)
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		time.AfterFunc(110*time.Millisecond, stop)
		if a, err := d.signPayer(ctx, d.slots[0], &p); !errors.Is(err, context.Canceled) || a.tx != nil {
			t.Fatalf("canceled signature: tx=%v err=%v", a.tx, err)
		}
		p.lease.Finish(common.Hash{}, 0)
		for i := range 2 {
			l, err := d.pool.Acquire(uint8(i), 10, win+450)
			if err != nil || l.Recovering || l.RepeatedTimeout(d.cfg.Schedule) {
				t.Fatal("caller cancellation retained or penalized a payer", err)
			}
			defer l.Finish(common.Hash{}, 0)
		}
	})
}

// The first two estimates succeeded. Their replacements and the third
// primary all hit the same 130 ms delay, but a later spare did not.
// The spare must not turn an in-budget primary into a prior timeout.
func TestSharedDelayDoesNotChargeReadySpare(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const rpcTime = 36 * time.Millisecond
		const left = 350 * time.Millisecond
		start := time.Now()
		h := &latePayerRPC{headDelay: rpcTime, stallUntil: start.Add(100 * time.Millisecond), delay: 130 * time.Millisecond}
		d := latePayerDemo(t, 2, h)
		d.slots = map[uint8]*slotWorker{0: {}, 1: {}, 2: {}}
		win := uint64(start.Add(left).UnixMilli())
		p := payerAttempt(t, d, 0, win, rpcTime)
		primary := p.lease.Payer.From
		time.AfterFunc(2*rpcTime, func() {
			for _, id := range []uint8{1, 2} {
				d.slots[id].probe.Store(&signProbe{cutoff: win, start: start, end: start.Add(rpcTime), replacement: time.Now()})
			}
		})
		ctx, stop := context.WithTimeout(t.Context(), left)
		defer stop()
		a, err := d.signPayer(ctx, d.slots[0], &p)
		if err != nil || a.tx == nil || a.lease.Payer.From != primary || ctx.Err() != nil {
			t.Fatalf("healthy primary displaced at %s, err=%v", time.Since(start), err)
		}
		p.lease.Finish(common.Hash{}, 0)
		for id := range 2 {
			l, err := d.pool.Acquire(uint8(id), 10, win+450)
			if err != nil || l.Recovering || l.RepeatedTimeout(d.cfg.Schedule) {
				t.Fatal("false timeout after shared delay", err)
			}
			defer l.Finish(common.Hash{}, 0)
		}
	})
}

// Another slot holds the last spare. A quick peer is not sufficient
// reason to release the only lease that can still meet this cutoff.
func TestNoSpareDuringSharedStall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const left = 330 * time.Millisecond
		const rpcTime = 36 * time.Millisecond
		start := time.Now()
		h := &latePayerRPC{headDelay: rpcTime, stallUntil: start.Add(100 * time.Millisecond), delay: 200 * time.Millisecond}
		d := latePayerDemo(t, 2, h)
		d.slots = map[uint8]*slotWorker{0: {}, 1: {}, 2: {}}
		win := uint64(start.Add(left).UnixMilli())
		p := payerAttempt(t, d, 0, win, rpcTime)
		primary := p.lease.Payer.From
		occupied := payerAttempt(t, d, 1, win, rpcTime)
		defer occupied.lease.Finish(common.Hash{}, 0)
		fastPeerSignatures(d, win)
		ctx, stop := context.WithTimeout(t.Context(), left)
		defer stop()
		a, err := d.signPayer(ctx, d.slots[0], &p)
		time.Sleep(rpcTime)
		if err != nil || a.tx == nil || a.lease.Payer.From != primary || ctx.Err() != nil {
			t.Fatalf("lost primary with no spare at %s, err=%v", time.Since(start), err)
		}
		p.lease.Finish(a.tx.Hash(), 12)
	})
}

// The spare signs before the primary probe finishes. Either its own RPC
// or the monitor can see the next block. Both must prevent publication.
func TestSpareRejectsChangedHead(t *testing.T) {
	for _, monitor := range []bool{false, true} {
		name := "rpc"
		if monitor {
			name = "monitor"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const left = 360 * time.Millisecond
				const rpcTime = 36 * time.Millisecond
				start := time.Now()
				h := &latePayerRPC{headDelay: rpcTime, suspectDelay: 600 * time.Millisecond}
				d := latePayerDemo(t, 2, h)
				d.head.Store(10)
				d.slots = map[uint8]*slotWorker{0: {}, 1: {}, 2: {}}
				win := uint64(start.Add(left).UnixMilli())
				p := payerAttempt(t, d, 0, win, rpcTime)
				fastPeerSignatures(d, win)
				if !monitor {
					time.AfterFunc(100*time.Millisecond, func() { h.head.Store(11) })
				} else {
					time.AfterFunc(190*time.Millisecond, func() { d.head.Store(11) })
				}
				ctx, stop := context.WithTimeout(t.Context(), left)
				defer stop()
				if _, err := d.signPayer(ctx, d.slots[0], &p); err != errNewHead {
					t.Fatalf("stale signature was eligible: %v", err)
				}
				p.lease.Finish(common.Hash{}, 0)
				for i := range 2 {
					l, err := d.pool.Acquire(uint8(i), 10, win+450)
					if err != nil {
						t.Fatal("stale signature retained a lease", err)
					}
					defer l.Finish(common.Hash{}, 0)
				}
			})
		})
	}
}

// A finished failure must not veto unrelated, later samples in the same window.
func TestFinishedProbeDoesNotMaskHealthyPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &latePayerRPC{stallUntil: time.Now().Add(time.Second), estimateErr: errors.New("service unavailable")}
		d := latePayerDemo(t, 4, h)
		d.slots = map[uint8]*slotWorker{0: {id: 0}, 1: {id: 1}, 2: {id: 2}}
		win := uint64(time.Now().Add(450 * time.Millisecond).UnixMilli())
		const rt = 36 * time.Millisecond
		p := payerAttempt(t, d, 0, win, rt)
		_, err := d.signPayer(t.Context(), d.slots[0], &p)
		p.lease.Finish(common.Hash{}, 0)
		if !errors.Is(err, ErrPayerRPC) {
			t.Fatal(err)
		}
		h.estimateErr = nil
		time.Sleep(time.Millisecond)
		start := time.Now()
		q := payerAttempt(t, d, 1, win, rt)
		a, err := d.signPayer(t.Context(), d.slots[1], &q)
		defer q.lease.Finish(common.Hash{}, 0)
		if err != nil || a.tx == nil {
			t.Fatal(err)
		}
		if got := d.healthyPeers(d.slots[2], win, start, time.Now().Add(time.Millisecond), rt); got != 1 {
			t.Fatalf("healthy peers after failed slot exited = %d, want 1", got)
		}
	})
}

// A nonce mismatch skips a payer without spending the per-payer timeout.
// The next account can still stall. Leave the third one time to sign.
func TestNonceChangeThenStalledEstimate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &latePayerRPC{suspectNonce: 1, suspectDelay: time.Millisecond}
		d := latePayerDemo(t, 3, h)
		start := time.Now()
		h.stallUntil = start.Add(150 * time.Millisecond)
		h.delay = 500 * time.Millisecond
		end := start.Add(450 * time.Millisecond)
		ctx, cancel := context.WithDeadline(t.Context(), end)
		defer cancel()
		p := payerAttempt(t, d, 0, uint64(end.UnixMilli()), 36*time.Millisecond)
		result, err := d.signPayer(ctx, new(slotWorker), &p)
		if err != nil || result.tx == nil || result.lease.Payer.From == h.suspect || time.Until(end) < 36*time.Millisecond {
			t.Fatalf("no funded replacement before admission: elapsed=%v err=%v", time.Since(start), err)
		}
		result.lease.Finish(result.tx.Hash(), 11)
	})
}
