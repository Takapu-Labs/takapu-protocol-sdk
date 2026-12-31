package oracle

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
)

// Hold the signing height fixed while the canonical block, nonce and monitor
// advance independently. A receipt becomes visible only after consumption.
type signingRPC struct {
	*latePayerRPC
	headerDelay    time.Duration
	branch         atomic.Uint32
	spent          atomic.Bool
	result         uint64
	stall          bool
	latest, pinned atomic.Int32
}

func (r *signingRPC) GetBlockByNumber(tag string, _ bool) (*types.Header, error) {
	var n uint64
	if tag == "latest" {
		r.latest.Add(1)
		if r.headerDelay > 0 {
			r.active.Add(1)
			defer r.active.Done()
			defer time.Sleep(r.headerDelay)
		}
		if r.stall {
			time.Sleep(300 * time.Millisecond)
		}
		n = r.head.Load()
	} else {
		r.pinned.Add(1)
		var err error
		n, err = hexutil.DecodeUint64(tag)
		if err != nil {
			return nil, err
		}
	}
	h := payerHeader(n)
	if n >= 10 {
		h = r.block10()
		for i := uint64(11); i <= n; i++ {
			parent := h.Hash()
			h = payerHeader(i)
			h.ParentHash = parent
		}
	}
	return h, nil
}

func (r *signingRPC) block10() *types.Header {
	h := payerHeader(10)
	h.Extra = []byte{byte(r.branch.Load())}
	return h
}

func (r *signingRPC) GetTransactionCount(ctx context.Context, a common.Address, block string) (hexutil.Uint64, error) {
	if r.spent.Load() && block != "0xa" {
		return 1, nil
	}
	return r.latePayerRPC.GetTransactionCount(ctx, a, block)
}

func (r *signingRPC) GetTransactionReceipt(hash common.Hash) *types.Receipt {
	if !r.spent.Load() || hash != (common.Hash{1}) {
		return nil
	}
	h, _ := r.GetBlockByNumber("0xb", false)
	return &types.Receipt{TxHash: hash, BlockHash: h.Hash(), BlockNumber: h.Number, Status: r.result, Logs: []*types.Log{}}
}

func signingDemo(t *testing.T, n int) (*Publisher, *signingRPC) {
	t.Helper()
	h := &latePayerRPC{suspectDelay: 30 * time.Millisecond}
	d := latePayerDemo(t, n, h)
	d.cfg.Schedule = Schedule{EpochMS: time.Now().UnixMilli(), IntervalMS: 1000, CutoffMS: 450, ValidBlocks: 2}
	r := &signingRPC{latePayerRPC: h}
	d.chain = testChain(t, r)
	var err error
	d.client, err = NewClient(t.Context(), d.chain, 31337, h.address, h.address, d.cfg.Signer)
	if err != nil {
		t.Fatal(err)
	}
	return d, r
}

func TestPayerRetainsOnlyCanonicalUnexpiredSignature(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		blocks, head, monitor uint64
		fork                  bool
		spend                 string
		send                  bool
	}{
		{"unchanged", 2, 10, 10, false, "", true},
		{"next block", 2, 11, 11, false, "", true},
		{"monitor behind", 2, 11, 10, false, "", true},
		{"multiple blocks", 5, 13, 10, false, "", true},
		{"deadline observed while signing", 2, 12, 12, false, "", false},
		{"deadline before monitor", 2, 12, 10, false, "", false},
		{"rollback", 2, 9, 9, false, "", false},
		{"monitor retreat", 2, 10, 9, false, "", false},
		{"single block fork", 1, 10, 10, true, "", false},
		{"same height fork", 2, 10, 10, true, "", false},
		{"wrong parent", 2, 11, 11, true, "", false},
		{"earlier fork", 5, 13, 10, true, "", false},
		{"previous included", 2, 11, 11, false, "included", false},
		{"previous reverted", 2, 11, 10, false, "reverted", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, h := signingDemo(t, 1)
				d.cfg.Schedule.ValidBlocks = tc.blocks
				d.wakes = []chan struct{}{make(chan struct{}, 1)}
				s := &slotWorker{stream: NewStream(31337, h.address, 0)}
				win := d.cfg.Schedule.Next(time.Now(), 10)
				if tc.spend != "" {
					l, err := d.pool.Acquire(0, 10, win.CutoffMS)
					if err != nil {
						t.Fatal(err)
					}
					l.Finish(common.Hash{1}, 12)
					s.submitted = submission{head: 10, cutoff: win.CutoffMS, revision: 1}
					s.latestInput.revision = 1
					s.candidates = map[common.Hash]bool{}
					if tc.spend == "included" {
						h.result = 1
					}
				}
				before := s.submitted
				j, err := d.prepare(s, marketEvent{received: time.Now(), Ticks: map[uint32]uint32{1: 3000}})
				if err != nil {
					t.Fatal(err)
				}
				s.markReady(j.revision)
				rec := cancelRecorder{make(chan Request, 1)}
				time.AfterFunc(20*time.Millisecond, func() {
					h.head.Store(tc.head)
					d.head.Store(tc.monitor)
					if tc.fork {
						h.branch.Store(1)
					}
					h.spent.Store(tc.spend != "")
				})
				err = d.submit(t.Context(), rec, s, &j)
				if tc.monitor == 10 && tc.head > 10 && (d.head.Load() != tc.head || len(d.wakes[0]) != 1) {
					t.Fatalf("monitor=%d wakes=%d", d.head.Load(), len(d.wakes[0]))
				}
				if tc.send {
					if err != nil || len(rec.requests) != 1 || s.submitted.head != 10 || s.submitted.revision != j.revision || h.latest.Load() != 1 || h.headCalls.Load() != 0 {
						t.Fatal(err, s.submitted, h.latest.Load(), h.headCalls.Load())
					}
					req := <-rec.requests
					var tx types.Transaction
					if req.Deadline != win.Deadline || tx.UnmarshalBinary(req.Tx) != nil || tx.Nonce() != 0 || !bytes.Contains(tx.Data(), common.BigToHash(j.word).Bytes()) {
						t.Fatal("changed transaction or deadline")
					}
					return
				}
				if !errors.Is(err, errNewHead) || len(rec.requests) != 0 || s.submitted != before || s.uncertain {
					t.Fatalf("unexpected dispatch err=%v sent=%d", err, len(rec.requests))
				}
				st := d.pool.ReconcileAccount(t.Context(), d.chain, max(10, tc.head), 0)
				if st.State != "ready" {
					t.Fatal(st)
				}
				if tc.spend != "" && (st.Nonce != 1 || len(st.Consumed) != 1 || st.Consumed[0].TxHash != (common.Hash{1}) || st.Outcome != tc.spend) {
					t.Fatal(st)
				}
				l, err := d.pool.Acquire(1, max(10, tc.head), win.CutoffMS)
				if err != nil || l.Recovering || l.Payer.Nonce.Uint64() != st.Nonce {
					t.Fatal("payer did not recover", err)
				}
				l.Finish(common.Hash{}, 0)
			})
		})
	}
}

// Even when every latest-header read stalls, each slot can verify the
// anchored block and release its lease within its own signing deadline.
func TestFinalHeaderFallback(t *testing.T) {
	for _, slots := range []int{1, 8} {
		synctest.Test(t, func(t *testing.T) {
			d, h := signingDemo(t, slots)
			h.stall = true
			window := uint64(time.Now().Add(240 * time.Millisecond).UnixMilli())
			attempts := make([]priceAttempt, slots)
			for i := range attempts {
				p := payerAttempt(t, d, uint8(i), window, 0)
				p.job.window.Deadline = 12
				p.anchor = h.block10().Hash()
				attempts[i] = p
			}
			ctx, stop := context.WithTimeout(t.Context(), 210*time.Millisecond)
			defer stop()
			done := make(chan bool, slots)
			for i := range attempts {
				go func() {
					p := &attempts[i]
					a, err := d.signPayer(ctx, &slotWorker{id: uint8(i)}, p)
					p.lease.Finish(common.Hash{}, 0)
					done <- err == nil && a.tx != nil && a.verifiedHead == 10
				}()
			}
			for range attempts {
				if !<-done {
					t.Error("slot missed verification")
				}
			}
			if ctx.Err() != nil || h.latest.Load() != int32(slots) || h.pinned.Load() != int32(slots) || h.headCalls.Load() != int32(slots) {
				t.Error("unexpected verification budget", ctx.Err(), h.latest.Load(), h.pinned.Load(), h.headCalls.Load())
			}
			for i := range attempts {
				l, err := d.pool.Acquire(uint8(i), 10, window)
				if err != nil || l.Recovering {
					t.Fatal("payer lost after stall", err)
				}
				defer l.Finish(common.Hash{}, 0)
			}
			time.Sleep(350 * time.Millisecond)
		})
	}
}

// A short window can still fit a complete signature and one header read.
// Starting a second read too early would abandon a healthy first response.
func TestFinalHeaderUsesRemainingRound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const round = 36 * time.Millisecond
		d := latePayerDemo(t, 1, &latePayerRPC{headDelay: round})
		ctx, stop := context.WithTimeout(t.Context(), 87*time.Millisecond)
		defer stop()
		p := payerAttempt(t, d, 0, uint64(time.Now().Add(87*time.Millisecond).UnixMilli()), round)
		defer p.lease.Finish(common.Hash{}, 0)
		a, err := d.signPayer(ctx, new(slotWorker), &p)
		if err != nil || a.tx == nil || a.verifiedHead != 10 {
			t.Error("discarded a timely signature", err)
		}
		time.Sleep(50 * time.Millisecond)
	})
}

// Live reads precede signing even when the window is short.
func TestLivePayerChecks(t *testing.T) {
	fast := func(r *signingRPC, _ *Lease) { r.suspectDelay = time.Millisecond }
	for _, tc := range []struct {
		name            string
		gas             uint64
		elapsed, forkAt time.Duration
		setup           func(*signingRPC, *Lease)
	}{
		{name: "derived", gas: 100000, elapsed: 101 * time.Millisecond},
		{name: "overlap", gas: 100000, elapsed: 72 * time.Millisecond, setup: fast},
		{name: "delayed old reply", forkAt: 20 * time.Millisecond, setup: fast},
		{name: "fork after header", forkAt: 55 * time.Millisecond},
		{name: "slow nonce fork", forkAt: 55 * time.Millisecond, setup: func(r *signingRPC, l *Lease) { fast(r, l); r.nonceDelay = 66 * time.Millisecond }},
		{name: "tight balance", gas: 100000, setup: func(_ *signingRPC, l *Lease) { l.Balance.SetUint64(310000) }},
		{name: "wrapped", gas: 100000, elapsed: 101 * time.Millisecond, setup: func(_ *signingRPC, l *Lease) {
			sign := l.Payer.Signer
			l.Payer.Signer = func(a common.Address, tx *types.Transaction) (*types.Transaction, error) {
				if tx.Gas() != 100000 {
					return nil, errors.New("custom signer received the wrong limit")
				}
				return sign(a, tx)
			}
		}},
		{name: "explicit limit", gas: 130000, setup: func(_ *signingRPC, l *Lease) { l.Payer.GasLimit = 130000 }},
		{name: "nonce", setup: func(r *signingRPC, _ *Lease) { r.spent.Store(true) }},
		{name: "fork", forkAt: -1},
		{name: "estimate failed", setup: func(r *signingRPC, _ *Lease) { r.estimateErr = errors.New("execution reverted") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, r := signingDemo(t, 1)
				p := payerAttempt(t, d, 0, uint64(time.Now().UnixMilli()+110), 36*time.Millisecond)
				defer p.lease.Finish(common.Hash{}, 0)
				p.anchor = r.block10().Hash()
				s := new(slotWorker)
				r.headerDelay = 35 * time.Millisecond
				defer drainSigningRPC(r)
				if tc.setup != nil {
					tc.setup(r, p.lease)
				}
				if tc.forkAt < 0 {
					r.branch.Add(1)
				} else if tc.forkAt > 0 {
					time.AfterFunc(tc.forkAt, func() { r.branch.Add(1) })
				}
				start := time.Now()
				ctx, stop := context.WithDeadline(t.Context(), time.Now().Add(110*time.Millisecond))
				defer stop()
				got, err := d.signPayer(ctx, s, &p)
				elapsed := time.Since(start)
				if tc.elapsed > 0 && elapsed != tc.elapsed {
					t.Fatalf("elapsed %s, want %s", elapsed, tc.elapsed)
				}
				if (tc.gas != 0 || tc.forkAt != 0) && r.latest.Load() != 1 {
					t.Fatalf("expected one final read, got %d", r.latest.Load())
				}
				if tc.forkAt != 0 && (!errors.Is(err, errNewHead) || s.submitted.revision != 0) {
					t.Fatalf("stale proof escaped: %v", err)
				}
				if tc.gas == 0 {
					if err == nil || got.tx != nil {
						t.Fatalf("failed verification returned tx=%v err=%v", got.tx, err)
					}
				} else if err != nil || got.tx == nil || got.tx.Gas() != tc.gas || got.verifiedHead != 10 {
					t.Fatalf("result=%+v err=%v", got, err)
				}
			})
		})
	}
}

// The lease was valid at H and the first nonce read returned zero. A spend
// appearing while the latest header is in flight must veto the candidate.
func TestLivePayerChecksAdvancedNonce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, r := signingDemo(t, 1)
		r.headerDelay = 35 * time.Millisecond
		defer drainSigningRPC(r)
		p := payerAttempt(t, d, 0, uint64(time.Now().UnixMilli()+110), 36*time.Millisecond)
		defer p.lease.Finish(common.Hash{}, 0)
		p.anchor = r.block10().Hash()
		p.job.window.Deadline = 12
		time.AfterFunc(20*time.Millisecond, func() { r.spent.Store(true); r.head.Store(11) })
		s := new(slotWorker)
		got, err := d.signPayer(t.Context(), s, &p)
		if !errors.Is(err, errNewHead) || got.tx != nil || d.head.Load() != 11 || s.submitted.revision != 0 {
			t.Fatalf("changed nonce escaped verification tx=%v head=%d err=%v", got.tx, d.head.Load(), err)
		}
	})
}

// Cancellation returns to the caller before an in-process RPC handler finishes.
// Drain both outstanding RPCs before closing the client and its virtual clock.
func drainSigningRPC(r *signingRPC) {
	synctest.Wait()
	r.active.Wait()
	synctest.Wait()
}

// A lower poll must agree with the canonical tip before any lease can be
// issued there. No spend has occurred, so a genuine rollback can resume now.
func TestCanonicalHeadRetreat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, r := signingDemo(t, 1)
		d.wakes = make([]chan struct{}, 1)
		ctx, end := context.WithCancel(t.Context())
		done := d.startMonitor(ctx)
		defer func() { end(); <-done }()
		for i, h := range []uint64{13, 10, 11, 12, 13} {
			r.head.Store(h)
			time.Sleep(100 * time.Millisecond)
			synctest.Wait()
			if i == 0 {
				if st := d.pool.ReconcileAccount(ctx, d.chain, 10, 0); st.State != "busy" {
					t.Fatalf("stale lower poll reopened a lease: %s", st.State)
				}
			}
			l, err := d.pool.Acquire(0, h, uint64(100+i))
			if err != nil || d.head.Load() != h || l.Payer.Nonce.Sign() != 0 {
				t.Fatalf("height %d monitor %d lease %v", h, d.head.Load(), err)
			}
			l.Finish(common.Hash{}, 0)
		}
	})
}

// A provider may route the pinned block and latest reads to different nodes.
type splitTipRPC struct {
	*signingRPC
	fallback, missing, fork bool
}

func (r splitTipRPC) GetBlockByNumber(tag string, full bool) (*types.Header, error) {
	if tag == "latest" && r.fallback {
		return nil, errors.New("tip unavailable")
	}
	if tag == "0xb" && r.missing {
		return nil, nil
	}
	if tag == "0xa" {
		return r.signingRPC.GetBlockByNumber(tag, full)
	}
	parent := r.block10()
	if r.fork {
		parent.Extra = []byte{42}
	}
	middle := payerHeader(11)
	middle.ParentHash = parent.Hash()
	if tag == "0xb" {
		return middle, nil
	}
	tip := payerHeader(12)
	tip.ParentHash = middle.Hash()
	return tip, nil
}

func TestSigningBranchContinuity(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		fallback, missing, fork bool
	}{
		{"mixed nodes", false, false, true}, {"fallback fork", true, false, true}, {"missing parent", false, true, false}, {"connected fallback", true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, h := signingDemo(t, 1)
				p := payerAttempt(t, d, 0, uint64(time.Now().UnixMilli()+450), 36*time.Millisecond)
				defer p.lease.Finish(common.Hash{}, 0)
				p.anchor = h.block10().Hash()
				p.job.window.Deadline = 13
				h.head.Store(12)
				d.chain = testChain(t, splitTipRPC{h, tc.fallback, tc.missing, tc.fork})
				got, err := d.signPayer(t.Context(), new(slotWorker), &p)
				if tc.fork || tc.missing {
					if got.tx != nil || err == nil || tc.fork && !errors.Is(err, errNewHead) {
						t.Fatal(got, err)
					}
				} else if err != nil || got.tx == nil || got.verifiedHead != 12 {
					t.Fatal(got, err)
				}
			})
		})
	}
}

func TestQueuedPriceHeadRevision(t *testing.T) {
	for _, change := range []string{"return to height", "same height fork", "delayed observation"} {
		t.Run(change, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, h := signingDemo(t, 1)
				p := payerAttempt(t, d, 0, uint64(time.Now().UnixMilli()+450), 36*time.Millisecond)
				defer p.lease.Finish(common.Hash{}, 0)
				p.anchor = h.block10().Hash()
				p.job.received = time.Now()
				a, err := d.signPayer(t.Context(), new(slotWorker), &p)
				if err != nil || a.tx == nil {
					t.Fatal(err)
				}
				ctx, stop := context.WithCancel(t.Context())
				done := make(chan struct{})
				go func() { d.pollHeads(ctx); close(done) }()
				synctest.Wait()
				if change == "return to height" {
					h.head.Store(11)
					time.Sleep(55 * time.Millisecond)
					h.head.Store(10)
				} else {
					h.branch.Add(1)
				}
				time.Sleep(55 * time.Millisecond)
				stop()
				<-done
				if change == "delayed observation" {
					if _, ok := d.recordHead(a.revision, 10, 10, p.anchor); ok {
						t.Fatal("stale observation restored old branch")
					}
				}
				if d.head.Load() != 10 {
					t.Fatal(d.head.Load())
				}
				s := &slotWorker{stream: NewStream(31337, h.address, 0)}
				if _, err = d.publish(t.Context(), new(refusedWrite), s, &p.job, a); !errors.Is(err, errNewHead) || s.uncertain || s.submitted.revision != 0 {
					t.Fatal(err, s.submitted)
				}
			})
		})
	}
}
