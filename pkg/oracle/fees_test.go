package oracle

import (
	"context"
	"errors"
	"math/big"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/internal/execution"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
)

type feeCounter struct {
	headers, tips atomic.Int32
	legacyTip     <-chan struct{}
	firstTip      <-chan struct{}
}

func (f *feeCounter) GetBlockByNumber(string, bool) *types.Header {
	f.headers.Add(1)
	time.Sleep(35 * time.Millisecond)
	h := &types.Header{Number: big.NewInt(12), Difficulty: big.NewInt(1)}
	if f.legacyTip == nil {
		h.BaseFee = big.NewInt(3)
	}
	return h
}

func (f *feeCounter) MaxPriorityFeePerGas() *hexutil.Big {
	if f.tips.Add(1) == 1 && f.firstTip != nil {
		<-f.firstTip
		return (*hexutil.Big)(big.NewInt(2))
	}
	if f.legacyTip != nil {
		<-f.legacyTip
	} else {
		time.Sleep(108 * time.Millisecond)
	}
	return (*hexutil.Big)(big.NewInt(1))
}

func TestLegacyHeaderDoesNotWaitForTip(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		d := Publisher{chain: testChain(t, &feeCounter{legacyTip: release})}
		ctx, stop := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer stop()
		j := quoteJob{head: 12, window: Window{CutoffMS: uint64(time.Now().Add(time.Second).UnixMilli())}}
		q, err := d.fees(ctx, j)
		close(release)
		synctest.Wait()
		if err != nil || q.tip != nil || q.twiceBase != nil || q.tipErr != nil || ctx.Err() != nil {
			t.Fatal("unexpected legacy fee result", q, err)
		}
	})
}

// The first waiter can be cancelled independently. The other two get a
// single fee observation, and the next call must check the node again.
func TestFeeFlightIsPerWindowAndNotCached(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := new(feeCounter)
		d := Publisher{chain: testChain(t, f)}
		j := quoteJob{head: 12, window: Window{CutoffMS: uint64(time.Now().UnixMilli() + 450)}}
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		first := make(chan error, 1)
		go func() { _, err := d.fees(ctx, j); first <- err }()
		synctest.Wait()
		got := make(chan feeQuote, 3)
		for i := 0; i < 3; i++ {
			job := j
			if i == 2 {
				job.window.CutoffMS += 450
			}
			go func() {
				p, err := d.fees(t.Context(), job)
				if err != nil {
					t.Error(err)
				}
				got <- p
			}()
		}
		synctest.Wait()
		stop()
		if !errors.Is(<-first, context.Canceled) {
			t.Fatal("cancelled owner kept waiting")
		}
		for range 3 {
			q := <-got
			if q.tip == nil || q.twiceBase == nil || q.tip.Int64() != 1 || q.twiceBase.Int64() != 6 {
				t.Fatal(q)
			}
		}
		if f.headers.Load() != 2 || f.tips.Load() != 2 {
			t.Fatal("overlapping reads", f.headers.Load(), f.tips.Load())
		}
		if _, err := d.fees(t.Context(), j); err != nil || f.headers.Load() != 3 || f.tips.Load() != 3 {
			t.Fatal("stale read", err)
		}
	})
}

func TestStalledFeeReadExpiresWithinOnePriceLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		f := &feeCounter{firstTip: release}
		d := Publisher{chain: testChain(t, f)}
		defer close(release)
		j := quoteJob{head: 12, window: Window{CutoffMS: uint64(time.Now().Add(10 * time.Second).UnixMilli())}}
		ctx, stop := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer stop()
		if _, err := d.fees(ctx, j); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("first waiter should expire", err)
		}
		// The original RPC is still stalled. A new input at the same head
		// and cutoff must get a fresh, usable quote within its own lifetime.
		time.Sleep(maxPriceAge)
		ctx, stop = context.WithTimeout(t.Context(), maxPriceAge)
		defer stop()
		q, err := d.fees(ctx, j)
		if err != nil || q.tipErr != nil || q.twiceBase == nil || q.twiceBase.Int64() != 6 || f.tips.Load() != 2 {
			t.Fatal("stale fee read blocked recovery", q, err, f.tips.Load())
		}
	})
}

func TestFreshInputWakesPayersOnlyOnce(t *testing.T) {
	h := new(monitorRPC)
	h.head.Store(11)
	d := Publisher{chain: testChain(t, h), wakes: []chan struct{}{make(chan struct{}, 2)}}
	d.cfg.Schedule.IntervalMS = 450
	d.head.Store(10)
	for range 3 {
		if got, err := d.priceHead(t.Context(), new(slotWorker), quoteJob{head: 10}); err != nil || got != 11 {
			t.Fatal(got, err)
		}
	}
	d.observePriceHead(10, 12)
	if d.head.Load() != 11 || len(d.wakes[0]) != 1 {
		t.Fatal(d.head.Load(), len(d.wakes[0]))
	}
}

// A price that was never written reaches the next cutoff while H is
// still mining. Its first carry reads H, but the fee provider sees H+1.
// Repack within this window once, without extending the input lifetime.
func TestCarryRechecksHeadWithinSecondWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &latePayerRPC{headDelay: 30 * time.Millisecond}
		d := latePayerDemo(t, 2, h)
		d.head.Store(10)
		d.cfg.Schedule.EpochMS = time.Now().UnixMilli()
		s := &slotWorker{stream: NewStream(31337, h.address, 0)}
		j, err := d.prepare(s, marketEvent{received: time.Now(), Ticks: map[uint32]uint32{1: 3077}})
		if err != nil {
			t.Fatal(err)
		}
		s.readyRevision.Store(j.revision)
		time.Sleep(205 * time.Millisecond)
		time.AfterFunc(45*time.Millisecond, func() {
			h.head.Store(11)
			if st := d.pool.ReconcileAccount(t.Context(), d.chain, 11, 1); st.State != "ready" {
				t.Error(st.State)
			}
		})
		rec := drainFinalPrice(t, d, s, j)
		sent := s.submitted
		if sent.revision != j.revision || sent.head != 11 || sent.cutoff != j.window.CutoffMS+450 || rec.Deadline != 13 {
			t.Fatalf("deadline=%d sent=%+v", rec.Deadline, sent)
		}
	})
}

// Session cancellation can reach the shared RPC before the slot waiter.
func TestFeesSessionStopsBeforeWaiter(t *testing.T) {
	session, stop := context.WithCancel(t.Context())
	stop()
	d := Publisher{session: session}
	if _, err := d.fees(t.Context(), quoteJob{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("shared fee read: %v", err)
	}
}

type failedFeePreview struct {
	feeCounter
	failTip bool
	pending sync.WaitGroup
}

func (f *failedFeePreview) GetBlockByNumber(tag string, full bool) (*types.Header, error) {
	if !f.failTip && f.headers.Load() == 0 {
		f.headers.Add(1)
		time.Sleep(35 * time.Millisecond)
		return nil, errors.New("height not indexed")
	}
	return f.feeCounter.GetBlockByNumber(tag, full), nil
}

func (f *failedFeePreview) MaxPriorityFeePerGas() (*hexutil.Big, error) {
	f.pending.Add(1)
	defer f.pending.Done()
	if f.failTip && f.tips.Load() == 0 {
		f.tips.Add(1)
		time.Sleep(35 * time.Millisecond)
		return nil, errors.New("tip unavailable")
	}
	return f.feeCounter.MaxPriorityFeePerGas(), nil
}

func TestFailedFeePreview(t *testing.T) {
	for _, kind := range []string{"header", "tip"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := &failedFeePreview{failTip: kind == "tip"}
				defer f.pending.Wait() // In-process RPC handlers can outlive their cancelled client.
				d := Publisher{chain: testChain(t, f)}
				j := quoteJob{head: 12, window: Window{CutoffMS: uint64(time.Now().UnixMilli() + 450)}}
				failed := make(chan error, 1)
				go func() {
					_, err := d.fees(context.WithValue(t.Context(), execution.PreviewHeight{}, uint64(12)), j)
					failed <- err
				}()
				synctest.Wait()
				got := make(chan feeQuote, 3)
				for range 3 {
					go func() {
						q, err := d.fees(t.Context(), j)
						if err != nil {
							t.Error(err)
						}
						got <- q
					}()
				}
				if <-failed == nil {
					t.Fatal("preview must fail")
				}
				for range 3 {
					if q := <-got; q.twiceBase == nil || q.twiceBase.Int64() != 6 {
						t.Error(q)
					}
				}
				if f.headers.Load() != 2 || f.tips.Load() != 2 {
					t.Fatal("live refresh must be shared")
				}
			})
		})
	}
}

func TestPayerFeePrecedence(t *testing.T) {
	for _, tc := range []struct {
		name             string
		price, tip, cap  *big.Int
		wantTip, wantCap int64
	}{
		{"legacy", big.NewInt(4), nil, nil, 4, 4},
		{"both caps", nil, big.NewInt(1), big.NewInt(2), 1, 2},
		{"only fee cap", nil, nil, big.NewInt(2), 1, 2},
		{"only tip cap", nil, big.NewInt(4), nil, 4, 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, _ := signingDemo(t, 1)
				p := payerAttempt(t, d, 0, uint64(time.Now().UnixMilli()+450), 36*time.Millisecond)
				defer p.lease.Finish(common.Hash{}, 0)
				opts := &p.lease.Payer
				opts.GasPrice, opts.GasTipCap, opts.GasFeeCap = tc.price, tc.tip, tc.cap
				if tc.price != nil || tc.tip != nil {
					p.tip = nil
					p.tipErr = errors.New("tip unavailable")
				}
				a := p.sign(t.Context(), p.lease, 0)
				if a.err != nil || a.tx == nil {
					t.Fatal(a.err)
				}
				if a.tx.GasFeeCap().Int64() != tc.wantCap || a.tx.GasTipCap().Int64() != tc.wantTip || a.tx.Cost().Int64() != 100000*tc.wantCap {
					t.Fatal(a.tx, a.err)
				}
			})
		})
	}
}

func TestFixedTipsSkipSuggestion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		counter := new(feeCounter)
		d := Publisher{chain: testChain(t, counter), fixedTips: true}
		q, err := d.readFees(t.Context(), 12)
		if err != nil || q.twiceBase.Int64() != 6 || counter.headers.Load() != 1 || counter.tips.Load() != 0 {
			t.Fatal(q, err)
		}
	})
}

func TestSpareUsesIndependentFees(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, _ := signingDemo(t, 2)
		p := payerAttempt(t, d, 0, uint64(time.Now().UnixMilli()+450), 36*time.Millisecond)
		defer p.lease.Finish(common.Hash{}, 0)
		spare, err := p.lease.TrySpare()
		if err != nil {
			t.Fatal(err)
		}
		defer spare.Finish(common.Hash{}, 0)
		p.lease.Payer.GasPrice = big.NewInt(7)
		spare.Payer.GasTipCap = big.NewInt(2)
		primary, backup := p.sign(t.Context(), p.lease, 0), p.sign(t.Context(), spare, 0)
		if primary.err != nil || backup.err != nil {
			t.Fatal(primary.err, backup.err)
		}
		if primary.tx.Type() != types.LegacyTxType || backup.tx.Type() != types.DynamicFeeTxType || primary.tx.Cost().Int64() != 700000 || backup.tx.Cost().Int64() != 400000 || spare.Payer.GasFeeCap != nil {
			t.Fatal(primary.err, backup.err, primary.tx, backup.tx)
		}
	})
}
