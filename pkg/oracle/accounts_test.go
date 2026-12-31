package oracle

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
)

func TestWaitingSnapshotIsSuperseded(t *testing.T) {
	d := Publisher{}
	// A stale snapshot must be dropped before it can touch the payer or issue a sequence.
	s := slotWorker{}
	s.readyRevision.Store(2)
	lease, err := d.lease(t.Context(), &s, quoteJob{revision: 1, marketEvent: marketEvent{received: time.Now()}})
	if lease != nil || err != nil {
		t.Fatal("obsolete snapshot was not dropped")
	}
}

func TestStaleHeadReleasesQueueOnWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := new(latePayerRPC)
		d := latePayerDemo(t, 1, h)
		d.head.Store(10)
		cutoff := time.Now().Add(40 * time.Millisecond)
		w := Window{CutoffMS: uint64(cutoff.UnixMilli())}
		j := quoteJob{head: 10, revision: 1, word: big.NewInt(1), marketEvent: marketEvent{received: time.Now()}, window: w}
		held, err := d.pool.Acquire(0, 10, w.CutoffMS)
		if err != nil {
			t.Fatal(err)
		}
		poll, stop := context.WithDeadline(t.Context(), cutoff)
		defer stop()
		done := make(chan error, 1)
		go func() {
			_, err := d.lease(poll, &slotWorker{id: 1, validHead: 10}, j)
			d.pool.CancelWait(1, w.CutoffMS)
			done <- err
		}()
		synctest.Wait()
		h.head.Store(11)
		d.head.Store(11)
		held.Finish(common.Hash{}, 0)
		d.pool.Reconcile(t.Context(), d.chain, 11)
		fresh := j
		fresh.head = 11
		l, err := d.lease(poll, &slotWorker{id: 2, validHead: 11}, fresh)
		if old := <-done; err != nil || l == nil || !errors.Is(old, errNewHead) {
			t.Fatal("stale waiter held the queue until cutoff", old, err)
		}
		l.Finish(common.Hash{}, 0)
	})
}

type refreshRPC struct {
	monitorRPC
	heads, balances atomic.Int32
	failed          atomic.Bool
	unavailable     common.Address
	pause           chan struct{}
}

func (r *refreshRPC) BlockNumber() (hexutil.Uint64, error) {
	switch r.heads.Add(1) {
	case 2:
		<-r.pause
		fallthrough
	case 3:
		return 0, errors.New("head unavailable")
	}
	return r.monitorRPC.BlockNumber(), nil
}

func (r *refreshRPC) GetBalance(a common.Address, block string) (hexutil.Uint64, error) {
	r.balances.Add(1)
	if a == r.unavailable && block == "0xb" && !r.failed.Swap(true) {
		return 0, errors.New("balance unavailable")
	}
	return 100, nil
}

func TestReleasedPayersRefreshDuringHeadFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const n = 8
		keys, err := DerivePayers(strings.Repeat("abandon ", 11)+"about", n, 31337)
		if err != nil {
			t.Fatal(err)
		}
		pool, err := NewGasPool(keys, common.Address{}, big.NewInt(1))
		if err != nil {
			t.Fatal(err)
		}
		h := &refreshRPC{unavailable: keys[n-1].From, pause: make(chan struct{})}
		h.head.Store(11)
		d := Publisher{chain: testChain(t, h), pool: pool, wakes: make([]chan struct{}, n)}
		d.head.Store(10)
		pool.Reconcile(t.Context(), d.chain, 10)
		acquire := func(count int, head uint64) []*Lease {
			t.Helper()
			leases := make([]*Lease, count)
			window := uint64(time.Now().Add(time.Second).UnixMilli())
			for i := range leases {
				l, err := pool.Acquire(uint8(i), head, window)
				if err != nil {
					t.Fatal("missing payer", i, head, err)
				}
				leases[i] = l
			}
			return leases
		}
		held := acquire(n/2, 10)
		ctx, cancel := context.WithCancel(t.Context())
		done := d.startMonitor(ctx)
		defer func() { cancel(); <-done }()
		// The first poll saw H11. The next head call is blocked.
		time.Sleep(110 * time.Millisecond)
		synctest.Wait()
		before := h.balances.Load()
		for i, l := range held {
			l.Finish(common.Hash{}, 0)
			if i == 1 {
				synctest.Wait()
			}
		}
		synctest.Wait()
		reads := h.balances.Load() - before
		close(h.pause)
		synctest.Wait()
		if reads != int32(len(held)) {
			t.Fatalf("released %d payers, got %d additional reads", len(held), reads)
		}
		// One unrelated account failed its balance read. Only the regular
		// three-second refresh should retry it on this unchanged head.
		for _, l := range acquire(n-1, 11) {
			l.Finish(common.Hash{}, 0)
		}
		time.Sleep(2950 * time.Millisecond)
		synctest.Wait()
		if got := h.balances.Load(); got != 3*n {
			t.Fatal("periodic refresh count", got)
		}
		for _, l := range acquire(n, 11) {
			l.Finish(common.Hash{}, 0)
		}
	})
}

func TestInvalidPoolConfiguration(t *testing.T) {
	var d Publisher
	d.cfg.GasPool.MinBalance = big.NewInt(-1)
	key, _ := crypto.GenerateKey()
	d.cfg.Signer = signer{key}
	if _, err := d.setupPool(t.Context()); err == nil {
		t.Fatal("invalid gas floor accepted")
	}
}

type fixedHead struct{}

func (fixedHead) BlockNumber() hexutil.Uint64 { return 10 }

func TestPartialSnapshotInvalidatesWaitingPrice(t *testing.T) {
	s := &slotWorker{latestInput: quoteJob{revision: 1}}
	previous := quoteJob{revision: s.latestInput.revision, marketEvent: marketEvent{received: time.Now()}, word: big.NewInt(1)}
	d := Publisher{cfg: Config{Schedule: Schedule{IntervalMS: 60000, CutoffMS: 30000, EpochMS: time.Now().UnixMilli(), ValidBlocks: 2}}, chain: testChain(t, fixedHead{}), pool: &GasPool{}, slots: map[uint8]*slotWorker{0: s}, layout: Layout{0: {1, 2}}}
	d.head.Store(10)
	d.startTest(t, t.Context(), nil, nil)
	err := d.Update(t.Context(), SlotUpdate{Ticks: map[uint32]uint32{1: 3000}})
	d.Close()
	if err == nil || s.latestInput.revision <= previous.revision || !s.invalid(previous) {
		t.Fatal("incomplete snapshot left old price live", err)
	}
	if l, err := d.lease(t.Context(), s, previous); l != nil || err != nil {
		t.Fatal("obsolete price requested a lease")
	}
}

func TestInProgressSnapshotLifetime(t *testing.T) {
	d := Publisher{cfg: Config{Schedule: Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}}, layout: Layout{0: {1}}}
	d.head.Store(10)
	s := &slotWorker{}
	job, err := d.prepare(s, marketEvent{received: time.Now(), Ticks: map[uint32]uint32{1: 3000}})
	if err != nil {
		t.Fatal(err)
	}
	newer, err := d.prepare(s, marketEvent{received: time.Now(), Ticks: map[uint32]uint32{1: 3001}})
	if err != nil || s.invalid(job) {
		t.Fatal("ordinary replacement starved in-progress quote", err)
	}
	job.received = job.received.Add(-maxPriceAge)
	if !s.invalid(job) {
		t.Fatal("expired snapshot")
	}
	cancel, err := d.prepare(s, marketEvent{received: time.Now(), Cancel: true})
	if err != nil || !s.invalid(newer) || s.invalid(cancel) {
		t.Fatal("invalid cancellation barrier", err)
	}
}

func TestRecoveryChecksWholeSlot(t *testing.T) {
	for _, ticks := range [][2]uint32{{3000, 4000}, {0, 4000}, {0, 0}} {
		t.Run(fmt.Sprintf("%d-%d", ticks[0], ticks[1]), func(t *testing.T) {
			layout := Layout{0: {1, 2}}
			s := slotWorker{uncertain: true}
			winner, err := layout.Pack(0, 10, map[uint32]uint32{1: ticks[0], 2: ticks[1]})
			if err != nil {
				t.Fatal(err)
			}
			for _, v := range []uint32{ticks[0], ticks[0] + 1} {
				word, err := layout.Pack(0, 10, map[uint32]uint32{1: v, 2: ticks[1]})
				if err != nil {
					t.Fatal(err)
				}
				s.remember(quoteJob{head: 10, word: word})
			}
			if s.checkRecovery(10, winner) == nil || !s.uncertain || s.halted {
				t.Fatal("same block allowed")
			}
			if err := s.checkRecovery(11, winner); err != nil || s.uncertain {
				t.Fatal("earlier winner rejected", err)
			}
			s.uncertain = true
			other, err := layout.Pack(0, 10, map[uint32]uint32{1: ticks[0], 2: ticks[1] + 1})
			if err != nil {
				t.Fatal(err)
			}
			if s.checkRecovery(11, other) == nil || !s.halted {
				t.Fatal("competing writer ignored")
			}
		})
	}
}

type planRPC struct {
	*recoveryRPC
	hash      common.Hash
	locations []uint16
}

func (r *planRPC) Call(ctx context.Context, args struct{ Input hexutil.Bytes }, at string) (hexutil.Bytes, error) {
	switch [4]byte(args.Input) {
	case [4]byte(crypto.Keccak256([]byte("seq(address)"))):
		return common.LeftPadBytes([]byte{1}, 32), nil
	case [4]byte(crypto.Keccak256([]byte("getPairMap(address)"))):
		ids, _ := abi.NewType("uint32[]", "", nil)
		locations, _ := abi.NewType("uint16[]", "", nil)
		return abi.Arguments{{Type: ids}, {Type: locations}}.Pack([]uint32{2, 1}, r.locations)
	case [4]byte(crypto.Keccak256([]byte("getPairMapHash(address)"))):
		return r.hash[:], nil
	default:
		return r.recoveryRPC.Call(ctx, args, at)
	}
}

func TestPlanUsesVerifiedLocations(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	d := Publisher{cfg: Config{Signer: signer{key}}}
	d.cfg.Pairs = []PairPlan{{ID: 1}, {ID: 2}}
	contractRPC := &planRPC{
		recoveryRPC: &recoveryRPC{address: d.cfg.Signer.Address()},
		// keccak256(abi.encode(seq=1, ids=[2,1], locations=[2,1]))
		hash:      common.HexToHash("0x8af5d449ee17e0a89a55c33ad32f4a61f34f9b6d29f0e0029b2ed22d862b5b09"),
		locations: []uint16{2, 1},
	}
	d.chain = testChain(t, contractRPC)
	d.client, err = NewClient(t.Context(), d.chain, 31337, contractRPC.address, contractRPC.address, d.cfg.Signer)
	if err != nil {
		t.Fatal(err)
	}
	changed, err := d.plan(t.Context())
	if err != nil || changed || d.hash != contractRPC.hash || d.layout[0] != [8]uint32{1, 2} {
		t.Errorf("unchanged map: changed=%t base=%s layout=%v err=%v", changed, d.hash, d.layout, err)
	}
	// A replica reports a different slot for pair 1 while the hash stays put.
	contractRPC.locations = []uint16{2, 257}
	if _, err := d.plan(t.Context()); err == nil {
		t.Fatal("planned from locations belonging to a different generation")
	}
}

// A healthy startup already read the three account values at this height.
func TestInitialAccountRefresh(t *testing.T) {
	for _, tc := range []struct {
		name                                   string
		failed, advance, stale, fork, noHeader bool
		rounds                                 int32
	}{
		{name: "fresh", rounds: 1},
		{name: "failed", failed: true, rounds: 2},
		{name: "advanced", advance: true, rounds: 2},
		{name: "stale", stale: true, rounds: 2},
		{name: "same height fork", fork: true, rounds: 2},
		{name: "header unavailable", noHeader: true, rounds: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				keys, err := DerivePayers(strings.Repeat("abandon ", 11)+"about", 2, 31337)
				if err != nil {
					t.Fatal(err)
				}
				key, err := crypto.GenerateKey()
				if err != nil {
					t.Fatal(err)
				}
				h := &startupRPC{noHeader: tc.noHeader}
				h.head.Store(11)
				if tc.failed {
					h.unavailable = keys[0].From
				}
				d := Publisher{chain: testChain(t, h), cfg: Config{Signer: signer{key}, GasPool: GasPoolConfig{Payers: keys, MinBalance: big.NewInt(1)}}}
				if _, err = d.setupPool(t.Context()); err != nil {
					t.Fatal(err)
				}
				if tc.fork {
					h.branch++
				}
				if tc.advance {
					h.head.Store(12)
				}
				if tc.stale {
					time.Sleep(4 * time.Second)
				}
				ctx, stop := context.WithCancel(t.Context())
				done := d.startMonitor(ctx)
				defer func() { stop(); <-done }()
				time.Sleep(60 * time.Millisecond)
				synctest.Wait()
				if got := h.balances.Load(); got != 2*tc.rounds {
					t.Fatalf("balance reads %d, want %d", got, 2*tc.rounds)
				}
				for i := range keys {
					l, e := d.pool.Acquire(uint8(i), h.head.Load(), 100)
					if e != nil {
						t.Fatal(e)
					}
					defer l.Finish(common.Hash{}, 0)
				}
			})
		})
	}
}

type startupRPC struct {
	refreshRPC
	noHeader bool
	branch   byte
}

func (h *startupRPC) GetBlockByNumber(string, bool) (*types.Header, error) {
	if h.noHeader {
		return nil, errors.New("header unavailable")
	}
	header := payerHeader(h.head.Load())
	header.Extra = []byte{h.branch}
	return header, nil
}

func (h *startupRPC) BlockNumber() hexutil.Uint64 { return h.monitorRPC.BlockNumber() }
