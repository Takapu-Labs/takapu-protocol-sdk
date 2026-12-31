package oracle

import (
	"bytes"
	"context"
	"errors"
	"math/big"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/gas"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
)

type monitorRPC struct {
	head             atomic.Uint64
	slow             common.Address
	entered, release chan struct{}
}

func (h *monitorRPC) BlockNumber() hexutil.Uint64 { return hexutil.Uint64(h.head.Load()) }

func (h *monitorRPC) GetTransactionCount(ctx context.Context, a common.Address, block string) (hexutil.Uint64, error) {
	if a == h.slow && block == "0xa" {
		close(h.entered)
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-h.release:
		}
	}
	return 0, nil
}

func (*monitorRPC) GetBalance(common.Address, string) hexutil.Uint64 { return 100 }

func TestSlowPayerDoesNotBlockOtherWindows(t *testing.T) {
	keys, err := DerivePayers(strings.Repeat("abandon ", 11)+"about", 2, 31337)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := NewGasPool(keys, common.Address{}, big.NewInt(1))
	if err != nil {
		t.Fatal(err)
	}
	svc := &monitorRPC{slow: keys[0].From, entered: make(chan struct{}), release: make(chan struct{})}
	svc.head.Store(10)
	d := Publisher{chain: testChain(t, svc), wakes: make([]chan struct{}, 2), pool: pool}
	d.head.Store(10)
	ctx, stop := context.WithCancel(t.Context())
	done := d.startMonitor(ctx)
	defer func() { stop(); <-done }()
	select {
	case <-svc.entered:
	case <-time.After(time.Second):
		t.Fatal("no slow request")
	}
	acquire := func(head uint64) *Lease {
		t.Helper()
		until := time.Now().Add(200 * time.Millisecond)
		for time.Now().Before(until) {
			if l, err := pool.Acquire(1, head, (head-10)*450+200); err == nil {
				return l
			}
			time.Sleep(3 * time.Millisecond)
		}
		t.Fatalf("missed cutoff at head %d", head)
		return nil
	}
	for h := uint64(11); h <= 13; h++ {
		svc.head.Store(h)
		l := acquire(h)
		if l.Payer.From != keys[1].From {
			t.Fatal("slow account selected")
		}
		l.Finish(common.Hash{}, 0)
	}
	close(svc.release)
	// The delayed H10 read must catch up to H13, without another block.
	busy := acquire(13)
	defer busy.Finish(common.Hash{}, 0)
	until := time.Now().Add(time.Second)
	for time.Now().Before(until) {
		if l, err := pool.Acquire(2, 13, 1550); err == nil {
			l.Finish(common.Hash{}, 0)
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("missed queued head during slow lookup")
}

type recoveryRPC struct {
	address    common.Address
	calls      atomic.Int32
	both, read chan struct{}
	rotated    atomic.Bool
}

func (*recoveryRPC) ChainId() hexutil.Uint64 { return 31337 }

func (r *recoveryRPC) Call(ctx context.Context, args struct{ Input hexutil.Bytes }, _ string) (hexutil.Bytes, error) {
	if len(args.Input) == 4 { // oracle(), protocol(), frameSigner()
		return common.LeftPadBytes(r.address.Bytes(), 32), nil
	}
	if len(args.Input) != 100 || string(args.Input[:4]) != string(crypto.Keccak256([]byte("getPriceSlot(address,address,uint8)"))[:4]) ||
		common.BytesToAddress(args.Input[4:36]) != r.address || common.BytesToAddress(args.Input[36:68]) != r.address {
		return nil, errors.New("unexpected slot read")
	}
	r.calls.Add(1)
	if r.both != nil {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-r.both:
		}
	}
	result := make([]byte, 32)
	switch args.Input[99] {
	case 7:
		result[20] = 4 // position one
	case 0:
	case 8:
		return result, nil // empty slot
	default:
		return nil, errors.New("unexpected slot id")
	}
	result[23], result[27] = 1, 10 // first tick, signed block. Slot byte is cleared.
	return result, nil
}

func TestLostAckReadsOneSlotAcrossSameHeightReorg(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	d := Publisher{cfg: Config{Signer: signer{key}}, layout: Layout{7: {1, 2}}}
	contractRPC := &recoveryRPC{address: d.cfg.Signer.Address()}
	d.chain = testChain(t, contractRPC)
	ctx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	d.client, err = NewClient(ctx, d.chain, 31337, contractRPC.address, contractRPC.address, d.cfg.Signer)
	if err != nil {
		t.Fatal(err)
	}
	slot := &slotWorker{id: 7, uncertain: true}
	// Both branches contain known submissions at height 10. Per-pair reads
	// can splice the first tick of A and the second tick of B into [1,2].
	for _, ticks := range []map[uint32]uint32{{1: 1, 2: 4}, {1: 3, 2: 2}} {
		word, err := d.layout.Pack(slot.id, 10, ticks)
		if err != nil {
			t.Fatal(err)
		}
		slot.remember(quoteJob{head: 10, word: word})
	}
	word, err := d.client.PriceSlot(ctx, slot.id)
	if err != nil {
		t.Fatal(err)
	}
	if err = slot.checkRecovery(11, word); err != nil || slot.uncertain || slot.halted || contractRPC.calls.Load() != 1 {
		t.Fatalf("word=%x err=%v halted=%t reads=%d", word, err, slot.halted, contractRPC.calls.Load())
	}
	empty, err := d.client.PriceSlot(ctx, 8)
	if err != nil || empty.Sign() != 0 {
		t.Fatal(empty, err)
	}
}

// A newer fee header invalidates the old height while its payer is still
// unavailable. Stop the lease wait and contract reads before the old cutoff.
type advancedFeeRPC struct{ recoveryRPC }

func (*advancedFeeRPC) GetBlockByNumber(string, bool) *types.Header {
	return &types.Header{Number: big.NewInt(11), Difficulty: big.NewInt(1), UncleHash: types.EmptyUncleHash, TxHash: types.EmptyTxsHash}
}

func (r *advancedFeeRPC) Call(ctx context.Context, args struct{ Input hexutil.Bytes }, block string) (hexutil.Bytes, error) {
	if len(args.Input) == 4 {
		return r.recoveryRPC.Call(ctx, args, block)
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestAdvancedFeeHeaderAbortsStalePreparation(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	d := Publisher{cfg: Config{Signer: signer{key}}, pool: &GasPool{}, layout: Layout{0: {1}}}
	addr := d.cfg.Signer.Address()
	node := testRPC(t, &advancedFeeRPC{recoveryRPC{address: addr}})
	client := rpc.DialInProc(node)
	d.chain = ethclient.NewClient(client)
	defer d.chain.Close()
	ctx, end := context.WithTimeout(t.Context(), time.Second)
	defer end()
	d.client, err = NewClient(ctx, d.chain, 31337, addr, addr, d.cfg.Signer)
	if err != nil {
		t.Fatal(err)
	}
	d.head.Store(10)
	d.cfg.Schedule = Schedule{EpochMS: time.Now().UnixMilli(), IntervalMS: 450, CutoffMS: 400, ValidBlocks: 2}
	slot := &slotWorker{}
	j, err := d.prepare(slot, marketEvent{received: time.Now(), Ticks: map[uint32]uint32{1: 3000}})
	if err != nil {
		t.Fatal(err)
	}
	err = d.submit(ctx, &refusedWrite{}, slot, &j)
	if !errors.Is(err, errNewHead) || j.window.Closed(time.Now()) || slot.submitted != (submission{}) {
		t.Fatal("stale height was not preempted", err, slot.submitted)
	}
}

// A lost ACK at the last cutoff must not add a serial RPC round to a
// late next window. Release the price read only when the fee read starts.
type recoveryOverlapRPC struct{ *recoveryRPC }

func (r recoveryOverlapRPC) GetBlockByNumber(tag string, _ bool) *types.Header {
	// Only the fee read releases the concurrent recovery call.
	if r.both != nil && tag != "latest" {
		close(r.both)
	}
	return &types.Header{Number: big.NewInt(11), Difficulty: new(big.Int), BaseFee: big.NewInt(1), Extra: []byte{}}
}

func (r recoveryOverlapRPC) Call(ctx context.Context, args struct{ Input hexutil.Bytes }, at string) (hexutil.Bytes, error) {
	if r.rotated.Load() && string(args.Input[:4]) == string(crypto.Keccak256([]byte("frameSigner()"))[:4]) {
		// The old namespace can return a valid word even after rotation.
		select {
		case <-r.read:
			return make([]byte, 32), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if len(args.Input) == 36 {
		if string(args.Input[:4]) == string(crypto.Keccak256([]byte("makerConfigs(address)"))[:4]) {
			cfg := make([]byte, 128)
			cfg[63], cfg[127] = 1, 1
			return cfg, nil
		}
		return make([]byte, 32), nil
	}
	result, err := r.recoveryRPC.Call(ctx, args, at)
	if len(args.Input) == 100 && r.read != nil {
		close(r.read)
	}
	return result, err
}

func TestRecoveryOverlapsPreparation(t *testing.T) {
	t.Run("unexpected price", func(t *testing.T) { checkRecoveryGate(t, false) })
	t.Run("signer rotated", func(t *testing.T) { checkRecoveryGate(t, true) })
}

func checkRecoveryGate(t *testing.T, rotated bool) {
	t.Helper()
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	d := Publisher{cfg: Config{Signer: signer{key}}, layout: Layout{0: {1}}}
	contractRPC := recoveryOverlapRPC{&recoveryRPC{
		address: d.cfg.Signer.Address(), both: make(chan struct{}), read: make(chan struct{}),
	}}
	server := testRPC(t, contractRPC)
	client := rpc.DialInProc(server)
	d.chain = ethclient.NewClient(client)
	defer d.chain.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	d.client, err = NewClient(ctx, d.chain, 31337, contractRPC.address, contractRPC.address, d.cfg.Signer)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := DerivePayers(strings.Repeat("abandon ", 11)+"about", 1, 31337)
	if err != nil {
		t.Fatal(err)
	}
	d.pool, err = NewGasPool(keys, common.Address{}, big.NewInt(1))
	if err != nil {
		t.Fatal(err)
	}
	d.head.Store(11)
	now := time.Now()
	d.cfg.Schedule = Schedule{IntervalMS: 2000, CutoffMS: 1500, ValidBlocks: 2, EpochMS: now.UnixMilli()}
	slot := &slotWorker{uncertain: true}
	tick, want := uint32(2), "unexpected on-chain price"
	if rotated {
		contractRPC.rotated.Store(true)
		tick, want = 1, "oracle binding mismatch: frameSigner"
	}
	word, err := d.layout.Pack(0, 10, map[uint32]uint32{1: tick})
	if err != nil {
		t.Fatal(err)
	}
	slot.remember(quoteJob{head: 10, word: word})
	job, err := d.prepare(slot, marketEvent{received: now, Ticks: map[uint32]uint32{1: 3}})
	if err != nil {
		t.Fatal(err)
	}
	slot.readyRevision.Store(job.revision)
	err = d.submit(ctx, &refusedWrite{}, slot, &job)
	if err == nil || !strings.Contains(err.Error(), want) || !slot.uncertain || slot.halted == rotated || contractRPC.calls.Load() != 1 || slot.submitted.revision != 0 {
		t.Fatalf("recovery=%v halted=%t submitted=%d reads=%d", err, slot.halted, slot.submitted.revision, contractRPC.calls.Load())
	}
}

// H12 arrives during the gas estimate, before the monitor polls again.
// A read taken before signing completes would still report H11.
func TestHeadAdvancesDuringPayerSigning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := new(latePayerRPC)
		d := latePayerDemo(t, 1, h)
		h.head.Store(11)
		d.head.Store(11)
		d.pool.Reconcile(t.Context(), d.chain, 11)
		now := time.Now()
		d.cfg.Schedule = Schedule{EpochMS: now.UnixMilli(), IntervalMS: 450, CutoffMS: 200, ValidBlocks: 1}
		s := &slotWorker{stream: NewStream(31337, h.address, 0)}
		j, err := d.prepare(s, marketEvent{received: now, Ticks: map[uint32]uint32{1: 3000}})
		if err != nil {
			t.Fatal(err)
		}
		s.readyRevision.Store(j.revision)
		rec := cancelRecorder{make(chan Request, 1)}
		// A failed final read must suppress dispatch without penalizing
		// the payer or switching to another nonce.
		h.headErr = errors.New("height unavailable")
		err = d.submit(t.Context(), rec, s, &j)
		if err == nil || !strings.Contains(err.Error(), "height unavailable") || len(rec.requests) != 0 || s.submitted != (submission{}) {
			t.Fatalf("unverified price reached dispatch: requests=%d err=%v", len(rec.requests), err)
		}
		lease, err := d.pool.Acquire(1, 11, j.window.CutoffMS)
		if err != nil || lease.Recovering || lease.RepeatedTimeout(d.cfg.Schedule) {
			t.Fatal("head RPC failure penalized the payer", err)
		}
		lease.Finish(common.Hash{}, 0)
		h.headErr = nil
		time.AfterFunc(20*time.Millisecond, func() { h.head.Store(12) })
		err = d.submit(t.Context(), rec, s, &j)
		if !errors.Is(err, errNewHead) || len(rec.requests) != 0 || s.submitted != (submission{}) {
			t.Fatalf("expired price reached dispatch: requests=%d err=%v", len(rec.requests), err)
		}
		lease, err = d.pool.Acquire(1, 11, j.window.CutoffMS)
		if err != nil {
			t.Fatal("unsent quote kept its payer", err)
		}
		lease.Finish(common.Hash{}, 0)
		if d.head.Load() != 12 {
			t.Fatal("final read did not notify the monitor")
		}
	})
}

// The H10 replacement had no usable reply. Its predecessor won on chain.
// A different, never written revision was still queued when stdin closed.
func TestCarryAfterUnknownReplacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &latePayerRPC{}
		d := latePayerDemo(t, 2, h)
		h.both = make(chan struct{})
		d.head.Store(10)
		d.cfg.Schedule.EpochMS = time.Now().UnixMilli()
		s := &slotWorker{stream: NewStream(31337, h.address, 0)}
		next := func(tick uint32) quoteJob {
			j, err := d.prepare(s, marketEvent{received: time.Now(), Ticks: map[uint32]uint32{1: tick}})
			if err != nil {
				t.Fatal(err)
			}
			s.readyRevision.Store(j.revision)
			return j
		}
		s.remember(next(1))
		old := next(2)
		lease, err := d.pool.Acquire(0, 10, old.window.CutoffMS)
		if err != nil {
			t.Fatal(err)
		}
		lease.Finish(common.Hash{2}, 12)
		s.remember(old)
		s.uncertain = true
		if s.canCarry(old) {
			t.Fatal("ambiguous replacement itself is not replayable")
		}
		fresh := next(3)
		time.Sleep(200 * time.Millisecond)
		h.head.Store(11)
		d.head.Store(11)
		// Only the other payer is reconciled. Reading a price cannot free
		// the previous nonce or make it safe for use in this window.
		if v := d.pool.ReconcileAccount(t.Context(), d.chain, 11, 1); v.State != "ready" {
			t.Fatal(v)
		}
		r := drainFinalPrice(t, d, s, fresh)
		wantSubmission := submission{head: 11, cutoff: old.window.CutoffMS + 450, revision: fresh.revision}
		if h.calls.Load() != 1 || s.uncertain || s.submitted != wantSubmission || s.canCarry(fresh) {
			t.Fatalf("slot reads=%d uncertain=%t submitted=%+v", h.calls.Load(), s.uncertain, s.submitted)
		}
		var tx types.Transaction
		if err := tx.UnmarshalBinary(r.Tx); err != nil {
			t.Fatal(err)
		}
		from, err := types.Sender(types.LatestSignerForChainID(tx.ChainId()), &tx)
		want, _ := d.layout.Pack(0, 11, fresh.Ticks)
		if err != nil || from == lease.Payer.From || tx.Nonce() != 0 || r.Deadline != 13 || !bytes.Contains(tx.Data(), common.BigToHash(want).Bytes()) {
			t.Fatalf("incorrect carry: from=%s nonce=%d deadline=%d err=%v", from, tx.Nonce(), r.Deadline, err)
		}
		bound, err := d.pool.Acquire(s.id, 11, wantSubmission.cutoff)
		if err != nil {
			t.Fatal(err)
		}
		defer bound.Finish(common.Hash{}, 0)
		if !gas.IsReplacement(bound) || bound.Payer.From != from || bound.Payer.Nonce.Uint64() != tx.Nonce() {
			t.Fatal("pool lost submitted transaction binding")
		}
	})
}

// A fee read observes H+1 near the first cutoff. Refreshing that head
// still leaves the original window, but not enough time for signing.
func TestHeadRefreshPreservesNextWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &latePayerRPC{headDelay: 25 * time.Millisecond}
		d := latePayerDemo(t, 2, h)
		d.head.Store(10)
		d.cfg.Schedule.EpochMS = time.Now().UnixMilli()
		slot := &slotWorker{stream: NewStream(31337, h.address, 0)}
		j, err := d.prepare(slot, marketEvent{received: time.Now(), Ticks: map[uint32]uint32{1: 3123}})
		if err != nil {
			t.Fatal(err)
		}
		slot.readyRevision.Store(j.revision)
		// The input was validated at H10 while the independent gas monitor
		// and the fee provider now have H11.
		h.head.Store(11)
		if v := d.pool.ReconcileAccount(t.Context(), d.chain, 11, 1); v.State != "ready" {
			t.Fatal(v)
		}
		time.Sleep(150 * time.Millisecond)
		r := drainFinalPrice(t, d, slot, j)
		want := submission{head: 11, cutoff: j.window.CutoffMS + 450, revision: j.revision}
		word, _ := d.layout.Pack(0, 11, j.Ticks)
		if slot.submitted != want || r.Deadline != 13 || !bytes.Contains(r.Tx, common.BigToHash(word).Bytes()) {
			t.Fatalf("after head change: submitted=%+v deadline=%d", slot.submitted, r.Deadline)
		}
	})
}

func drainFinalPrice(t *testing.T, d *Publisher, slot *slotWorker, j quoteJob) Request {
	t.Helper()
	rec := cancelRecorder{make(chan Request, 2)}
	q := make(chan quoteJob, 1)
	q <- j
	close(q)
	d.cfg.OnError = func(_ uint8, err error) { t.Errorf("latest input: %v", err) }
	slot.sendJobs(t.Context(), d, rec, q)
	if len(rec.requests) != 1 {
		t.Fatalf("expected one request, got %d", len(rec.requests))
	}
	return <-rec.requests
}
