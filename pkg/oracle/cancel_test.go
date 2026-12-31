package oracle

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/transport"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
)

type cancelRPC struct{ requests chan Request }

func (r *cancelRPC) Send(ctx context.Context, m transport.Message) (transport.Reply, bool, error) {
	q := m.Request
	r.requests <- q
	// The first ACK arrives after the caller's deadline. The second
	// response confirms that the original barrier was already in force.
	if len(r.requests) == 1 {
		<-ctx.Done()
		return transport.Reply{}, true, ctx.Err()
	}
	return transport.Reply{UUID: q.UUID, Seq: q.Seq, Error: "uuid has been canceled", Deadline: q.Deadline}, false, nil
}

func TestCancelCrossesHeadAndRecoversUnknownReply(t *testing.T) {
	h := &monitorRPC{}
	h.head.Store(10)
	svc := &cancelRPC{requests: make(chan Request, 4)}
	server := testRPC(t, h)
	d := Publisher{chain: ethclient.NewClient(rpc.DialInProc(server))}
	defer d.chain.Close()
	d.head.Store(10)
	confirmed := 0
	d.cfg.OnDelivery = func(r Delivery) {
		if r.Cancel && !r.Unknown && r.Err == nil {
			confirmed++
		}
	}
	d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	s := &slotWorker{stream: NewStream(31337, common.Address{}, 0)}
	j, err := d.prepare(s, marketEvent{received: time.Now(), Cancel: true})
	if err != nil {
		t.Fatal(err)
	}
	h.head.Store(11)
	q := make(chan quoteJob, 1)
	q <- j
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	done := make(chan struct{})
	d.cfg.OnError = func(_ uint8, err error) { t.Error(err) }
	go func() {
		defer close(done)
		s.sendJobs(ctx, &d, svc, q)
	}()
	for len(svc.requests) < 2 && ctx.Err() == nil {
		if len(svc.requests) == 1 {
			h.head.Store(12)
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(q)
	<-done
	if len(svc.requests) != 2 || confirmed != 1 {
		t.Fatalf("requests=%d acknowledged=%d", len(svc.requests), confirmed)
	}
	a, b := <-svc.requests, <-svc.requests
	if len(a.Tx)+len(b.Tx) != 0 || a.UUID != b.UUID || a.Seq >= b.Seq || a.Deadline != 13 || b.Deadline != 13 {
		t.Fatal(a, b)
	}
	// A retry must honor the deadline anchored by the first dispatch.
	j.window.Deadline, j.refreshDeadline = b.Deadline, false
	h.head.Store(b.Deadline)
	if err = d.submit(t.Context(), svc, s, &j); err != errCancelExpired || len(svc.requests) != 0 {
		t.Fatal("expired cancellation sent", err)
	}
}

type faultHead struct {
	calls    atomic.Int32
	entered  chan struct{}
	release  chan struct{}
	requests chan Request
}

func (f *faultHead) BlockNumber() (hexutil.Uint64, error) {
	if f.calls.Add(1) == 1 {
		close(f.entered)
		<-f.release
		return 0, errors.New("temporary outage")
	}
	return 10, nil
}

func (f *faultHead) Send(ctx context.Context, m transport.Message) (transport.Reply, bool, error) {
	q := m.Request
	f.requests <- q
	return transport.Reply{UUID: q.UUID, Seq: q.Seq, Deadline: q.Deadline}, false, nil
}

func TestCancelDuringHeadFailureAndIndependentSlot(t *testing.T) {
	for _, head := range []uint64{0, 10} {
		t.Run(fmt.Sprint(head), func(t *testing.T) { testCancelDuringHeadFailure(t, head) })
	}
}

func testCancelDuringHeadFailure(t *testing.T, head uint64) {
	f := &faultHead{entered: make(chan struct{}), release: make(chan struct{}), requests: make(chan Request, 4)}
	srv := testRPC(t, f)
	d := Publisher{chain: ethclient.NewClient(rpc.DialInProc(srv)), pool: &GasPool{}, slots: map[uint8]*slotWorker{}, layout: Layout{0: {1}}}
	defer d.chain.Close()
	d.head.Store(head)
	d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	for i := range uint8(2) {
		d.slots[i] = &slotWorker{id: i, stream: NewStream(31337, common.Address{}, i)}
		d.slots[i].started.Store(true)
	}

	ctx, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	client, _, _ := frameTestClient(t)
	for _, slot := range d.slots {
		slot.frameGeneration = client.Status().Generation
	}
	d.startTest(t, ctx, client, f)
	if err := d.Cancel(ctx, 0); err != nil {
		t.Fatal(err)
	}
	select {
	case <-f.entered:
	case <-ctx.Done():
		t.Fatal("no head call")
	}
	if head != 0 {
		if err := d.Update(ctx, SlotUpdate{Ticks: map[uint32]uint32{1: 3000}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Cancel(ctx, 1); err != nil {
		t.Fatal(err)
	}
	var first Request
	select {
	case first = <-f.requests:
	case <-time.After(500 * time.Millisecond):
		close(f.release)
		t.Fatal("healthy slot blocked")
	}
	close(f.release)
	select {
	case second := <-f.requests:
		if second.UUID == first.UUID || len(first.Tx)+len(second.Tx) != 0 || first.Deadline != 12 || second.Deadline != 12 {
			t.Fatal(first, second)
		}
	case <-ctx.Done():
		t.Fatal("lost cancellation")
	}
	if err := d.Close(); err != nil || len(f.requests) != 0 {
		t.Fatal(err, len(f.requests))
	}
}

type slowCancelService struct{ other chan time.Time }

func (a *slowCancelService) Send(ctx context.Context, m transport.Message) (transport.Reply, bool, error) {
	q := m.Request
	if q.UUID == StreamUUID(31337, common.Address{}, 0) {
		select {
		case <-time.After(600 * time.Millisecond):
		case <-ctx.Done():
			return transport.Reply{}, true, ctx.Err()
		}
	} else {
		a.other <- time.Now()
	}
	return transport.Reply{UUID: q.UUID, Seq: q.Seq, Deadline: q.Deadline}, false, nil
}

func TestCancelBurstDoesNotBlockAnotherSlot(t *testing.T) {
	api := &slowCancelService{make(chan time.Time, 10)}
	srv := testRPC(t, fixedHead{})
	d := Publisher{chain: ethclient.NewClient(rpc.DialInProc(srv)), pool: &GasPool{}, slots: map[uint8]*slotWorker{}}
	d.head.Store(10)
	defer d.chain.Close()
	d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	for i := uint8(0); i < 2; i++ {
		d.slots[i] = &slotWorker{id: i, stream: NewStream(31337, common.Address{}, i)}
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	d.startTest(t, ctx, nil, api)
	for _, slot := range []uint8{0, 0, 0, 0, 0, 0, 0, 0, 1} {
		if err := d.Cancel(ctx, slot); err != nil {
			t.Fatal(err)
		}
	}
	err := d.Close()
	if err == nil || ctx.Err() != nil {
		t.Fatal("expected unconfirmed cancel at EOF", err)
	}
	select {
	case ts := <-api.other:
		if ts.Sub(start) > 450*time.Millisecond {
			t.Fatal("unrelated slot cancel", ts.Sub(start))
		}
	default:
		t.Fatal("lost slot1")
	}
}

type busyRelayer struct{ got chan Request }

func (r *busyRelayer) Send(ctx context.Context, m transport.Message) (transport.Reply, bool, error) {
	q := m.Request
	r.got <- q
	return transport.Reply{UUID: q.UUID, Seq: q.Seq, Error: "relayer busy, retry"}, false, nil
}

func TestNewPriceReportsExpiredCancellation(t *testing.T) {
	api := &busyRelayer{make(chan Request, 10)}
	srv := testRPC(t, fixedHead{})
	d := Publisher{chain: ethclient.NewClient(rpc.DialInProc(srv))}
	d.head.Store(10)
	defer d.chain.Close()
	d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	s := &slotWorker{stream: NewStream(31337, common.Address{}, 0)}
	s.cancels = make(chan quoteJob, 1)
	q := make(chan quoteJob, 1)
	j, err := d.prepare(s, marketEvent{received: time.Now(), Cancel: true})
	if err != nil {
		t.Fatal(err)
	}
	s.cancels <- j
	done := make(chan struct{})
	var reported []error
	d.cfg.OnError = func(_ uint8, err error) { reported = append(reported, err) }
	go func() {
		defer close(done)
		s.sendJobs(t.Context(), &d, api, q)
	}()
	select {
	case <-api.got:
	case <-time.After(time.Second):
		t.Fatal("cancel not submitted")
	}
	d.head.Store(13)
	q <- quoteJob{word: big.NewInt(1), head: 13, marketEvent: marketEvent{received: time.Now()}, revision: 2}
	close(q)
	<-done
	if len(reported) != 1 || !errors.Is(reported[0], errCancelExpired) {
		t.Fatal("unconfirmed cancellation lost silently on new price")
	}
}

type oldBarrier struct{ mode string }

func (b oldBarrier) Send(ctx context.Context, m transport.Message) (transport.Reply, bool, error) {
	q := m.Request
	if b.mode == "echo" {
		return transport.Reply{}, true, context.DeadlineExceeded
	}
	if b.mode == "missing" {
		return transport.Reply{UUID: q.UUID, Seq: q.Seq}, false, nil
	}
	if b.mode == "late" {
		return transport.Reply{UUID: q.UUID, Seq: q.Seq, Deadline: q.Deadline, AcceptedHead: q.Deadline}, false, nil
	}
	if b.mode == "short" {
		return transport.Reply{UUID: q.UUID, Seq: q.Seq, Deadline: q.Deadline - 1}, false, nil
	}
	return transport.Reply{UUID: q.UUID, Seq: q.Seq, Error: "uuid has been canceled", Deadline: q.Deadline - 1}, false, nil
}

func TestShortBarrierDoesNotConfirmExtendedCancellation(t *testing.T) {
	for _, mode := range []string{"rejected", "missing", "late", "short", "echo"} {
		srv := testRPC(t, fixedHead{})
		d := Publisher{chain: ethclient.NewClient(rpc.DialInProc(srv))}
		defer d.chain.Close()
		d.head.Store(10)
		d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
		relay := oldBarrier{mode}
		s := &slotWorker{stream: NewStream(31337, common.Address{}, 0)}
		j, err := d.prepare(s, marketEvent{Cancel: true, received: time.Now()})
		if err != nil {
			t.Fatal(err)
		}
		if err = d.submit(t.Context(), relay, s, &j); err == nil || mode == "rejected" && err.Error() != "uuid has been canceled" {
			t.Fatal("short barrier treated as confirmed", err)
		}
	}
}

func TestCoveredCancellationExpiry(t *testing.T) {
	h := new(monitorRPC)
	srv := testRPC(t, h)
	d := Publisher{chain: ethclient.NewClient(rpc.DialInProc(srv))}
	defer d.chain.Close()
	d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	relay := &refusedWrite{}
	for _, current := range []uint64{12, 13, 14} {
		for _, cache := range []uint64{10, current} {
			d.head.Store(cache)
			h.head.Store(current)
			pending := quoteJob{marketEvent: marketEvent{Cancel: true}, coveredUntil: 13, window: Window{Deadline: 13}}
			err := d.submit(t.Context(), relay, &slotWorker{}, &pending)
			if (current < 13 && err != nil) || (current >= 13 && !errors.Is(err, errCancelExpired)) || pending.window.Deadline != 13 {
				t.Fatal(current, cache, err)
			}
		}
	}
}

type rejectFirstCancel struct {
	got      chan uint64
	accepted uint64
	after    func()
}

func (s rejectFirstCancel) Send(ctx context.Context, m transport.Message) (transport.Reply, bool, error) {
	q := m.Request
	s.after()
	s.got <- q.Deadline
	ack := transport.Reply{UUID: q.UUID, Seq: q.Seq, Deadline: q.Deadline}
	if q.Deadline == 12 {
		ack.Error = "relayer busy, retry"
	} else {
		if s.accepted != 0 {
			ack.AcceptedHead = s.accepted
		}
	}
	return ack, false, nil
}

func TestExpiryWhenNextCancelOvertakesRetry(t *testing.T) {
	for _, tc := range []struct {
		before, accepted, after uint64
		want                    error
	}{
		{10, 0, 12, errCancelExpired},
		{12, 12, 10, errCancelExpired},
		{12, 12, 12, errCancelExpired},
		{11, 12, 10, errCancelExpired},      // H12 acceptance with a stale Maker cache
		{11, 11, 12, nil},                   // H11 acceptance, ACK delivered at H12
		{12, 0, 12, errCancelExpired},       // already expired at send time
		{11, 0, 12, errCancelTimingUnknown}, // cache advances during ACK
		{11, 0, 10, errCancelTimingUnknown}, // extension without acceptance evidence
	} {
		h := new(monitorRPC)
		h.head.Store(10)
		var d Publisher
		var calls atomic.Int32
		svc := rejectFirstCancel{make(chan uint64, 4), tc.accepted, func() {
			if calls.Add(1) == 2 {
				d.head.Store(tc.after)
			}
		}}
		server := testRPC(t, h)
		d.chain = ethclient.NewClient(rpc.DialInProc(server))
		defer d.chain.Close()
		d.head.Store(10)
		d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
		s := &slotWorker{stream: NewStream(31337, common.Address{}, 0), cancels: make(chan quoteJob, 1)}
		var reports []error
		q := make(chan quoteJob)
		done := make(chan bool)
		d.cfg.OnError = func(_ uint8, e error) { reports = append(reports, e) }
		go func() {
			s.sendJobs(t.Context(), &d, svc, q)
			close(done)
		}()
		j, _ := d.prepare(s, marketEvent{received: time.Now(), Cancel: true})
		s.cancels <- j
		select {
		case first := <-svc.got:
			if first != 12 {
				t.Fatal(first)
			}
		case <-time.After(time.Second):
			t.Fatal("no first cancel")
		}
		h.head.Store(tc.before)
		j, _ = d.prepare(s, marketEvent{received: time.Now(), Cancel: true})
		s.cancels <- j
		select {
		case deadline := <-svc.got:
			if deadline != tc.before+2 {
				t.Fatal(deadline)
			}
		case <-time.After(500 * time.Millisecond):
			t.Fatal("no new cancel")
		}
		close(q)
		<-done
		if (tc.want == nil && len(reports) != 0) || (tc.want != nil && (len(reports) != 1 || !errors.Is(reports[0], tc.want))) {
			t.Error("wrong cancellation result", tc, reports)
		}
	}
}
