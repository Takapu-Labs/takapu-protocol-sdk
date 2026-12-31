package oracle

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/transport"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
)

type cancelRecorder struct{ requests chan Request }

func (r cancelRecorder) Send(ctx context.Context, m transport.Message) (transport.Reply, bool, error) {
	q := m.Request
	r.requests <- q
	return transport.Reply{UUID: q.UUID, Seq: q.Seq, Deadline: q.Deadline}, false, nil
}

// Hold the writer until all requests have reached the one-entry mailbox.
// It must send one cancellation and report each missed deadline once.
func TestCancellationMailboxPreservesDeadlines(t *testing.T) {
	h := new(monitorRPC)
	svc := cancelRecorder{make(chan Request, 4)}
	srv := testRPC(t, h)
	client := rpc.DialInProc(srv)
	defer client.Close()
	d := Publisher{chain: ethclient.NewClient(client)}
	d.cfg.Schedule = Schedule{IntervalMS: 450, ValidBlocks: 2}
	for _, tc := range []struct {
		name      string
		deadlines []uint64
		head      uint64
		missed    int
	}{
		{"rollback", []uint64{13, 12}, 10, 0},
		{"extension", []uint64{10, 11, 11, 13}, 11, 2},
		{"new head at dispatch", []uint64{11, 11}, 11, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h.head.Store(tc.head)
			s := &slotWorker{stream: NewStream(31337, common.Address{}, 0), cancels: make(chan quoteJob, 1)}
			for i, deadline := range tc.deadlines {
				enqueue(nil, s, quoteJob{
					marketEvent: marketEvent{Cancel: true, received: time.Now()}, revision: uint64(i + 1),
					head: deadline - 2, window: Window{Deadline: deadline}, refreshDeadline: true,
				})
			}
			q := make(chan quoteJob)
			close(q)
			var missed int
			d.cfg.OnError = func(_ uint8, err error) {
				if !errors.Is(err, errCancelExpired) {
					t.Fatal(err)
				}
				missed++
			}
			s.sendJobs(t.Context(), &d, svc, q)
			if len(svc.requests) != 1 {
				t.Fatalf("sent %d requests, want one cancellation", len(svc.requests))
			}
			if req := <-svc.requests; req.Deadline != 13 || len(req.Tx) != 0 {
				t.Fatal("expected cancellation through H13", req)
			}
			if missed != tc.missed {
				t.Fatalf("reported %d missed deadlines, want %d", missed, tc.missed)
			}
		})
	}
}

func TestRepeatedCancelBeforeMonitorRefresh(t *testing.T) {
	h := &monitorRPC{}
	h.head.Store(10)
	svc := cancelRecorder{make(chan Request, 3)}
	server := testRPC(t, h)
	d := Publisher{chain: ethclient.NewClient(rpc.DialInProc(server))}
	defer d.chain.Close()
	d.head.Store(10)
	d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	s := &slotWorker{stream: NewStream(31337, common.Address{}, 0), cancels: make(chan quoteJob, 1)}
	q := make(chan quoteJob)
	done := make(chan struct{})
	ctx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	d.cfg.OnError = func(_ uint8, e error) { t.Error(e) }
	go func() { defer close(done); s.sendJobs(ctx, &d, svc, q) }()
	cancel := func() {
		j, err := d.prepare(s, marketEvent{received: time.Now(), Cancel: true})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case s.cancels <- j:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	cancel()
	var first Request
	select {
	case first = <-svc.requests:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	h.head.Store(11)
	cancel()
	cancel()
	close(q)
	<-done
	if len(svc.requests) != 1 {
		t.Fatalf("wanted one extension, got %d", len(svc.requests))
	}
	second := <-svc.requests
	if first.Deadline != 12 || second.Deadline != 13 || second.Seq <= first.Seq || second.UUID != first.UUID || len(second.Tx) != 0 {
		t.Fatal(first, second)
	}
}

type cancelHeadOutage struct {
	failed chan struct{}
	calls  atomic.Int32
}

func (h *cancelHeadOutage) BlockNumber() (hexutil.Uint64, error) {
	switch h.calls.Add(1) {
	case 1:
		return 10, nil
	case 2:
		close(h.failed)
		return 0, errors.New("temporary head outage")
	default:
		return 14, nil
	}
}

func TestRepeatedCancelHeadOutagePreservesDeadline(t *testing.T) {
	h := &cancelHeadOutage{failed: make(chan struct{})}
	svc := cancelRecorder{make(chan Request, 3)}
	srv := testRPC(t, h)
	d := Publisher{chain: ethclient.NewClient(rpc.DialInProc(srv))}
	defer d.chain.Close()
	d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	s := &slotWorker{stream: NewStream(31337, common.Address{}, 0), cancels: make(chan quoteJob, 1)}
	q := make(chan quoteJob)
	reported := make(chan error, 2)
	done := make(chan struct{})
	ctx, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	d.cfg.OnError = func(_ uint8, e error) { reported <- e }
	go func() { defer close(done); s.sendJobs(ctx, &d, svc, q) }()
	for _, head := range []uint64{10, 11} {
		d.head.Store(head)
		j, err := d.prepare(s, marketEvent{received: time.Now(), Cancel: true})
		if err != nil || j.window.Deadline != head+2 {
			t.Fatal(j, err)
		}
		s.cancels <- j
		if head == 10 {
			select {
			case req := <-svc.requests:
				if req.Deadline != 12 {
					t.Fatal(req)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	select {
	case <-h.failed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	d.head.Store(14)
	select {
	case err := <-reported:
		if !errors.Is(err, errCancelExpired) {
			t.Fatal(err)
		}
	case req := <-svc.requests:
		t.Fatal("expired cancel extended", req)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	close(q)
	<-done
	if len(svc.requests) != 0 || len(reported) != 0 {
		t.Fatal("unexpected cancel or error")
	}
}

type staleCancelHead struct {
	retryHead hexutil.Uint64
	calls     atomic.Int32
	retried   chan struct{}
}

func (h *staleCancelHead) BlockNumber() (hexutil.Uint64, error) {
	switch h.calls.Add(1) {
	case 1:
		return 10, nil
	case 3:
		if h.retryHead == 0 {
			close(h.retried)
		}
		return 0, errors.New("temporary head outage")
	case 4:
		if h.retryHead != 0 {
			close(h.retried)
		}
		return h.retryHead, nil
	}
	return 11, nil
}

func TestThirdCancelDoesNotShortenConfirmedBarrier(t *testing.T) {
	for _, h := range []hexutil.Uint64{0, 11, 13, 14} {
		testThirdCancel(t, h, false)
	}
	// EOF while an actual H14 extension is unconfirmed must still fail.
	testThirdCancel(t, 0, true)
}

func testThirdCancel(t *testing.T, retryHead hexutil.Uint64, extend bool) {
	h := &staleCancelHead{retryHead: retryHead, retried: make(chan struct{})}
	svc := cancelRecorder{make(chan Request, 4)}
	srv := testRPC(t, h)
	d := Publisher{chain: ethclient.NewClient(rpc.DialInProc(srv))}
	defer d.chain.Close()
	d.head.Store(10)
	d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	s := &slotWorker{stream: NewStream(31337, common.Address{}, 0), cancels: make(chan quoteJob, 1)}
	q := make(chan quoteJob)
	done := make(chan struct{})
	ctx, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	var reports []error
	d.cfg.OnError = func(_ uint8, e error) { reports = append(reports, e) }
	go func() {
		defer close(done)
		s.sendJobs(ctx, &d, svc, q)
	}()
	for _, want := range []uint64{12, 13, 0} {
		if want == 0 && extend {
			d.head.Store(12)
		}
		j, err := d.prepare(s, marketEvent{received: time.Now(), Cancel: true})
		if err != nil || j.window.Deadline != d.head.Load()+2 {
			t.Fatal(j, err)
		}
		s.cancels <- j
		if want > 0 {
			select {
			case req := <-svc.requests:
				if req.Deadline != want {
					t.Fatal(req)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	select {
	case <-h.retried:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	close(q)
	<-done
	// Even if the cached height looks covered, EOF before the
	// authoritative read cannot confirm the user's new request.
	if extend || retryHead == 0 {
		if len(reports) != 1 || reports[0].Error() != "stopped with unconfirmed cancellation" {
			t.Fatal(reports)
		}
	} else if retryHead >= 13 {
		if len(reports) != 1 || !errors.Is(reports[0], errCancelExpired) {
			t.Fatal(reports)
		}
	} else if len(reports) != 0 {
		t.Fatal(reports)
	}
	if len(svc.requests) > 0 {
		t.Fatal("redundant or shorter cancellation", <-svc.requests)
	}
}

type onceUnavailable struct{ calls atomic.Int32 }

func (h *onceUnavailable) BlockNumber() (hexutil.Uint64, error) {
	if h.calls.Add(1) == 1 {
		return 0, errors.New("offline")
	}
	return 11, nil
}

// A failed head read leaves the H9 cancel unsent. Its H11 deadline has
// already been missed when the next user cancellation is admitted at H11.
func TestUnsentCancellationOvertakenAtDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := rejectFirstCancel{got: make(chan uint64, 2), accepted: 11, after: func() {}}
		srv := testRPC(t, new(onceUnavailable))
		client := rpc.DialInProc(srv)
		defer client.Close()
		d := Publisher{chain: ethclient.NewClient(client)}
		d.cfg.Schedule = Schedule{IntervalMS: 450, ValidBlocks: 2}
		s := &slotWorker{stream: NewStream(31337, common.Address{}, 0), cancels: make(chan quoteJob, 1)}
		q := make(chan quoteJob)
		var reports []error
		done := make(chan struct{})
		d.cfg.OnError = func(_ uint8, e error) { reports = append(reports, e) }
		go func() {
			defer close(done)
			s.sendJobs(t.Context(), &d, svc, q)
		}()
		for _, head := range []uint64{9, 11} {
			d.head.Store(head)
			j, err := d.prepare(s, marketEvent{received: time.Now(), Cancel: true})
			if err != nil {
				t.Fatal(err)
			}
			s.cancels <- j
			synctest.Wait()
		}
		close(q)
		<-done
		if len(svc.got) != 1 || <-svc.got != 13 || len(reports) != 1 || !errors.Is(reports[0], errCancelExpired) {
			t.Fatal("expected one successful extension and one missed deadline", reports)
		}
	})
}

func TestCancelFirstHeadFailureBeforeAnchor(t *testing.T) {
	svc := cancelRecorder{make(chan Request, 3)}
	srv := testRPC(t, nil)
	rpcClient := rpc.DialInProc(srv)
	defer rpcClient.Close()
	d := Publisher{chain: ethclient.NewClient(rpcClient)}
	d.head.Store(10)
	d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	for _, covered := range []uint64{0, 12} {
		slot := &slotWorker{stream: NewStream(31337, common.Address{}, 0)}
		j, err := d.prepare(slot, marketEvent{received: time.Now(), Cancel: true})
		if err != nil {
			t.Fatal(err)
		}
		j.coveredUntil = covered
		if err := srv.RegisterName("eth", new(onceUnavailable)); err != nil {
			t.Fatal(err)
		}
		if e := d.submit(t.Context(), svc, slot, &j); e == nil {
			t.Fatal("expected failure")
		}
		if e := d.submit(t.Context(), svc, slot, &j); e != nil {
			t.Fatal(e)
		}
		select {
		case q := <-svc.requests:
			if q.Deadline != 13 {
				t.Error("expected 13 got", q.Deadline)
			}
		default:
			t.Error("no request for extension", covered)
		}
	}
}

func TestCancelFirstHeadRetryWithoutAcceptanceHeight(t *testing.T) {
	h := new(onceUnavailable)

	svc := cancelRecorder{make(chan Request, 3)}
	server := testRPC(t, h)
	d := Publisher{chain: ethclient.NewClient(rpc.DialInProc(server))}
	defer d.chain.Close()
	d.head.Store(10)
	d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	s := &slotWorker{stream: NewStream(31337, common.Address{}, 0), cancels: make(chan quoteJob, 1)}
	q := make(chan quoteJob)
	done := make(chan struct{})
	ctx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	d.cfg.OnError = func(_ uint8, e error) { t.Error(e) }
	go func() { defer close(done); s.sendJobs(ctx, &d, svc, q) }()
	cancel := func() {
		j, err := d.prepare(s, marketEvent{received: time.Now(), Cancel: true})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case s.cancels <- j:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	cancel()
	var first Request
	select {
	case first = <-svc.requests:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if first.Deadline != 13 {
		t.Fatal(first)
	}
	close(q)
	<-done
	if len(svc.requests) != 0 {
		t.Fatal("extra requests")
	}
}

func TestCancelEOFWhileRefreshingConfirmedDeadline(t *testing.T) {
	t.Run("immediate EOF", func(t *testing.T) { checkCancelEOF(t, false) })
	t.Run("expiry before EOF", func(t *testing.T) { checkCancelEOF(t, true) })
}

func checkCancelEOF(t *testing.T, advance bool) {
	h := &cancelHeadOutage{failed: make(chan struct{})}
	svc := cancelRecorder{make(chan Request, 3)}
	srv := testRPC(t, h)
	d := Publisher{chain: ethclient.NewClient(rpc.DialInProc(srv))}
	defer d.chain.Close()
	d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	s := &slotWorker{stream: NewStream(31337, common.Address{}, 0), cancels: make(chan quoteJob, 1)}
	q := make(chan quoteJob)
	reported := make(chan error, 2)
	done := make(chan struct{})
	ctx, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	d.cfg.OnError = func(_ uint8, e error) { reported <- e }
	go func() { defer close(done); s.sendJobs(ctx, &d, svc, q) }()
	for idx, head := range []uint64{10, 10} {
		d.head.Store(head)
		j, err := d.prepare(s, marketEvent{received: time.Now(), Cancel: true})
		if err != nil || j.window.Deadline != head+2 {
			t.Fatal(j, err)
		}
		s.cancels <- j
		if idx == 0 {
			select {
			case req := <-svc.requests:
				if req.Deadline != 12 {
					t.Fatal(req)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	select {
	case <-h.failed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if advance {
		d.head.Store(12)
		select {
		case e := <-reported:
			if !errors.Is(e, errCancelExpired) {
				t.Fatal(e)
			}
		case <-ctx.Done():
			t.Fatal("unconfirmed cancellation silently expired")
		}
	}
	close(q)
	<-done
	if advance {
		if len(reported) > 0 {
			t.Fatal("duplicate expiry")
		}
		return
	}
	if len(reported) != 1 || !strings.Contains((<-reported).Error(), "unconfirmed cancellation") {
		t.Fatal("second cancel head failed, confirmed=12, EOF neither reports nor retries")
	}
}

// A missing ACK and an unsent refresh can describe the same deadline.
// Both a failed RPC and the next price may reveal its expiration.
func TestRefreshFailureDoesNotReportSameDeadlineTwice(t *testing.T) {
	for _, price := range []bool{false, true} {
		var c cancelState
		s := &slotWorker{id: 3}
		var reports []error
		report := func(_ uint8, err error) { reports = append(reports, err) }
		first := quoteJob{revision: 1, head: 10, window: Window{Deadline: 12}}
		c.replace(first)
		c.settle(s, 10, context.DeadlineExceeded, report)
		c.replace(quoteJob{revision: 2, head: 10, window: Window{Deadline: 12}, refreshDeadline: true})
		if price {
			c.settle(s, 11, context.DeadlineExceeded, report)
			c.expire(12, s, c.retry != nil, report)
		} else {
			c.settle(s, 12, context.DeadlineExceeded, report)
		}
		if len(reports) != 1 || !errors.Is(reports[0], errCancelExpired) || c.retry != nil || len(c.outstanding) != 0 {
			t.Errorf("price=%v expiry reports=%v pending=%v outstanding=%v", price, reports, c.retry != nil, c.outstanding)
		}
	}
}

// A price from a discarded branch must not extend a new cancellation.
func TestFirstCancelAfterRollback(t *testing.T) {
	h := new(monitorRPC)
	h.head.Store(10)
	recorder := cancelRecorder{make(chan Request, 1)}
	srv := testRPC(t, h)
	c := rpc.DialInProc(srv)
	defer c.Close()
	d := Publisher{chain: ethclient.NewClient(c)}
	d.head.Store(10)
	d.cfg.Schedule = Schedule{IntervalMS: 450, ValidBlocks: 2}
	s := &slotWorker{validHead: 11, stream: NewStream(97, common.Address{1}, 0)}
	j, err := d.prepare(s, marketEvent{Cancel: true, received: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	if err = d.submit(t.Context(), recorder, s, &j); err != nil {
		t.Fatal(err)
	}
	select {
	case req := <-recorder.requests:
		if req.Deadline != 12 || len(req.Tx) != 0 {
			t.Fatalf("expected cancel through H12, got %+v", req)
		}
	default:
		t.Fatal("missing cancellation")
	}
}
