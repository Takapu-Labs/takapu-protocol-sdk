package oracle

import (
	"bytes"
	"context"
	"errors"
	"math/big"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/maker"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/transport"
	pb "github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/types"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"
)

// Each request claims the socket before cutoff. The matching ACK remains
// valid even when the buffered cutoff or input lifetime has elapsed.
func TestMarketstreamAckAfterWriteCutoff(t *testing.T) {
	cases := []struct {
		budgetUS int
		outcome  pb.OracleAck_Outcome
		reason   string
	}{
		{98960, pb.OracleAck_RELAYER_ACCEPTED, ""},
		{91059, pb.OracleAck_RELAYER_ACCEPTED, ""},
		{62696, pb.OracleAck_RELAYER_ACCEPTED, ""},
		{98000, pb.OracleAck_RELAYER_ACCEPTED, ""},
		{98000, pb.OracleAck_LOCAL_REJECTED, "invalid deadline"},
		{98000, pb.OracleAck_RELAYER_REJECTED, "price deviation"},
	}
	m := makerTestClient(t, func(ws *websocket.Conn, env *pb.MakerEnvelope) {
		q := env.GetOracleUpdate()
		if q == nil {
			return
		}
		time.Sleep(130 * time.Millisecond)
		tc := cases[q.SlotId]
		a := &pb.OracleAck{RequestId: q.RequestId, Outcome: tc.outcome, Reason: tc.reason}
		buf, _ := proto.Marshal(&pb.MakerEnvelope{Type: pb.MakerMessageType_MAKER_MESSAGE_TYPE_ORACLE_ACK, Payload: &pb.MakerEnvelope_OracleAck{OracleAck: a}})
		if err := ws.WriteMessage(websocket.BinaryMessage, buf); err != nil {
			t.Error(err)
		}
	})
	d := Publisher{cfg: Config{ChainID: 97, Maker: common.Address{1}}}
	for i, tc := range cases {
		start := time.Now()
		s := &slotWorker{id: uint8(i), stream: NewStream(97, d.cfg.Maker, uint8(i))}
		j := quoteJob{marketEvent: marketEvent{received: start}, revision: 1, head: 10, word: big.NewInt(1), generation: m.Status().Generation, window: Window{Deadline: 12, CutoffMS: uint64(start.Add(time.Duration(tc.budgetUS) * time.Microsecond).UnixMilli())}}
		if i == 3 {
			j.received = start.Add(-890 * time.Millisecond)
		}
		s.latestInput, s.validHead = j, j.head
		_, err := d.publish(t.Context(), transport.ViaMarketstream(m), s, &j, payerResult{tx: types.NewTx(&types.LegacyTx{Data: []byte{1}}), started: start})
		if s.uncertain || !j.window.Closed(time.Now()) {
			t.Fatalf("budget=%d uncertain=%v err=%v", tc.budgetUS, s.uncertain, err)
		}
		if tc.outcome == pb.OracleAck_RELAYER_ACCEPTED {
			if err != nil || s.submitted.cutoff != j.window.CutoffMS {
				t.Fatal("lost matching ACK", err)
			}
		} else if err == nil || !s.invalid(j) || s.deferUnsent(j, err) || s.deferUnsent(j, nil) {
			t.Fatalf("%s: rejected price eligible for replay: %v", tc.outcome, err)
		}
	}
}

func TestPendingAckYieldsToValidatedSuccessor(t *testing.T) {
	for _, when := range []int{0, 20, 120} {
		synctest.Test(t, func(t *testing.T) {
			ctx, abort := context.WithCancel(t.Context())
			defer abort()
			s := &slotWorker{interrupt: abort}
			start := time.Now()
			if when == 0 {
				s.markReady(2)
			}
			stop := s.watchSuccessor(1, start.Add(100*time.Millisecond))
			if when > 0 {
				time.Sleep(time.Duration(when) * time.Millisecond)
				if ctx.Err() != nil {
					t.Fatal("extended wait interrupted without successor")
				}
				s.markReady(2)
			}
			<-ctx.Done()
			stop()
			if got := time.Since(start); got != time.Duration(max(100, when))*time.Millisecond || !errors.Is(ctx.Err(), context.Canceled) {
				t.Fatal(got, ctx.Err())
			}
			if s.yieldAck != nil {
				t.Fatal("listener remained after reply")
			}
		})
	}
}

// A successful reply disarms the old timer even if a replacement is ready.
func TestSettledAckCannotInterruptSuccessor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, abort := context.WithCancel(t.Context())
		defer abort()
		s := &slotWorker{interrupt: abort}
		stop := s.watchSuccessor(1, time.Now().Add(10*time.Millisecond))
		s.markReady(2)
		stop()
		time.Sleep(time.Second)
		if ctx.Err() != nil {
			t.Fatal("settled ACK timer fired")
		}
	})
}

func samplingStream(t *testing.T) (*Publisher, *slotWorker, func(uint32) quoteJob) {
	t.Helper()
	h := new(latePayerRPC)
	d := latePayerDemo(t, 1, h)
	h.head.Store(11)
	d.head.Store(11)
	d.pool.Reconcile(t.Context(), d.chain, 11)
	d.cfg.Schedule.EpochMS = time.Now().UnixMilli()
	s := &slotWorker{stream: NewStream(31337, h.address, 0)}
	return d, s, func(tick uint32) quoteJob {
		t.Helper()
		j, err := d.prepare(s, marketEvent{received: time.Now(), Ticks: map[uint32]uint32{1: tick}})
		if err != nil {
			t.Fatal(err)
		}
		s.markReady(j.revision)
		return j
	}
}

// The writer has taken A when a validated B reaches its queue. Signing
// samples B. Draining the queued copy must not repeat the rejected request.
func TestExplicitRejectionCannotRearmPrice(t *testing.T) {
	for _, cross := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			d, s, prepare := samplingStream(t)
			api := &busyRelayer{make(chan Request, 3)}
			first, latest := prepare(3000), prepare(3001)
			q := make(chan quoteJob, 1)
			q <- latest
			close(q)
			var reports []error
			d.cfg.OnError = func(_ uint8, err error) { reports = append(reports, err) }
			s.sendPrice(t.Context(), d, api, first)
			if cross {
				time.Sleep(time.Until(time.UnixMilli(int64(latest.window.CutoffMS))))
			}
			s.sendJobs(t.Context(), d, api, q)
			if len(reports) != 1 || reports[0].Error() != "relayer busy, retry" || len(api.got) != 1 || s.submitted != (submission{}) {
				t.Fatalf("cross=%t reports=%v sent=%d submitted=%+v", cross, reports, len(api.got), s.submitted)
			}
			if !bytes.Contains((<-api.got).Tx, common.BigToHash(latest.word).Bytes()) {
				t.Fatal("did not submit the latest sample")
			}
			next := prepare(3002)
			if req := drainFinalPrice(t, d, s, next); !bytes.Contains(req.Tx, common.BigToHash(next.word).Bytes()) || s.submitted.revision != next.revision {
				t.Fatal("a rejected sample blocked the next price")
			}
		})
	}
}

func TestOnlyUnsentPriceCanCarry(t *testing.T) {
	m := makerTestClient(t, func(*websocket.Conn, *pb.MakerEnvelope) { t.Error("late price reached the peer") })
	d := Publisher{cfg: Config{ChainID: 97, Maker: common.Address{1}}}
	j := quoteJob{marketEvent: marketEvent{received: time.Now()}, revision: 1, head: 1, word: big.NewInt(1), generation: m.Status().Generation, window: Window{Deadline: 3}}
	s := &slotWorker{latestInput: j, stream: NewStream(97, d.cfg.Maker, 0)}
	_, err := d.publish(t.Context(), transport.ViaMarketstream(m), s, &j, payerResult{tx: types.NewTx(&types.LegacyTx{Data: []byte{1}})})
	var failure *maker.PublishError
	if !errors.As(err, &failure) || failure.Outcome != maker.NotSent || s.uncertain || !s.deferUnsent(j, err) {
		t.Fatal("unsent input lost", err)
	}
	s.remember(j)
	if s.deferUnsent(j, context.DeadlineExceeded) {
		t.Fatal("delivered input replayed")
	}
}

// A matching response remains authoritative when the monitor reaches the
// final block after the socket was claimed.
func TestExpiryAfterClaimPreservesACK(t *testing.T) {
	d := Publisher{cfg: Config{ChainID: 97, Maker: common.Address{1}}}
	d.head.Store(11)
	m := makerTestClient(t, func(ws *websocket.Conn, env *pb.MakerEnvelope) {
		q := env.GetOracleUpdate()
		if q == nil {
			return
		}
		d.head.Store(q.MaxBlockNumber)
		ack := &pb.OracleAck{RequestId: q.RequestId, Outcome: pb.OracleAck_RELAYER_ACCEPTED, MaxBlockNumber: q.MaxBlockNumber, AcceptedBlockNumber: 11}
		data, _ := proto.Marshal(&pb.MakerEnvelope{Type: pb.MakerMessageType_MAKER_MESSAGE_TYPE_ORACLE_ACK, Payload: &pb.MakerEnvelope_OracleAck{OracleAck: ack}})
		if err := ws.WriteMessage(websocket.BinaryMessage, data); err != nil {
			t.Error(err)
		}
	})
	s := &slotWorker{stream: NewStream(97, d.cfg.Maker, 0)}
	j := quoteJob{head: 10, marketEvent: marketEvent{received: time.Now()}, word: big.NewInt(1), generation: m.Status().Generation, window: Window{Deadline: 12, CutoffMS: uint64(time.Now().Add(time.Second).UnixMilli())}}
	_, err := d.publish(t.Context(), transport.ViaMarketstream(m), s, &j, payerResult{tx: types.NewTx(&types.LegacyTx{Data: []byte{1}}), verifiedHead: 11, started: j.received})
	if err != nil || s.uncertain || s.submitted.cutoff != j.window.CutoffMS || d.head.Load() != 12 {
		t.Fatal("lost ACK after claim", err, s.submitted, s.uncertain)
	}
}

// The tracing hook can recycle its message only after the outcome is fixed.
func TestTraceCannotChangeUnknownDelivery(t *testing.T) {
	m := makerTestClient(t, func(ws *websocket.Conn, env *pb.MakerEnvelope) {
		q := env.GetOracleUpdate()
		if q == nil {
			return
		}
		a := &pb.OracleAck{RequestId: q.RequestId, Outcome: pb.OracleAck_RESULT_UNKNOWN}
		buf, _ := proto.Marshal(&pb.MakerEnvelope{Type: pb.MakerMessageType_MAKER_MESSAGE_TYPE_ORACLE_ACK, Payload: &pb.MakerEnvelope_OracleAck{OracleAck: a}})
		if err := ws.WriteMessage(websocket.BinaryMessage, buf); err != nil {
			t.Error(err)
		}
	})
	addr := common.Address{1}
	req := NewStream(97, addr, 0).Next([]byte{1}, 12)
	traced := false
	msg := transport.Message{ChainID: 97, Maker: addr, Generation: m.Status().Generation, Request: req, Trace: func(_ maker.OracleTiming, a *pb.OracleAck, _ error) {
		traced = a.GetOutcome() == pb.OracleAck_RESULT_UNKNOWN
		if a != nil {
			a.Reset()
		}
	}}
	_, unknown, err := transport.ViaMarketstream(m).Send(t.Context(), msg)
	if !traced || !unknown || err == nil {
		t.Fatalf("traced=%v unknown=%v err=%v", traced, unknown, err)
	}
}

func TestStaleSeqRequiresPriorNonStaleReply(t *testing.T) {
	d := new(Publisher)
	stale := transport.Reply{Error: "stale seq"}
	s := new(slotWorker)
	if err := d.applyReply(s, &quoteJob{}, Request{}, stale); err == nil || !s.halted {
		t.Fatal("first stale response must stop the writer")
	}
	s = new(slotWorker)
	for range 2 {
		if err := d.applyReply(s, &quoteJob{}, Request{}, transport.Reply{}); err != nil {
			t.Fatal(err)
		}
		if err := d.applyReply(s, &quoteJob{}, Request{}, stale); err == nil || s.halted {
			t.Fatal("one stale response after acceptance should only reject the request")
		}
	}
	if err := d.applyReply(s, &quoteJob{}, Request{}, stale); err == nil || !s.halted {
		t.Fatal("consecutive stale responses must stop the writer")
	}
}

type barrierReply struct {
	reply transport.Reply
}

func (b *barrierReply) Send(context.Context, transport.Message) (transport.Reply, bool, error) {
	return b.reply, false, nil
}

func TestCancellationDeliveryDeadline(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		ack, want    uint64
	}{
		{"extended", "", 16, 16}, {"existing", "uuid has been canceled", 16, 16}, {"short", "", 11, 12},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out Delivery
			d := Publisher{cfg: Config{OnDelivery: func(v Delivery) { out = v }}}
			s := &slotWorker{stream: NewStream(1, common.Address{1}, 0)}
			j := quoteJob{marketEvent: marketEvent{Cancel: true}, window: Window{Deadline: 12}}
			route := &barrierReply{reply: transport.Reply{Deadline: tc.ack, AcceptedHead: 10, Error: tc.reason}}
			_, err := d.publish(t.Context(), route, s, &j, payerResult{})
			if (err != nil) != (tc.ack < 12) || (out.Err != nil) != (err != nil) || !out.Cancel || out.Deadline != tc.want || j.window.Deadline != tc.want {
				t.Fatal(err, out, j.window)
			}
		})
	}
}
