package oracle

import (
	"context"
	"errors"
	"math"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/frame"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/maker"
	pb "github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/types"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"
)

// Reconnect after the peer has actually decoded a prefix of the batch.
type interruptedPublisher struct {
	*maker.Maker
	prefix <-chan struct{}
}

func (w interruptedPublisher) PublishTicksAtGeneration(ctx context.Context, spec frame.FrameSpec, signer frame.Signer, generation uint64) error {
	if err := w.Maker.PublishTicksAtGeneration(ctx, spec, signer, generation); err != nil {
		return err
	}
	if spec.Pair.PairID == 3 {
		select {
		case <-w.prefix:
			return w.Reconnect(ctx)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

type receivedFrame struct {
	frame.Header
	bidQty, askQty uint32
}

func makerTestURL(t *testing.T, receive func(*websocket.Conn, *pb.MakerEnvelope)) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		ack, _ := proto.Marshal(&pb.MakerEnvelope{Type: pb.MakerMessageType_MAKER_MESSAGE_TYPE_CONNECTION_ACK, Payload: &pb.MakerEnvelope_ConnectionAck{ConnectionAck: &pb.ConnectionAck{Success: true, Identity: "maker"}}})
		if ws.WriteMessage(websocket.BinaryMessage, ack) != nil {
			return
		}
		for {
			_, data, err := ws.ReadMessage()
			if err != nil {
				return
			}
			var msg pb.MakerEnvelope
			if proto.Unmarshal(data, &msg) != nil {
				t.Error("unexpected message")
				return
			}
			receive(ws, &msg)
		}
	}))
	t.Cleanup(server.Close)
	return "ws" + strings.TrimPrefix(server.URL, "http")
}

func makerTestClient(t *testing.T, receive func(*websocket.Conn, *pb.MakerEnvelope)) *maker.Maker {
	t.Helper()
	m, err := maker.Dial(t.Context(), maker.MakerConfig{Connection: maker.ConnectionConfig{URL: makerTestURL(t, receive), APIKey: "local"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Close() })
	return m
}

func frameTestClient(t *testing.T) (*maker.Maker, chan receivedFrame, chan struct{}) {
	received := make(chan receivedFrame, 16)
	prefix := make(chan struct{}, 1)
	m := makerTestClient(t, func(_ *websocket.Conn, msg *pb.MakerEnvelope) {
		f := msg.GetFramePush().GetFrame()
		if f == nil {
			t.Error("expected a Frame")
			return
		}
		h := frame.DecodeHeader(frame.CompactFrame{Header: [32]byte(f.Header)})
		bids, bidErr := frame.DecodeLevels([32]byte(f.BidLevels))
		asks, askErr := frame.DecodeLevels([32]byte(f.AskLevels))
		if bidErr != nil || askErr != nil || len(bids) != 1 || len(asks) != 1 {
			t.Error("expected a single bid and ask", bids, asks, bidErr, askErr)
			return
		}
		received <- receivedFrame{h, bids[0].QtyLots, asks[0].QtyLots}
		if h.PairID == 3 {
			prefix <- struct{}{}
		}
	})
	return m, received, prefix
}

func frameTestDemo(t *testing.T, ids [8]uint32) *Publisher {
	t.Helper()
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	d := &Publisher{
		cfg:    Config{ChainID: 1, Protocol: common.Address{1}, Maker: common.Address{2}, Signer: signer{key}, FramePairs: map[uint32]frame.Pair{}},
		layout: Layout{0: ids},
	}
	d.cfg.Depth = func(_, _, qty uint32) ([]frame.Level, []frame.Level) { l := []frame.Level{{QtyLots: qty}}; return l, l }
	for _, id := range ids {
		if id != 0 {
			d.cfg.FramePairs[id] = frame.Pair{PairID: id, BaseToken: common.Address{3}, QuoteToken: common.Address{4}, PriceTickSize: big.NewInt(1e18), LotSize: big.NewInt(1)}
		}
	}
	h := new(monitorRPC)
	h.head.Store(10)
	d.chain = testChain(t, h)
	d.head.Store(10)
	d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	return d
}

func establishedFrameSlot(t *testing.T, m *maker.Maker) (*Publisher, *slotWorker, marketEvent) {
	t.Helper()
	d := frameTestDemo(t, [8]uint32{1, 2, 3, 4, 5, 6, 7, 8})
	s := &slotWorker{major: 100, qty: 1, frameGeneration: m.Status().Generation}
	s.started.Store(true)
	e := marketEvent{received: time.Now(), Qty: 2, Ticks: map[uint32]uint32{}}
	for _, id := range d.layout[0] {
		e.Ticks[id] = 3000 + id
	}
	return d, s, e
}

func TestPartialFrameReconnect(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	m, received, prefix := frameTestClient(t)
	d, s, e := establishedFrameSlot(t, m)
	s.qty, e.Qty = 100, 1
	keys, err := DerivePayers(strings.Repeat("abandon ", 11)+"about", 1, 31337)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := NewGasPool(keys, common.Address{}, big.NewInt(1))
	if err != nil {
		t.Fatal(err)
	}
	if status := pool.Reconcile(t.Context(), d.chain, 10)[0]; status.State != "ready" {
		t.Fatal(status)
	}

	d.pool = pool
	d.cfg.Schedule = Schedule{IntervalMS: 450, EpochMS: time.Now().UnixMilli(), CutoffMS: 350, ValidBlocks: 2}
	old, err := d.prepare(s, marketEvent{received: time.Now(), Ticks: e.Ticks})
	if err != nil {
		t.Fatal(err)
	}
	s.readyRevision.Store(old.revision)
	e.received = time.Now()
	if _, err = d.prepare(s, e); err != nil {
		t.Fatal(err)
	}
	if _, err = d.pushFrames(ctx, interruptedPublisher{m, prefix}, s, e, 10, 1); err == nil || !s.frameIncomplete || m.Status().Generation != 2 {
		t.Fatal("partial batch not interrupted", err)
	}
	l, err := d.lease(ctx, s, old)
	if err != nil {
		t.Fatal(err)
	}
	if l != nil {
		t.Error("old quote still gets lease during partial frame: invalid=", s.invalid(old), "generation", m.Status().Generation, "old generation", s.frameGeneration)
		l.Finish(common.Hash{}, 0)
	}
	// An invalid replacement must leave the partial batch's target intact.
	e.Qty = frame.MaxTick + 1
	if _, err := d.prepare(s, e); err != errFrameQty {
		t.Fatal("expected quantity rejection", err)
	}
	e.Qty = 0
	for id := range e.Ticks {
		e.Ticks[id]++
	}
	if first, err := d.pushFrames(ctx, m, s, e, 11, 2); err != nil || first || s.frameIncomplete || s.frameGeneration != 2 {
		t.Fatal("incomplete recovery", err)
	}
	for i := range 11 {
		select {
		case h := <-received:
			id, major, block := uint32(i+1), uint32(100), uint32(10)
			if i >= 3 {
				id -= 3
				major++
				block++
			}
			if h.PairID != id || h.MajorVersion != major || h.SignedBlock != block || h.BaseTick != 3000+id+block-10 {
				t.Fatal(i, h)
			}
			if h.bidQty != 1 || h.askQty != 1 {
				t.Fatalf("pair %d major %d lost depth reduction: bid=%d ask=%d", id, major, h.bidQty, h.askQty)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func TestStreamRejectsInvalidDefaultQuantity(t *testing.T) {
	d := frameTestDemo(t, [8]uint32{1})
	d.cfg.Qty = frame.MaxTick + 1
	if err := d.validateStream(); err != errFrameQty {
		t.Fatal("expected quantity rejection before connecting", err)
	}
}

func TestFirstFrameNeedsDepthBeforeReservingVersion(t *testing.T) {
	m, received, _ := frameTestClient(t)
	s := &slotWorker{session: m, major: math.MaxUint32}
	j, reports := queuedFramePrice(t, s, frameUpdate(3000, 0, false), frameUpdate(3001, 5, false), frameUpdate(3002, 0, false))
	if j.revision != 3 || len(reports) != 1 {
		t.Fatalf("expected one missing-depth error followed by a price, got revision=%d errors=%v", j.revision, reports)
	}
	select {
	case h := <-received:
		if h.MajorVersion != math.MaxUint32 || h.BaseTick != 3001 || h.bidQty != 5 || h.askQty != 5 {
			t.Fatal("invalid initial Frame", h)
		}
	case <-time.After(time.Second):
		t.Fatal("missing initial Frame")
	}
}

func TestFrameMajorLimit(t *testing.T) {
	for _, partial := range []bool{false, true} {
		ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
		m, received, prefix := frameTestClient(t)
		d, s, e := establishedFrameSlot(t, m)
		s.session, s.major, e.Qty = m, math.MaxUint32, frame.MaxTick
		var w framePublisher = m
		want := 8
		if partial {
			w, want = interruptedPublisher{m, prefix}, 3
		}
		_, err := d.pushFrames(ctx, w, s, e, 10, m.Status().Generation)
		if (err != nil) != partial {
			t.Fatalf("partial=%t final batch: %v", partial, err)
		}
		for i := range want {
			select {
			case f := <-received:
				if f.MajorVersion != math.MaxUint32 || f.PairID != uint32(i+1) || f.bidQty != frame.MaxTick || f.askQty != frame.MaxTick {
					t.Fatal("wrong final Frame", f)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		// Completed depth remains usable until another batch is required.
		for i, qty := range []uint32{0, 1, 0} {
			e.Qty, e.received = qty, time.Now()
			j, err := d.prepare(s, e)
			if err != nil {
				t.Fatal(err)
			}
			ready, err := d.bindPrice(ctx, s, &j, 10)
			wantPrice := !partial && i == 0
			if ready != wantPrice || (err == nil) != wantPrice {
				t.Fatalf("partial=%t input=%d ready=%t err=%v", partial, i, ready, err)
			}
		}
		stop()
	}
}

func TestReconnectDropsQueuedFrameAndPrice(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	m, _, _ := frameTestClient(t)
	d, s, e := establishedFrameSlot(t, m)
	s.session = m
	e.received = time.Now()
	for _, kind := range []string{"Qty", "Frame", "price"} {
		e.Frame = kind == "Frame"
		if kind != "Qty" {
			e.Qty = 0
		}
		e.received = time.Now()
		j, err := d.prepare(s, e)
		if err != nil {
			t.Fatal(err)
		}
		q := make(chan []quoteJob, 1)
		q <- []quoteJob{j}
		close(q)
		if err := m.Reconnect(ctx); err != nil {
			t.Fatal(err)
		}
		out := make(chan quoteJob, 1)
		s.queue = q
		d.cfg.OnError = func(_ uint8, err error) { t.Error(err) }
		s.prepareJobs(ctx, d, out)
		if next, ok := <-out; ok || s.major != 100 || s.qty != 1 {
			t.Fatalf("%s old generation %d reused on %d", kind, j.generation, next.generation)
		}
	}
}

func frameUpdate(tick, qty uint32, refresh bool) SlotUpdate {
	return SlotUpdate{Ticks: map[uint32]uint32{1: tick}, Qty: qty, Frame: refresh}
}

// Feed the initial Frame and later prices before the slot worker runs.
func TestQueuedFirstFrameAndPrice(t *testing.T) {
	t.Run("prices", func(t *testing.T) {
		checkQueuedFirstFrame(t, 0, frameUpdate(3001, 0, false), frameUpdate(3002, 0, false))
	})
	t.Run("qty", func(t *testing.T) { checkQueuedFirstFrame(t, 2, frameUpdate(3002, 2, false)) })
	t.Run("renew", func(t *testing.T) { checkQueuedFirstFrame(t, 1, frameUpdate(3002, 0, true)) })
}

func queuedFramePrice(t *testing.T, s *slotWorker, updates ...SlotUpdate) (quoteJob, []error) {
	t.Helper()
	d := frameTestDemo(t, [8]uint32{1})
	d.slots = map[uint8]*slotWorker{0: s}
	in, out := make(chan []quoteJob, 1), make(chan quoteJob, 1)
	var reports []error
	report := func(_ uint8, err error) { reports = append(reports, err) }
	d.session = t.Context()
	s.queue = in
	for _, u := range updates {
		if err := d.Update(t.Context(), u); err != nil {
			report(u.SlotID, err)
		}
	}
	close(in)
	d.cfg.OnError = report
	s.prepareJobs(t.Context(), d, out)
	return <-out, reports
}

func checkQueuedFirstFrame(t *testing.T, refreshQty uint32, more ...SlotUpdate) {
	t.Helper()
	m, headers, _ := frameTestClient(t)
	s := &slotWorker{session: m, major: 1, qty: 1}
	updates := append([]SlotUpdate{frameUpdate(3000, 0, false)}, more...)
	job, reports := queuedFramePrice(t, s, updates...)
	revision := uint64(len(updates))
	if len(reports) != 0 || job.Ticks[1] != 3002 || job.revision != revision {
		t.Fatal("lost latest Oracle price", job, reports)
	}
	select {
	case header := <-headers:
		if header.BaseTick != 3000 {
			t.Fatalf("first Frame tick %d", header.BaseTick)
		}
	case <-time.After(time.Second):
		t.Fatal("missing first Frame")
	}
	if refreshQty != 0 {
		select {
		case h := <-headers:
			if h.BaseTick != 3002 || h.MajorVersion != 2 || h.bidQty != refreshQty || h.askQty != refreshQty {
				t.Fatal("incorrect depth refresh", h)
			}
		case <-time.After(time.Second):
			t.Fatal("missing depth refresh")
		}
	}
}

type timedBatch struct {
	majors []uint32
	delay  time.Duration
}

func (*timedBatch) Status() maker.ClientStatus { return maker.ClientStatus{Generation: 1} }
func (b *timedBatch) PublishTicksAtGeneration(ctx context.Context, spec frame.FrameSpec, _ frame.Signer, _ uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.majors = append(b.majors, spec.MajorVersion)
	time.Sleep(b.delay)
	return nil
}

func TestFrameBatchLifetime(t *testing.T) {
	const slow = 1100 * time.Millisecond
	for _, tc := range []struct {
		name              string
		age, depth, write time.Duration
		sent              int
	}{
		{name: "already expired", age: time.Second},
		{name: "slow depth", depth: slow},
		{name: "partial write", write: slow, sent: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := frameTestDemo(t, [8]uint32{1, 2})
				w := &timedBatch{delay: tc.write}
				s := &slotWorker{major: 1, qty: 1}
				e := marketEvent{received: time.Now().Add(-tc.age), Ticks: map[uint32]uint32{1: 3000, 2: 3000}}
				depth := d.cfg.Depth
				d.cfg.Depth = func(i, v, q uint32) ([]frame.Level, []frame.Level) {
					time.Sleep(tc.depth)
					return depth(i, v, q)
				}
				sent := tc.sent
				if _, err := d.pushFrames(t.Context(), w, s, e, 10, 1); !errors.Is(err, context.DeadlineExceeded) || len(w.majors) != sent || s.started.Load() {
					t.Fatal(err, w.majors)
				}
				if sent > 0 && !s.frameIncomplete {
					t.Fatal("partial batch marked complete")
				}
				d.cfg.Depth = depth
				w.delay = 0
				e.received = time.Now()
				if first, err := d.pushFrames(t.Context(), w, s, e, 11, 1); !first || err != nil || len(w.majors) != sent+2 {
					t.Fatal(err, w.majors)
				}
				if w.majors[sent] != w.majors[sent+1] || sent > 0 && w.majors[sent] <= w.majors[0] {
					t.Fatal("wrong recovery versions", w.majors)
				}
			})
		})
	}
}

func TestDepthQueuePressure(t *testing.T) {
	for _, tc := range []struct {
		name             string
		coalesce, cancel bool
		want             error
	}{
		{name: "ordered", want: errQueueFull},
		{name: "coalesce", coalesce: true},
		{name: "cancel", cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := frameTestDemo(t, [8]uint32{1})
			s := &slotWorker{queue: make(chan []quoteJob, 1), cancels: make(chan quoteJob, 1)}
			d.session = t.Context()
			d.slots = map[uint8]*slotWorker{0: s}
			u := SlotUpdate{Ticks: map[uint32]uint32{1: 3000}}
			for i := 1; i <= maxQueuedJobs; i++ {
				u.Qty = uint32(i)
				if tc.coalesce && i == maxQueuedJobs {
					u.Qty = 0
				}
				if err := d.Update(t.Context(), u); err != nil {
					t.Fatal(err)
				}
			}
			if tc.cancel {
				if err := d.Cancel(t.Context(), 0); err != nil || len(s.queue) != 0 || len(s.cancels) != 1 {
					t.Fatal(err)
				}
				return
			}
			u.Qty = 100
			err := d.Update(t.Context(), u)
			if err != tc.want || err != nil && s.lastFrame != maxQueuedJobs {
				t.Fatal(err, s.lastFrame)
			}
			batch := take(s.queue)
			if len(batch) != maxQueuedJobs {
				t.Fatal(len(batch))
			}
			for i, j := range batch {
				want := uint32(i + 1)
				if tc.coalesce && i == len(batch)-1 {
					want = 100
				}
				if j.Qty != want {
					t.Fatal(i, j.Qty)
				}
			}
			if err = d.Update(t.Context(), u); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPublisherSnapshotOwnsPairMetadata(t *testing.T) {
	d := frameTestDemo(t, [8]uint32{1})
	d.cfg.Pairs = []PairPlan{{ID: 1, Slot: new(uint8(2)), Position: new(uint8(3))}}
	snapshot := d.cfg.snapshot()
	*d.cfg.Pairs[0].Slot = 9
	*d.cfg.Pairs[0].Position = 4
	d.cfg.FramePairs[1].LotSize.SetInt64(5)
	d.cfg.FramePairs[1].PriceTickSize.SetInt64(6)
	delete(d.cfg.FramePairs, 1)
	pair := snapshot.FramePairs[1]
	if *snapshot.Pairs[0].Slot != 2 || *snapshot.Pairs[0].Position != 3 || pair.PairID != 1 || pair.LotSize.Int64() != 1 || pair.PriceTickSize.Int64() != 1e18 {
		t.Fatal(snapshot.Pairs, pair)
	}
}

func TestZeroTickFrameBoundary(t *testing.T) {
	for _, kind := range []string{"first", "refresh", "quantity", "reconnect", "incomplete", "price"} {
		t.Run(kind, func(t *testing.T) {
			m, frames, _ := frameTestClient(t)
			d, s, e := establishedFrameSlot(t, m)
			s.session = m
			e.Qty = 0
			e.Ticks[8] = 0
			switch kind {
			case "first":
				s.started.Store(false)
			case "refresh":
				e.Frame = true
			case "quantity":
				e.Qty = 2
			case "reconnect":
				s.frameGeneration++
			case "incomplete":
				s.frameIncomplete = true
			}
			j, err := d.prepare(s, e)
			if err != nil {
				t.Fatal(err)
			}
			ready, err := d.bindPrice(t.Context(), s, &j, 10)
			if ready != (kind == "price") || (err == nil) != ready || s.major != 100 || s.qty != 1 || len(frames) != 0 {
				t.Fatal(ready, err, s.major, s.qty, len(frames))
			}
		})
	}
}
