package stream

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/types"
	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"
)

// Reply to each complete group in reverse order so ACK routing cannot
// accidentally pass by relying on FIFO delivery.
func reversingOracleServer(t *testing.T, width int) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer ws.Close()
		if lifecycleAck(ws) != nil {
			return
		}
		reqs := make([]*pb.OracleUpdate, 0, width)
		for {
			_, data, err := ws.ReadMessage()
			if err != nil {
				return
			}
			var env pb.MakerEnvelope
			if err := proto.Unmarshal(data, &env); err != nil {
				t.Error(err)
				return
			}
			if env.GetHeartbeat() != nil {
				continue
			}
			if env.GetOracleUpdate() == nil {
				t.Error("missing request")
				return
			}
			reqs = append(reqs, env.GetOracleUpdate())
			if len(reqs) < width {
				continue
			}
			for i := len(reqs) - 1; i >= 0; i-- {
				q := reqs[i]
				ack := &pb.OracleAck{RequestId: q.RequestId, Outcome: pb.OracleAck_RELAYER_ACCEPTED, MaxBlockNumber: q.MaxBlockNumber, AcceptedBlockNumber: q.MaxBlockNumber - 2}
				reply, _ := proto.Marshal(&pb.MakerEnvelope{Type: pb.MakerMessageType_MAKER_MESSAGE_TYPE_ORACLE_ACK, Payload: &pb.MakerEnvelope_OracleAck{OracleAck: ack}})
				if err := ws.WriteMessage(websocket.BinaryMessage, reply); err != nil {
					return
				}
			}
			reqs = reqs[:0]
		}
	}))
}

func TestOracleConcurrentAckAndLateSession(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	server := reversingOracleServer(t, 2)
	defer server.Close()
	m, err := DialMaker(ctx, MakerConfig{Connection: lifecycleConfig(server.URL)})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	m.mu.Lock()
	s := m.current
	m.mu.Unlock()
	<-s.writeGate
	done := make(chan bool, 2)
	for i := range uint64(2) {
		go func() {
			a, e := m.UpdateOracleAtGeneration(ctx, &pb.OracleUpdate{Seq: 1 + i, MaxBlockNumber: 12 + i}, 0)
			done <- e == nil && a.MaxBlockNumber == 12+i && a.AcceptedBlockNumber == 10+i
		}()
	}
	// Responses for unsent messages cannot claim a queued request.
	for {
		m.mu.Lock()
		queued := s.nextRequest == 2
		m.mu.Unlock()
		if queued {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(time.Millisecond)
	}
	early, _ := proto.Marshal(&pb.MakerEnvelope{Type: pb.MakerMessageType_MAKER_MESSAGE_TYPE_ORACLE_ACK, Payload: &pb.MakerEnvelope_OracleAck{OracleAck: &pb.OracleAck{RequestId: 1, Outcome: pb.OracleAck_LOCAL_REJECTED}}})
	if err := m.handle(s, early); err != nil {
		t.Fatal(err)
	}
	s.writeGate <- struct{}{}
	for range 2 {
		if !<-done {
			t.Fatal("crossed acknowledgments")
		}
	}
	old := &session{oracle: map[uint64]chan *pb.OracleAck{1: make(chan *pb.OracleAck, 1)}}
	raw, _ := proto.Marshal(&pb.MakerEnvelope{Type: pb.MakerMessageType_MAKER_MESSAGE_TYPE_ORACLE_ACK, Payload: &pb.MakerEnvelope_OracleAck{OracleAck: &pb.OracleAck{RequestId: 1, Outcome: pb.OracleAck_RELAYER_ACCEPTED}}})
	if err := m.handle(old, raw); err != nil || len(old.oracle[1]) != 0 {
		t.Fatal("late ACK")
	}
}

func TestOracleRejectsUnknownFieldsBeforeWriting(t *testing.T) {
	server := reversingOracleServer(t, 1)
	defer server.Close()
	m, err := DialMaker(t.Context(), MakerConfig{Connection: lifecycleConfig(server.URL)})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	req := &pb.OracleUpdate{RequestId: 42, Seq: 1, MaxBlockNumber: 12}
	req.ProtoReflect().SetUnknown([]byte{0x48, 1}) // field 9, varint 1
	ack, err := m.UpdateOracleAtGeneration(t.Context(), req, 0)
	var failure *PublishError
	if ack != nil || !errors.As(err, &failure) || failure.Outcome != NotSent || !errors.Is(err, ErrProtocol) {
		t.Fatalf("unexpected delivery: ack=%v err=%v", ack, err)
	}
	if req.RequestId != 42 || m.Stats().MessagesSent != 0 {
		t.Fatalf("mutated or sent rejected request: id=%d stats=%v", req.RequestId, m.Stats())
	}
}

func TestOracleAckSurvivesDisconnect(t *testing.T) {
	want := &pb.OracleAck{RequestId: 7, Outcome: pb.OracleAck_LOCAL_REJECTED, Reason: "invalid deadline"}
	data, err := proto.Marshal(&pb.MakerEnvelope{
		Type:    pb.MakerMessageType_MAKER_MESSAGE_TYPE_ORACLE_ACK,
		Payload: &pb.MakerEnvelope_OracleAck{OracleAck: want},
	})
	if err != nil {
		t.Fatal(err)
	}
	// A session can end after dispatching the reply but before the caller
	// observes either a successful write or the interrupted write's error.
	for _, writeErr := range []error{nil, context.Canceled} {
		ctx, disconnect := context.WithCancel(t.Context())
		ch := make(chan *pb.OracleAck, 1)
		s := &session{ctx: ctx, oracle: map[uint64]chan *pb.OracleAck{want.RequestId: ch}}
		m := &Maker{&client{maker: true, current: s}}
		err := m.handle(s, data)
		disconnect()
		if err != nil {
			t.Fatal(err)
		}
		ack, err := m.awaitOracleAck(t.Context(), s, want.RequestId, ch, writeErr)
		if err != nil || !proto.Equal(ack, want) || len(s.oracle) != 0 {
			t.Fatalf("write=%v ack=%v err=%v pending=%d", writeErr, ack, err, len(s.oracle))
		}
	}
}

func TestOracleInterruptedWriteAndLostAckPreserveFrame(t *testing.T) {
	release := make(chan struct{})
	delivered := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, e := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if e != nil {
			return
		}
		defer ws.Close()
		if lifecycleAck(ws) != nil {
			return
		}
		select {
		case <-release:
		case <-t.Context().Done():
			return
		}
		for _, typ := range []pb.MakerMessageType{pb.MakerMessageType_MAKER_MESSAGE_TYPE_ORACLE_UPDATE, pb.MakerMessageType_MAKER_MESSAGE_TYPE_ORACLE_UPDATE, pb.MakerMessageType_MAKER_MESSAGE_TYPE_FRAME_PUSH} {
			_, data, e := ws.ReadMessage()
			var env pb.MakerEnvelope
			if e != nil || proto.Unmarshal(data, &env) != nil || env.Type != typ {
				t.Errorf("expected %s, got %s (%v)", typ, env.Type, e)
				return
			}
		}
		close(delivered)
		ws.ReadMessage()
	}))
	defer server.Close()
	cfg := lifecycleConfig(server.URL)
	cfg.MaxWriteMessageBytes = 8 << 20
	m, e := DialMaker(t.Context(), MakerConfig{Connection: cfg})
	if e != nil {
		t.Fatal(e)
	}
	defer m.Close()
	m.mu.Lock()
	s := m.current
	m.mu.Unlock()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := m.UpdateOracleAtGeneration(ctx, &pb.OracleUpdate{Seq: 1, Tx: make([]byte, 4<<20)}, 0)
		result <- err
	}()
	for deadline := time.Now().Add(time.Second); len(s.writeGate) != 0 && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case err := <-result:
		var failure *PublishError
		if !errors.As(err, &failure) || failure.Outcome != Unknown || !errors.Is(err, context.Canceled) {
			close(release)
			t.Fatal(err)
		}
	case <-time.After(120 * time.Millisecond):
		close(release)
		t.Fatal("canceled caller still waiting for transport")
	}
	close(release)
	_, err := m.UpdateOracleAtGeneration(t.Context(), &pb.OracleUpdate{Seq: 2}, 0)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("missing acknowledgement timeout", err)
	}
	sig := make([]byte, 65)
	sig[64] = 27
	if err := m.PublishAtGeneration(t.Context(), &pb.MarketFrame{Signature: sig}, 0); err != nil {
		t.Fatal(err)
	}
	select {
	case <-delivered:
	case <-time.After(time.Second):
		t.Fatal("missing frame after cancellation")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(s.oracle) != 0 || m.current != s {
		t.Fatal("pending ACK leaked or connection changed")
	}
}

func TestOracleWritePreemption(t *testing.T) {
	t.Run("concurrent slot", func(t *testing.T) { checkWritePreemption(t, 180*time.Millisecond, true) })
	for _, delay := range []time.Duration{70 * time.Millisecond, 180 * time.Millisecond, 190 * time.Millisecond, 440 * time.Millisecond, 450 * time.Millisecond, 800 * time.Millisecond} {
		t.Run(delay.String(), func(t *testing.T) { checkWritePreemption(t, delay, false) })
	}
}

func checkWritePreemption(t *testing.T, delay time.Duration, overlap bool) {
	ctx, stop := context.WithTimeout(t.Context(), 4*time.Second)
	defer stop()
	firstSeen := make(chan struct{})
	seen := make(chan uint64, 5)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, e := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if e != nil {
			return
		}
		defer ws.Close()
		if lifecycleAck(ws) != nil {
			return
		}
		for {
			_, data, e := ws.ReadMessage()
			if e != nil {
				return
			}
			var env pb.MakerEnvelope
			if proto.Unmarshal(data, &env) != nil {
				t.Error("bad envelope")
				return
			}
			if env.GetFramePush() != nil {
				seen <- 0
				continue
			}
			q := env.GetOracleUpdate()
			if q == nil {
				t.Error("unexpected envelope")
				return
			}
			seen <- q.Seq
			if q.Seq == 1 {
				close(firstSeen)
				continue
			}
			ack, _ := proto.Marshal(&pb.MakerEnvelope{Type: pb.MakerMessageType_MAKER_MESSAGE_TYPE_ORACLE_ACK, Payload: &pb.MakerEnvelope_OracleAck{OracleAck: &pb.OracleAck{RequestId: q.RequestId, Outcome: pb.OracleAck_RELAYER_ACCEPTED, MaxBlockNumber: q.MaxBlockNumber}}})
			if ws.WriteMessage(websocket.BinaryMessage, ack) != nil {
				return
			}
		}
	}))
	defer srv.Close()
	cfg := lifecycleConfig(srv.URL)

	m, e := DialMaker(ctx, MakerConfig{Connection: cfg})
	if e != nil {
		t.Fatal(e)
	}
	defer m.Close()
	m.mu.Lock()
	s := m.current
	m.mu.Unlock()
	first, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := m.UpdateOracleAtGeneration(first, &pb.OracleUpdate{Seq: 1, Tx: []byte{1}}, 0)
		result <- err
	}()
	// Control gate occupancy separately from TCP throughput so we can check
	// the order in which queued prices and cancellations acquire the socket.
	select {
	case <-firstSeen:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-s.writeGate:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	select {
	case err := <-result:
		var failure *PublishError
		if !errors.As(err, &failure) || failure.Outcome != Unknown || !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(120 * time.Millisecond):
		t.Fatal("canceled caller still waiting for transport")
	}
	results := make(chan error, 4)
	// Hold the gate through the expected number of actual queue timeouts.
	// A delayed timer can otherwise leave the previous attempt eligible
	// even though the nominal gate delay has elapsed.
	expired := make(chan struct{}, 2)
	send := func(seq uint64, tx []byte) {
		// The first attempt uses a socket cutoff. Subsequent retries use
		// the caller's deadline. Both must keep priority over queued prices.
		var cutoff time.Time
		if delay <= 440*time.Millisecond && len(tx) == 0 {
			cutoff = time.Now().Add(150 * time.Millisecond)
		}
		slot := uint32(0)
		if seq == 8 {
			slot = 2
		}
		if seq == 2 {
			slot = 1
		}
		a, _, err := m.UpdateOracleBefore(ctx, &pb.OracleUpdate{SlotId: slot, Seq: seq, Tx: tx, MaxBlockNumber: seq + 10}, 0, cutoff)
		for len(tx) == 0 && err != nil && seq < 5 {
			var failed *PublishError
			if !errors.As(err, &failed) || failed.Outcome != NotSent || !errors.Is(err, context.DeadlineExceeded) {
				results <- err
				return
			}
			expired <- struct{}{}
			if delay == 190*time.Millisecond {
				results <- nil
				return
			} // no retry, the queue must resume
			time.Sleep(100 * time.Millisecond)
			seq++
			next, stop := context.WithTimeout(ctx, 150*time.Millisecond)
			a, err = m.UpdateOracleAtGeneration(next, &pb.OracleUpdate{Seq: seq, MaxBlockNumber: seq + 10}, 0)
			stop()
		}
		if err == nil && a.GetMaxBlockNumber() != seq+10 {
			err = errors.New("late ACK assigned to a newer call")
		}
		results <- err
	}
	go send(2, []byte{1})
	go send(3, nil)
	total := 3
	if overlap {
		total++
		go func() { time.Sleep(90 * time.Millisecond); send(8, nil) }()
	}
	sig := make([]byte, 65)
	sig[64] = 27
	go func() { results <- m.PublishAtGeneration(ctx, &pb.MarketFrame{Signature: sig}, 0) }()
	time.Sleep(delay)
	if delay >= 180*time.Millisecond && delay <= 440*time.Millisecond {
		// At 440 ms both the first 150 ms attempt and the retry after
		// a 100 ms pause must have expired before the gate opens.
		for elapsed := 150 * time.Millisecond; elapsed <= delay; elapsed += 250 * time.Millisecond {
			select {
			case <-expired:
			case <-ctx.Done():
				t.Fatal("missing queued cancellation timeout")
			}
		}
	}
	s.writeGate <- struct{}{}
	for range total {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	var order []uint64
	count := total + 1
	if delay == 190*time.Millisecond {
		count = 3
	}
	for range count {
		select {
		case n := <-seen:
			if n != 0 {
				order = append(order, n)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	want := uint64(3)
	switch delay {
	case 180 * time.Millisecond:
		want = 4
	case 440 * time.Millisecond:
		want = 5
	}
	if overlap && (len(order) != 4 || order[1] != 8 || order[2] != 4) {
		t.Fatal(order)
	}
	if len(order) != count-1 || order[0] != 1 || order[len(order)-1] != 2 || (count == 4 && order[1] != want) || m.Status().Generation != 1 {
		t.Fatal(order, m.Status())
	}
}

func TestMalformedOracleAckCannotSettleRequest(t *testing.T) {
	ch := make(chan *pb.OracleAck, 1)
	s := &session{oracle: map[uint64]chan *pb.OracleAck{7: ch}}
	c := &client{maker: true, current: s}
	for _, ack := range []*pb.OracleAck{
		nil,
		{Outcome: pb.OracleAck_RELAYER_ACCEPTED},
		{RequestId: 7},
		{RequestId: 7, Outcome: 99},
	} {
		env := &pb.MakerEnvelope{Type: pb.MakerMessageType_MAKER_MESSAGE_TYPE_ORACLE_ACK}
		if ack != nil {
			env.Payload = &pb.MakerEnvelope_OracleAck{OracleAck: ack}
		}
		wire, err := proto.Marshal(env)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.handle(s, wire); !errors.Is(err, ErrProtocol) || len(ch) != 0 || s.oracle[7] != ch {
			t.Fatalf("malformed ACK %v affected the waiting request: %v", ack, err)
		}
	}
}

// A pre-write timeout may be scheduled after its successor has already written.
// Only the most recent cancel in that stream can reserve retry time.
func TestOldCancelTimeoutCannotPausePricesAfterSuccess(t *testing.T) {
	c := &client{}
	s := &session{ctx: t.Context(), writeGate: make(chan struct{}, 1)}
	c.current = s
	s.writeGate <- struct{}{}
	key := cancelStream{chain: 1, maker: "maker", slot: 3}
	old := c.beginCancel(s, key)
	current := c.beginCancel(s, key)
	c.endCancel(s, current, false)
	c.endCancel(s, old, true)

	call, cancel := context.WithTimeout(t.Context(), 75*time.Millisecond)
	defer cancel()
	if err := c.claimWrite(call, s, &pb.OracleUpdate{Tx: []byte{1}}, nil); err != nil {
		t.Fatalf("obsolete cancel delayed the next price: %v", err)
	}
	s.workers.Done()
	s.writeGate <- struct{}{}
}

// A retired writer cannot remove another slot's pending cancellation.
func TestOverlappingCancelsReleaseOnlyTheirOwnStream(t *testing.T) {
	c := &client{}
	s := &session{ctx: t.Context()}
	a := cancelStream{chain: 1, maker: "maker", slot: 1}
	b := cancelStream{chain: 1, maker: "maker", slot: 2}
	first := c.beginCancel(s, a)
	second := c.beginCancel(s, b)
	latest := c.beginCancel(s, a)
	gate := s.cancelsDone
	c.endCancel(s, first, true)
	c.endCancel(s, latest, false)
	select {
	case <-gate:
		t.Fatal("the other slot's cancellation was bypassed")
	default:
	}
	c.endCancel(s, second, false)
	select {
	case <-gate:
	default:
		t.Fatal("queue blocked by an obsolete timeout")
	}
}

// The request has passed the publisher's checks but is still waiting for
// the socket. Advancing the monitor must not register a waiter or send it.
func TestOracleHeadChangesWhileQueued(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &session{ctx: t.Context(), writeGate: make(chan struct{}, 1)}
		m := Maker{&client{current: s, cfg: ConnectionConfig{WriteTimeout: time.Second, MaxWriteMessageBytes: 4096}}}
		var head atomic.Uint64
		head.Store(11)
		ctx := WithOracleHead(t.Context(), &head, 11)
		done := make(chan error, 1)
		go func() {
			_, _, err := m.UpdateOracleBefore(ctx, &pb.OracleUpdate{Tx: []byte{1}, MaxBlockNumber: 12}, 0, time.Now().Add(time.Second))
			done <- err
		}()
		synctest.Wait()
		head.Store(12)
		s.writeGate <- struct{}{}
		err := <-done
		var failure *PublishError
		if !errors.As(err, &failure) || failure.Outcome != NotSent || !errors.Is(err, ErrOracleHeadChanged) || len(s.oracle) != 0 || len(s.writeGate) != 1 {
			t.Fatal("expired price claimed socket", err)
		}
	})
}
