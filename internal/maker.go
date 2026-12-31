package stream

import (
	"context"
	"errors"
	"io"
	"time"

	pb "github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/types"
	"google.golang.org/protobuf/proto"
)

// Maker sends signed market frames and reports asynchronous rejections.
// Its methods are safe for concurrent use. A Maker must not be copied.
type Maker struct{ *client }

// DialMaker connects and authenticates before returning. Canceling
// lifetimeCtx stops the maker; Close also waits for streaming cleanup.
func DialMaker(lifetimeCtx context.Context, cfg MakerConfig) (*Maker, error) {
	cfg, err := normalizeMaker(cfg)
	if err != nil {
		return nil, err
	}
	listingClient, err := newListingClient(cfg.Connection, cfg.Listing)
	if err != nil {
		return nil, err
	}
	c := newClient(lifetimeCtx, cfg.Connection, true)
	c.listingClient = listingClient
	s, err := c.dial()
	if err != nil {
		c.cancel()
		return nil, err
	}
	if !c.install(s) {
		c.cancel()
		if err := lifetimeCtx.Err(); err != nil {
			return nil, err
		}
		return nil, ErrClosed
	}
	go c.run(s)
	return &Maker{c}, nil
}

// PublishAtGeneration writes a frame already prepared and signed by the public Maker API.
// Success confirms only a network write,
// not acceptance, delivery, or execution. Frames are never replayed on reconnect.
// A PublishError distinguishes failures before sending from uncertain delivery.
// Signatures must use recovery ID 27 or 28; frame.BuildAndSign produces this form.
// The caller may reuse value after return but must not mutate it during the call.
func (m *Maker) PublishAtGeneration(ctx context.Context, value *pb.MarketFrame, generation uint64) error {
	fail := func(err error) error { return &PublishError{Outcome: NotSent, Err: err} }
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	if value == nil || len(value.Signature) != 65 {
		return fail(errors.New("marketstream: frame and 65-byte signature are required"))
	}
	if value.Signature[64] != 27 && value.Signature[64] != 28 {
		return fail(errors.New("marketstream: wire signature recovery ID must be 27 or 28"))
	}
	// Marshaling owns the bytes before waiting for a writer, so the caller may
	// reuse the frame after Publish returns without affecting an active write.
	data, err := m.marshal(&pb.MakerEnvelope{
		Type:      pb.MakerMessageType_MAKER_MESSAGE_TYPE_FRAME_PUSH,
		Timestamp: time.Now().UnixMilli(),
		Payload:   &pb.MakerEnvelope_FramePush{FramePush: value},
	})
	if err != nil {
		return fail(err)
	}
	m.mu.Lock()
	s, err := m.sessionLocked(generation)
	m.mu.Unlock()
	if err != nil {
		return fail(err)
	}
	started, err := m.write(ctx, s, data, nil, time.Time{}, nil)
	if err != nil {
		outcome := NotSent
		if started {
			outcome = Unknown
		}
		return &PublishError{Outcome: outcome, Err: err}
	}
	return nil
}

// Next returns the next event, draining buffered events before EOF or a terminal
// error. Use one event consumer and call Next continuously: buffer overflow stops
// the maker with ErrEventBufferFull. ctx controls only this wait.
func (m *Maker) Next(ctx context.Context) (MakerEvent, error) {
	select {
	case <-ctx.Done():
		return MakerEvent{}, ctx.Err()
	case event, ok := <-m.makerEvents:
		if ok {
			return event, nil
		}
		if err := m.Err(); err != nil {
			return MakerEvent{}, err
		}
		return MakerEvent{}, io.EOF
	}
}

// sessionLocked pins both Frame and Oracle calls to the requested connection
// generation. claimWrite rechecks the selected session after queueing.
func (m *Maker) sessionLocked(generation uint64) (*session, error) {
	if m.stopped {
		return nil, ErrClosed
	}
	s := m.current
	if s == nil || (generation != 0 && s.generation != generation) {
		return nil, ErrDisconnected
	}
	return s, nil
}

// UpdateOracleAtGeneration uses the selected session without a separate
// queue deadline. A missing reply after writing starts leaves delivery unknown.
func (m *Maker) UpdateOracleAtGeneration(ctx context.Context, input *pb.OracleUpdate, generation uint64) (*pb.OracleAck, error) {
	ack, _, err := m.UpdateOracleBefore(ctx, input, generation, time.Time{})
	return ack, err
}

// OracleTiming identifies the selected session and actual call milestones.
// A zero timestamp means that the operation never observed that milestone.
type OracleTiming struct {
	Generation, RequestID              uint64
	Queued, Started, Written, Finished time.Time
}

// UpdateOracleBefore limits the latest instant a queued write can claim the
// socket. Allocate the session's request ID before encoding, but register the
// waiter only at socket acquisition so a reply cannot settle a queued request.
// Once claimed, the caller's context and the usual ACK cap still apply.
func (m *Maker) UpdateOracleBefore(ctx context.Context, input *pb.OracleUpdate, generation uint64, writeBefore time.Time) (*pb.OracleAck, OracleTiming, error) {
	var timing OracleTiming
	fail := func(err error) (*pb.OracleAck, OracleTiming, error) {
		return nil, timing, &PublishError{Outcome: NotSent, Err: err}
	}
	if ctx == nil {
		return fail(errors.New("maker: context is nil"))
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	if input == nil {
		return fail(errors.New("missing oracle request"))
	}
	m.mu.Lock()
	s, err := m.sessionLocked(generation)
	if err != nil {
		m.mu.Unlock()
		return fail(err)
	}
	s.nextRequest++
	id := s.nextRequest
	timing.RequestID, timing.Generation = id, s.generation
	m.mu.Unlock()
	req := proto.CloneOf(input)
	req.RequestId = id
	data, err := m.marshal(&pb.MakerEnvelope{
		Type:      pb.MakerMessageType_MAKER_MESSAGE_TYPE_ORACLE_UPDATE,
		Timestamp: time.Now().UnixMilli(),
		Payload:   &pb.MakerEnvelope_OracleUpdate{OracleUpdate: req},
	})
	if err != nil {
		return fail(err)
	}
	ch := make(chan *pb.OracleAck, 1)
	register := func() {
		timing.Started = time.Now()
		if s.oracle == nil {
			s.oracle = make(map[uint64]chan *pb.OracleAck)
		}
		s.oracle[id] = ch
	}
	timing.Queued = time.Now()
	started, err := m.write(ctx, s, data, req, writeBefore, register)
	if !started {
		return fail(err)
	}
	if err == nil {
		timing.Written = time.Now()
	}
	ack, err := m.awaitOracleAck(ctx, s, id, ch, err)
	timing.Finished = time.Now()
	return ack, timing, err
}

// The reader may have delivered an ACK before the socket write returned.
func (m *Maker) awaitOracleAck(ctx context.Context, s *session, id uint64, ch <-chan *pb.OracleAck, err error) (*pb.OracleAck, error) {
	if err == nil {
		select {
		case ack := <-ch:
			return ack, nil
		case <-ctx.Done():
			err = ctx.Err()
		case <-s.ctx.Done():
			err = ErrDisconnected
		case <-time.After(time.Second):
			err = context.DeadlineExceeded
		}
	}

	// Unregister under the same lock as handleMaker. Any reply that won
	// the race is now buffered, and no later reply can reach this waiter.
	m.mu.Lock()
	delete(s.oracle, id)
	m.mu.Unlock()
	select {
	case ack := <-ch:
		return ack, nil
	default:
		return nil, &PublishError{Outcome: Unknown, Err: err}
	}
}
