package stream

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/types"
	"github.com/gorilla/websocket"
)

// session is one authenticated connection. runSession owns its read loop;
// writeGate serializes data writes from publishing, subscribing, and heartbeats.
// Reconnecting always creates a new session, so stale work can be rejected by
// comparing its session pointer with client.current under client.mu.
type session struct {
	nextRequest    uint64
	oracle         map[uint64]chan *pb.OracleAck
	conn           *websocket.Conn
	ctx            context.Context
	cancel         context.CancelFunc
	writeGate      chan struct{}
	workers        sync.WaitGroup
	cancelByStream map[cancelStream]*cancelAttempt
	retryLimit     time.Time
	cancelWrites   int // pending Oracle cancellation writes, under client.mu
	cancelsDone    chan struct{}
	generation     uint64
	started        time.Time
	failure        error // protected by client.mu
}

type cancelStream struct {
	chain uint64
	maker string
	slot  uint32
}

// A later attempt supersedes the retry grace of an earlier write, even if
// the earlier writer has not returned from the socket queue yet.
type cancelAttempt struct {
	key   cancelStream
	timer *time.Timer
}

func classifyReadError(err error) error {
	var ce *websocket.CloseError
	if errors.As(err, &ce) {
		switch ce.Code {
		case websocket.ClosePolicyViolation, 4001, 4003:
			return fmt.Errorf("%w: %w", ErrAuthentication, err)
		case websocket.CloseProtocolError, websocket.CloseUnsupportedData, websocket.CloseInvalidFramePayloadData, websocket.CloseMessageTooBig:
			return fmt.Errorf("%w: %w", ErrProtocol, err)
		}
	}
	if errors.Is(err, websocket.ErrReadLimit) {
		return fmt.Errorf("%w: %w", ErrProtocol, ErrMessageTooLarge)
	}
	return err
}

func (c *client) dial() (*session, error) {
	ctx, cancel := context.WithTimeout(c.ctx, c.cfg.HandshakeTimeout)
	defer cancel()
	var stopClose func() bool
	defer func() {
		if stopClose != nil {
			stopClose()
		}
	}()
	netDialer := &net.Dialer{}
	dialer := websocket.Dialer{
		HandshakeTimeout: c.cfg.HandshakeTimeout,
		Proxy:            http.ProxyFromEnvironment,
		NetDialContext: func(dialCtx context.Context, network, address string) (net.Conn, error) {
			conn, err := netDialer.DialContext(dialCtx, network, address)
			if err == nil {
				// Gorilla applies cancellation to TCP/TLS dialing, but HTTP upgrade
				// and proxy reads need an explicit close. Use our context: Gorilla
				// cancels its own child context when the upgrade finishes.
				stopClose = context.AfterFunc(ctx, func() { _ = conn.Close() })
			}
			return conn, err
		},
	}
	ws, resp, err := dialer.DialContext(ctx, c.cfg.URL, http.Header{APIKeyHeader: []string{c.cfg.APIKey}})
	if err != nil {
		if resp != nil {
			if resp.Body != nil {
				_ = resp.Body.Close()
			}
		}
		if contextErr := ctx.Err(); contextErr != nil {
			return nil, contextErr
		}
		if resp != nil && (resp.StatusCode == 401 || resp.StatusCode == 403) {
			return nil, fmt.Errorf("%w (HTTP %d)", ErrAuthentication, resp.StatusCode)
		}
		return nil, err
	}
	ws.SetReadLimit(c.cfg.MaxReadMessageBytes)
	deadline, _ := ctx.Deadline()
	_ = ws.SetReadDeadline(deadline)
	typ, data, err := ws.ReadMessage()
	if err == nil && typ != websocket.BinaryMessage {
		err = fmt.Errorf("%w: expected binary connection acknowledgement", ErrProtocol)
	}
	identity := ""
	if err == nil {
		identity, err = c.connectionAck(data)
	}
	stopClose()
	// Closing the socket interrupts ReadMessage with a network error. Preserve
	// the context cause so callers can distinguish cancellation from a failure.
	if contextErr := ctx.Err(); contextErr != nil {
		err = contextErr
	}
	if err != nil {
		_ = ws.Close()
		return nil, classifyReadError(err)
	}
	life, stop := context.WithCancel(c.ctx)
	s := &session{
		conn:      ws,
		ctx:       life,
		cancel:    stop,
		writeGate: make(chan struct{}, 1),
		started:   time.Now(),
	}
	s.writeGate <- struct{}{}
	c.mu.Lock()
	c.stats.MessagesReceived++
	c.stats.BytesReceived += uint64(len(data))
	c.status.Identity = identity
	c.mu.Unlock()
	return s, nil
}

// install publishes an authenticated session and advances the generation.
func (c *client) install(s *session) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped || c.ctx.Err() != nil {
		s.cancel()
		_ = s.conn.Close()
		return false
	}
	c.status.Generation++
	s.generation = c.status.Generation
	c.current = s
	c.status.Phase = Connected
	c.signalLocked()
	c.connectionEventLocked()
	return !c.stopped
}

// discard invalidates a failed session immediately. run decides whether to retry
// or stop; callbacks from an older session cannot discard a newer connection.
func (c *client) discard(s *session, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s.failure == nil {
		s.failure = err
	}
	if c.current == s {
		c.current = nil
		if !c.stopped {
			c.status.Phase = Reconnecting
			c.status.LastError = err
			if c.router != nil {
				c.router.clearLocked()
			}
			c.signalLocked()
			c.connectionEventLocked()
		}
	}
	s.cancel()
	_ = s.conn.Close()
}

func (c *client) runSession(s *session) (result error) {
	closeOnCancel := context.AfterFunc(s.ctx, func() { _ = s.conn.Close() })
	defer func() {
		closeOnCancel()
		c.finishSession(s, result)
	}()
	s.workers.Go(func() { c.pingLoop(s) })
	if c.router != nil {
		c.mu.Lock()
		restore := c.router.restoring
		c.mu.Unlock()
		if restore {
			s.workers.Go(func() { c.router.restore(s) })
		}
	}
	for {
		_ = s.conn.SetReadDeadline(time.Now().Add(c.cfg.ReadIdleTimeout))
		typ, data, err := s.conn.ReadMessage()
		if err != nil {
			return classifyReadError(err)
		}
		if typ != websocket.BinaryMessage {
			return fmt.Errorf("%w: expected binary envelope", ErrProtocol)
		}
		c.mu.Lock()
		c.stats.MessagesReceived++
		c.stats.BytesReceived += uint64(len(data))
		c.mu.Unlock()
		if err := c.handle(s, data); err != nil {
			return err
		}
	}
}

func (c *client) pingLoop(s *session) {
	ticker := time.NewTicker(c.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			if err := c.sendHeartbeat(s, true, false); err != nil {
				if s.ctx.Err() == nil {
					c.discard(s, err)
				}
				return
			}
		}
	}
}

func (c *client) finishSession(s *session, result error) {
	c.mu.Lock()
	// Preserve the read loop's cause before canceling active writes. Their
	// cancellation callbacks may call discard with context.Canceled during
	// teardown; that secondary error must not replace a read timeout. An
	// earlier write failure or manual reconnect retains its original cause.
	if s.failure == nil {
		s.failure = result
	}
	for _, attempt := range s.cancelByStream {
		if attempt.timer != nil {
			attempt.timer.Stop()
		}
	}
	s.cancelByStream = nil
	s.resumePrices()
	c.mu.Unlock()
	s.cancel()
	_ = s.conn.Close()
	s.workers.Wait()
}

// Called with client.mu held.
func (s *session) resumePrices() {
	if s.cancelWrites == 0 && len(s.cancelByStream) == 0 && s.cancelsDone != nil {
		close(s.cancelsDone)
		s.cancelsDone = nil
	}
}

// beginCancel pauses queued prices. The first cancellation sets the grace
// limit for this batch, so consecutive retries cannot extend it forever.
func (c *client) beginCancel(s *session, key cancelStream) *cancelAttempt {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s.cancelsDone == nil {
		s.cancelsDone = make(chan struct{})
		s.retryLimit = time.Now().Add(time.Second)
	}
	if s.cancelByStream == nil {
		s.cancelByStream = make(map[cancelStream]*cancelAttempt)
	}
	if prev := s.cancelByStream[key]; prev != nil && prev.timer != nil {
		prev.timer.Stop()
	}
	attempt := &cancelAttempt{key: key}
	s.cancelByStream[key] = attempt
	s.cancelWrites++
	return attempt
}

// endCancel counts every active writer but grants retry priority only to the
// current attempt for this stream. A stale timer cannot release its successor.
func (c *client) endCancel(s *session, attempt *cancelAttempt, retry bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s.cancelWrites--
	defer s.resumePrices()
	key := attempt.key
	if s.cancelByStream[key] != attempt {
		return
	}
	wait := min(time.Until(s.retryLimit), 200*time.Millisecond)
	if !retry || wait <= 0 || s.failure != nil || s.ctx.Err() != nil {
		delete(s.cancelByStream, key)
		return
	}
	attempt.timer = time.AfterFunc(wait, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if s.cancelByStream[key] == attempt {
			delete(s.cancelByStream, key)
			s.resumePrices()
		}
	})
}

type (
	oracleHeadKey struct{}
	oracleHead    struct {
		current  *atomic.Uint64
		verified uint64
	}
)

// WithOracleHead binds a queued price to the monitor revision verified after
// signing. Only the socket claim reads it. Later blocks cannot interrupt an
// ACK wait or change a possibly delivered write into a NotSent result.
func WithOracleHead(ctx context.Context, current *atomic.Uint64, verified uint64) context.Context {
	return context.WithValue(ctx, oracleHeadKey{}, oracleHead{current, verified})
}

var ErrOracleHeadChanged = errors.New("oracle head changed before socket claim")

// claimWrite returns with the gate held on success. Session checks and
// registration run under the same lock as cancellation and disconnection.
func (c *client) claimWrite(ctx context.Context, s *session, update *pb.OracleUpdate, before func()) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.ctx.Done():
			return ErrDisconnected
		case <-s.writeGate:
		}
		c.mu.Lock()
		done := s.cancelsDone
		if update == nil || len(update.Tx) == 0 || done == nil {
			break
		}
		// Yield only queued prices. Frames and heartbeats use their usual gate.
		c.mu.Unlock()
		s.writeGate <- struct{}{}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.ctx.Done():
			return ErrDisconnected
		case <-done:
		}
	}
	defer c.mu.Unlock()
	err := ctx.Err()
	// Timer delivery can lag behind the clock. Recheck inside the lock
	// before registering the waiter or handing the socket to a writer.
	if deadline, ok := ctx.Deadline(); err == nil && ok && !time.Now().Before(deadline) {
		err = context.DeadlineExceeded
	}
	if err == nil && update != nil && len(update.Tx) != 0 {
		if h, ok := ctx.Value(oracleHeadKey{}).(oracleHead); ok && h.current.Load() != h.verified {
			err = ErrOracleHeadChanged
		}
	}
	if err == nil && (c.stopped || c.current != s || s.failure != nil || s.ctx.Err() != nil) {
		err = ErrDisconnected
	}
	if err != nil {
		s.writeGate <- struct{}{}
		return err
	}
	if before != nil {
		before()
	}
	if update != nil {
		s.workers.Add(1)
	}
	return nil
}

// write serializes all data messages and includes queueing in WriteTimeout.
// before runs under c.mu exactly when the request starts writing.
// The returned boolean means a network write was attempted; failures after that
// point cannot establish whether the server received the message.
func (c *client) write(ctx context.Context, s *session, data []byte, update *pb.OracleUpdate, writeBefore time.Time, before func()) (started bool, err error) {
	call, cancel := context.WithTimeout(ctx, c.cfg.WriteTimeout)
	defer cancel()
	if update != nil && len(update.Tx) == 0 {
		key := cancelStream{update.ChainId, string(update.Maker), update.SlotId}
		attempt := c.beginCancel(s, key)
		// Either the caller's deadline or the socket cutoff can expire first.
		defer func() { c.endCancel(s, attempt, !started && errors.Is(err, context.DeadlineExceeded)) }()
	}
	// The dispatch deadline only bounds the queue. After claimWrite has
	// registered the waiter, the transport and caller own separate lifetimes.
	queue := call
	if !writeBefore.IsZero() {
		var stop context.CancelFunc
		queue, stop = context.WithDeadline(call, writeBefore)
		defer stop()
	}
	if err := c.claimWrite(queue, s, update, before); err != nil {
		return false, err
	}
	if update == nil {
		defer func() { s.writeGate <- struct{}{} }()
		return true, c.writeLocked(call, s, data)
	}
	// The caller can report unknown immediately. Session shutdown joins
	// the writer registered in claimWrite.
	result := make(chan error, 1)
	go func() {
		defer s.workers.Done()
		transport, end := context.WithTimeout(s.ctx, min(c.cfg.WriteTimeout, time.Second))
		defer end()
		err := c.writeLocked(transport, s, data)
		s.writeGate <- struct{}{}
		result <- err
	}()
	select {
	case <-call.Done():
		return true, call.Err()
	case err := <-result:
		return true, err
	}
}

func (c *client) writeLocked(call context.Context, s *session, data []byte) error {
	deadline, _ := call.Deadline()
	_ = s.conn.SetWriteDeadline(deadline)
	cancelDone := make(chan struct{})
	stopCancel := context.AfterFunc(call, func() {
		c.discard(s, call.Err())
		close(cancelDone)
	})
	err := s.conn.WriteMessage(websocket.BinaryMessage, data)
	if !stopCancel() {
		<-cancelDone
	}
	if contextErr := call.Err(); contextErr != nil {
		err = contextErr
	}
	if err != nil {
		c.discard(s, err)
		return err
	}
	c.mu.Lock()
	c.stats.MessagesSent++
	c.stats.BytesSent += uint64(len(data))
	c.mu.Unlock()
	return nil
}
