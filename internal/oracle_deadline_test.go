package stream

import (
	"context"
	"errors"
	"testing"
	"time"

	pb "github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/types"
)

// Hold the physical write gate through cutoff, then use the same session.
// An expired queue entry must never be received or leave an ACK waiter.
func TestOracleWriteDeadlineDoesNotPoisonSession(t *testing.T) {
	server := reversingOracleServer(t, 1)
	defer server.Close()
	m, err := DialMaker(t.Context(), MakerConfig{Connection: lifecycleConfig(server.URL)})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	m.mu.Lock()
	s := m.current
	m.mu.Unlock()
	<-s.writeGate
	q := &pb.OracleUpdate{Seq: 1, Tx: []byte{1}, MaxBlockNumber: 12}
	_, timing, err := m.UpdateOracleBefore(t.Context(), q, s.generation, time.Now().Add(15*time.Millisecond))
	s.writeGate <- struct{}{}
	var failure *PublishError
	if !errors.As(err, &failure) || failure.Outcome != NotSent || !errors.Is(err, context.DeadlineExceeded) || !timing.Started.IsZero() {
		t.Fatalf("expired write outcome=%v timing=%+v", err, timing)
	}
	q.Seq++
	ack, mark, err := m.UpdateOracleBefore(t.Context(), q, s.generation, time.Now().Add(time.Second))
	if err != nil || ack.RequestId != mark.RequestID || mark.RequestID == timing.RequestID || mark.Generation != s.generation || mark.Started.Before(mark.Queued) || mark.Written.Before(mark.Started) || mark.Finished.Before(mark.Written) {
		t.Fatal(ack, mark, err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(s.oracle) != 0 {
		t.Fatal("leaked ACK waiter")
	}
}
