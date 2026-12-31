//go:build stress

package stream

import (
	"os"
	"runtime"
	"runtime/pprof"
	"sync"
	"testing"
	"time"

	pb "github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/types"
)

// Exercise the real SDK socket and write gate. The peer only reverses ACKs,
// so this is independent of contract validation and Relayer throughput.
func TestOracleSessionSoak(t *testing.T) {
	duration := time.Minute
	if raw := os.Getenv("ORACLE_SOAK_DURATION"); raw != "" {
		var err error
		if duration, err = time.ParseDuration(raw); err != nil || duration <= 0 {
			t.Fatal("invalid ORACLE_SOAK_DURATION")
		}
	}
	before, heap := runtime.NumGoroutine(), liveHeap()
	t.Run("updates_and_cancels", func(t *testing.T) { soakOracleSession(t, duration) })
	deadline := time.Now().Add(3 * time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	after := runtime.NumGoroutine()
	t.Logf("after shutdown goroutines=%d->%d heap_bytes=%d->%d", before, after, heap, liveHeap())
	if after > before {
		_ = pprof.Lookup("goroutine").WriteTo(os.Stderr, 1)
		t.Fatal("SDK workers still running after shutdown")
	}
}

func liveHeap() uint64 {
	runtime.GC()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	return mem.HeapAlloc
}

func soakOracleSession(t *testing.T, duration time.Duration) {
	const width = 32
	server := reversingOracleServer(t, width)
	defer server.Close()
	m, err := DialMaker(t.Context(), MakerConfig{Connection: lifecycleConfig(server.URL)})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	start := time.Now()
	measure := start
	var rounds uint64
	for time.Since(start) < duration {
		oracleSessionRound(t, m, width, rounds)
		if t.Failed() {
			return
		}
		rounds++
		if time.Now().Before(measure) {
			continue
		}
		t.Logf("elapsed=%s requests=%d goroutines=%d heap_bytes=%d", time.Since(start).Round(time.Millisecond), rounds*width, runtime.NumGoroutine(), liveHeap())
		if err := m.Reconnect(t.Context()); err != nil {
			t.Fatal(err)
		}
		measure = time.Now().Add(10 * time.Second)
	}
	t.Logf("requests=%d generations=%d", rounds*width, m.Status().Generation)
}

func oracleSessionRound(t *testing.T, m *Maker, width int, round uint64) {
	var wg sync.WaitGroup
	for i := range width {
		wg.Go(func() {
			end := round*uint64(width) + uint64(i) + 10
			q := &pb.OracleUpdate{ChainId: 31337, SlotId: uint32(i), Seq: round + 1, MaxBlockNumber: end}
			if (uint64(i)+round)%4 != 0 {
				q.Tx = []byte{1}
			}
			a, err := m.UpdateOracleAtGeneration(t.Context(), q, 0)
			if err != nil || a.Outcome != pb.OracleAck_RELAYER_ACCEPTED || a.MaxBlockNumber != end || a.AcceptedBlockNumber != end-2 {
				t.Errorf("slot=%d expected=%d ack=%v err=%v", i, end, a, err)
			}
		})
	}
	wg.Wait()
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.current
	if s == nil || len(s.oracle) != 0 || len(s.cancelByStream) != 0 || s.cancelWrites != 0 || s.cancelsDone != nil {
		t.Fatal("session closed or retained pending responses or cancellation state")
	}
}
