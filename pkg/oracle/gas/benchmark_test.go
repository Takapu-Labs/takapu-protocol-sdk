package gas

import (
	"runtime"
	"sync/atomic"
	"testing"

	"github.com/ethereum/go-ethereum/common"
)

// Measure the uncontended rotation path without RPC, HD derivation or signing.
func BenchmarkLeaseCycle(b *testing.B) {
	p := testPool(b, 32)
	b.ReportAllocs()
	for b.Loop() {
		l, err := p.Acquire(0, 10, 100)
		if err != nil {
			b.Fatal(err)
		}
		l.Finish(common.Hash{}, 0)
	}
}

// Concurrent slot writers contend for one pool without network or signing overhead.
func BenchmarkParallelLeases(b *testing.B) {
	if runtime.GOMAXPROCS(0) > 32 {
		b.Skip("use -cpu=32 or fewer workers for the 32-payer benchmark")
	}
	p := testPool(b, 32)
	var writers atomic.Uint32
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		slot := uint8(writers.Add(1) - 1)
		for pb.Next() {
			l, err := p.Acquire(slot, 10, 100)
			if err != nil {
				b.Error(err)
				return
			}
			l.Finish(common.Hash{}, 0)
		}
	})
}
