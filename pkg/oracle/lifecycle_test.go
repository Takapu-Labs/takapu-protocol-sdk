package oracle

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/transport"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
)

// Idle SDK writers must shut down without waiting for another update.
// The CLI's blocked stdin is covered by TestInterruptCommandInputWithOpenWriter.
func TestStopInterruptsBlockedInput(t *testing.T) {
	server := testRPC(t, fixedHead{})
	d := Publisher{chain: ethclient.NewClient(rpc.DialInProc(server)), pool: &GasPool{}}
	defer d.chain.Close()
	d.head.Store(10)
	d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	d.startTest(t, ctx, nil, nil)
	cancel()
	select {
	case <-d.Done():
		if err := d.Close(); !errors.Is(err, context.Canceled) {
			t.Fatalf("stop: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("idle publisher did not stop")
	}
}

// Once the replacement input for this slot is invalid the prior price must
// not start a queued socket write. Other streams retain their own context.
func TestIncompleteInputInterruptsQueuedPrice(t *testing.T) {
	d := Publisher{layout: Layout{0: {1, 2}}}
	d.cfg.Schedule = Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}
	d.head.Store(10)
	s := &slotWorker{}
	j, err := d.prepare(s, marketEvent{received: time.Now(), Ticks: map[uint32]uint32{1: 3000, 2: 4000}})
	if err != nil {
		t.Fatal(err)
	}
	writer, stop := context.WithCancel(t.Context())
	defer stop()
	s.interrupt = stop
	if _, err = d.prepare(s, marketEvent{received: time.Now(), Ticks: map[uint32]uint32{1: 3001}}); err == nil {
		t.Fatal("incomplete input accepted")
	}
	if writer.Err() == nil || !s.invalid(j) {
		t.Fatal("old price can still be written after an invalid input")
	}
}

type blockedPriceWrite struct{}

func (blockedPriceWrite) Send(_ context.Context, m transport.Message) (transport.Reply, bool, error) {
	// The socket was never claimed before the original input expired.
	time.Sleep(time.Until(m.Cutoff))
	return transport.Reply{}, false, context.DeadlineExceeded
}

func TestLatePriceRetainsOriginalAgeBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, r := signingDemo(t, 1)
		defer drainSigningRPC(r)
		s := &slotWorker{stream: NewStream(31337, common.Address{1}, 0)}
		started := time.Now()
		j, err := d.prepare(s, marketEvent{received: started.Add(150*time.Millisecond - maxPriceAge), Ticks: map[uint32]uint32{1: 3000}})
		if err != nil {
			t.Fatal(err)
		}
		s.markReady(j.revision)
		err = d.submit(t.Context(), blockedPriceWrite{}, s, &j)
		elapsed := time.Since(started)
		if err == nil || s.uncertain || elapsed != 150*time.Millisecond {
			t.Fatal("old price escaped its age limit", elapsed, s.uncertain, err)
		}
	})
}
