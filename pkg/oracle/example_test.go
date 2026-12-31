package oracle_test

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle"
	"github.com/ethereum/go-ethereum/common"
)

func ExamplePlanSlots() {
	// Pair 7 already occupies the second position of slot 0.
	layout, err := oracle.PlanSlots([]uint32{7}, []uint16{2}, []oracle.PairPlan{
		{ID: 7, Group: "ETH"}, {ID: 9, Group: "ETH"}, {ID: 11, Group: "BTC"},
	})
	if err != nil {
		panic(err)
	}
	ids, locations, err := layout.Encode()
	if err != nil {
		panic(err)
	}
	fmt.Println(ids, locations)

	// Update pair 9, retaining pair 7's current tick in the same word.
	word, err := layout.Pack(0, 101, map[uint32]uint32{7: 1500, 9: 1510})
	if err != nil {
		panic(err)
	}
	slot, block, ticks, err := oracle.Unpack(word)
	if err != nil {
		panic(err)
	}
	fmt.Println(slot, block, ticks)
	// Output:
	// [7 9 11] [2 1 257]
	// 0 101 [1510 1500 0 0 0 0 0 0]
}

func ExampleSchedule_Next() {
	schedule := oracle.Schedule{IntervalMS: 1000, CutoffMS: 800, BufferMS: 50, ValidBlocks: 2}
	if err := schedule.Validate(); err != nil {
		panic(err)
	}
	before := schedule.Next(time.UnixMilli(1749), 101)
	at := schedule.Next(time.UnixMilli(1750), 101)
	fmt.Println(before.CutoffMS, at.CutoffMS, at.Deadline)
	// Output: 1750 2750 103
}

func TestStreamNextPreservesIdentityAcrossCancellation(t *testing.T) {
	stream := oracle.NewStream(56, common.HexToAddress("0x1234"), 3)
	raw := []byte{1, 2, 3}
	quote := stream.Next(raw, 103)
	cancel := stream.Next(nil, 103)
	if !bytes.Equal(quote.Tx, raw) || cancel.UUID != quote.UUID || cancel.Seq <= quote.Seq || len(cancel.Tx) != 0 {
		t.Fatalf("quote = %+v, cancellation = %+v", quote, cancel)
	}
}
