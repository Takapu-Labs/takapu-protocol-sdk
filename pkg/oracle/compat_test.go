package oracle_test

import (
	"errors"
	"testing"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/contract"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/gas"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/quote"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/transport"
	"github.com/ethereum/go-ethereum/common"
)

// requireType checks assignability at compile time.
func requireType[T any](T) {}

// An existing integration may pass results across the two API surfaces.
// The aliases must preserve method sets, callback types and error identity.
func TestRootPackageCompatibility(t *testing.T) {
	requireType[func(*oracle.Publisher) *contract.Client]((*oracle.Publisher).Client)
	requireType[func(*gas.GasPool, uint8, uint64, uint64) (*oracle.Lease, error)]((*oracle.GasPool).Acquire)
	requireType[func(*contract.Client) common.Address]((*oracle.Client).Address)
	requireType[func(*gas.Lease, quote.Schedule) uint64]((*oracle.Lease).IsolateSlow)
	_ = oracle.Config{Schedule: quote.Schedule{}, OnGas: func(int, uint64, gas.GasStatus) {}}
	if !errors.Is(oracle.ErrPayerRPC, contract.ErrPayerRPC) || !errors.Is(oracle.ErrNoPayer, gas.ErrNoPayer) {
		t.Fatal("sentinel identity changed")
	}
	layout, err := oracle.PlanSlots(nil, nil, []quote.PairPlan{{ID: 7, Group: "usd"}})
	if err != nil {
		t.Fatal(err)
	}
	requireType[quote.Layout](layout)
	word, err := layout.Pack(0, 42, map[uint32]uint32{7: 3000})
	if err != nil {
		t.Fatal(err)
	}
	slot, head, ticks, err := oracle.Unpack(word)
	if err != nil || slot != 0 || head != 42 || ticks[0] != 3000 {
		t.Fatal(slot, head, ticks, err)
	}
	owner := common.Address{1}
	stream := oracle.NewStream(97, owner, slot)
	msg := transport.Message{Request: stream.Next(nil, 44)}
	if msg.Request.UUID != quote.StreamUUID(97, owner, slot) || msg.Request.Deadline != 44 {
		t.Fatal(msg)
	}
	var old *oracle.MapTransactionError
	if !errors.As(&contract.MapTransactionError{Err: errors.New("pending")}, &old) {
		t.Fatal("lost transaction error")
	}
}
