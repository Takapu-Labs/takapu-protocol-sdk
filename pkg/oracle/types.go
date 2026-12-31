package oracle

import (
	"context"
	"math/big"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/frame"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/contract"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/gas"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/quote"
	"github.com/ethereum/go-ethereum/accounts/abi/bind/v2"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
)

type (
	Layout   = quote.Layout
	PairPlan = quote.PairPlan
	Stream   = quote.Stream
	Request  = quote.Request
	Schedule = quote.Schedule
	Window   = quote.Window

	GasReader           = gas.GasReader
	GasPool             = gas.GasPool
	GasStatus           = gas.GasStatus
	Lease               = gas.Lease
	Consumption         = gas.Consumption
	Execution           = gas.Execution
	ExecutionCorrection = gas.ExecutionCorrection

	Client              = contract.Client
	Price               = contract.Price
	PairMapSnapshot     = contract.PairMapSnapshot
	MapTransactionError = contract.MapTransactionError
	PreparedUpdate      = contract.PreparedUpdate
	SignTiming          = contract.SignTiming
)

// PlanSlots replaces the complete map. See [quote.PlanSlots] for placement rules.
func PlanSlots(ids []uint32, locations []uint16, desired []PairPlan) (Layout, error) {
	return quote.PlanSlots(ids, locations, desired)
}

// Unpack decodes the contract's low byte, block and eight uint24 prices.
func Unpack(word *big.Int) (slot uint8, head uint32, ticks [8]uint32, err error) {
	return quote.Unpack(word)
}

// StreamUUID returns the first 16 bytes of keccak256(abi.encode(chainID, maker, slot)).
func StreamUUID(chainID uint64, maker common.Address, slot uint8) string {
	return quote.StreamUUID(chainID, maker, slot)
}

// NewStream owns a sequence across reconnects, cancellations and replacements.
func NewStream(chainID uint64, maker common.Address, slot uint8) *Stream {
	return quote.NewStream(chainID, maker, slot)
}

// ErrNoPayer is shared with [gas.ErrNoPayer].
var ErrNoPayer = gas.ErrNoPayer

// NewGasPool registers dedicated payers with a balance floor in wei. See [gas.NewGasPool].
func NewGasPool(payers []*bind.TransactOpts, signer common.Address, minimum *big.Int) (*GasPool, error) {
	return gas.NewGasPool(payers, signer, minimum)
}

// DerivePayers uses BIP-44 Ethereum paths from index zero. See [gas.DerivePayers].
func DerivePayers(phrase string, size int, chainID uint64) ([]*bind.TransactOpts, error) {
	return gas.DerivePayers(phrase, size, chainID)
}

// ErrPayerRPC is shared with [contract.ErrPayerRPC].
var ErrPayerRPC = contract.ErrPayerRPC

// NewClient verifies the Oracle and Maker signer. The caller owns the RPC client.
func NewClient(ctx context.Context, chain *ethclient.Client, chainID uint64, protocol, maker common.Address, signer frame.Signer) (*Client, error) {
	return contract.NewClient(ctx, chain, chainID, protocol, maker, signer)
}

// SlotUpdate replaces all occupied ticks. Frame refreshes depth. Zero Qty preserves quantity.
// Explicit zero ticks request Frame fallback on inclusion. A seed or
// refresh of managed Frames requires positive ticks for the entire batch.
type SlotUpdate struct {
	SlotID uint8
	Ticks  map[uint32]uint32
	Frame  bool
	Qty    uint32
}

// Delivery reports admission. A confirmed cancellation reports the effective barrier deadline.
// Failed deliveries retain the requested deadline. Unknown means the peer may have received the request.
type Delivery struct {
	SlotID          uint8
	Seq, Deadline   uint64
	Cancel, Unknown bool
	TxHash          common.Hash
	Err             error
}
