package maker

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"slices"
	"sync/atomic"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/frame"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/accounts"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/protocol"
	pb "github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/types"
	"github.com/ethereum/go-ethereum/accounts/abi/bind/v2"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// Default gas limit of a price update: a base plus an amount per slot written.
// Unused gas is not charged.
const (
	oracleBaseGas    = 100_000
	oraclePerSlotGas = 30_000
)

// SetPairMapParams describes the maker's next pair map.
type SetPairMapParams struct {
	Maker  common.Address // Maker contract.
	Signer Signer         // The maker's frame signer.
	// Pairs is the complete new map; it replaces the current one as a whole.
	Pairs []oracle.PairLocation
}

// UpdatePricesParams describes one price update of a slot group.
type UpdatePricesParams struct {
	// PairMap is the maker's current map, as read with
	// protocol.Client.OraclePairMap, with the slot groups chosen by WithGroups.
	PairMap oracle.PairMap
	Signer  Signer // The maker's frame signer.
	// Accounts supplies the account that pays for the update. A pool serves one
	// maker: give every maker its own.
	Accounts *accounts.Pool
	// Prices holds the new price of every pair of exactly one slot group, by
	// pair ID, in quote tokens per base token. A price takes the place of the
	// base price of the pair's frame, the reference its levels are offsets
	// from; the levels keep their distance to it. Where the base price sits in
	// a book is up to whoever builds the frame. Publish puts it at the best
	// bid, or at the best ask when there are no bids, so for frames built by
	// Publish pass the new best bid. Prices round down to the pair's price
	// tick, like bids in Publish. "0" leaves the pair without an Oracle price,
	// so the protocol uses its frame unchanged.
	Prices map[uint32]string
	// Pairs holds the on-chain metadata of the priced pairs by pair ID. It may
	// hold more pairs than Prices.
	Pairs map[uint32]PairParams
	// Force asks the relayer to include the update in the target block whether
	// or not a taker transaction matches it.
	Force bool
	// GasFeeCap and GasTipCap are the EIP-1559 fees of the transaction, in wei
	// per gas. Both are required.
	GasFeeCap, GasTipCap *big.Int
	// GasLimit of the transaction. Zero uses 100,000 plus 30,000 per slot.
	GasLimit uint64
}

// PriceUpdate identifies an update that was written to marketstream. UUID and
// Seq match the OracleAck event that answers it.
type PriceUpdate struct {
	UUID  [16]byte // Quote stream of the slot group.
	Seq   uint64
	Slots []uint8 // Slots written, ascending.
	// TxHash, Account and Nonce identify the transaction the relayer may include.
	TxHash  common.Hash
	Account common.Address
	Nonce   uint64
	// TargetBlock is the block the update is expected to land in, SignedBlock
	// the block its prices are signed for (the one before TargetBlock), and
	// MaxBlockNumber the last block it can land in.
	TargetBlock    uint64
	SignedBlock    uint32
	MaxBlockNumber uint64
}

// CancelPricesParams names the quote stream to cancel.
type CancelPricesParams struct {
	ChainID uint64
	// UUID of the stream: PriceUpdate.UUID, or oracle.StreamUUID.
	UUID [16]byte
}

// SetPairMap signs params.Pairs as the maker's next pair map and submits it to
// the Oracle through client. It reads the current map version from the chain
// and signs the next one.
//
// The transaction sender pays gas; use an account outside the accounts.Pool.
// Once the transaction is included, read the map with
// protocol.Client.OraclePairMap and use it for price updates. Replacing a map
// discards the prices stored under the previous one, and price updates signed
// for it no longer apply. Transaction options and the returned transaction
// follow the rules of SubmitFrameUpdate.
func (m *Maker) SetPairMap(client *protocol.Client, opts *bind.TransactOpts, params SetPairMapParams) (*types.Transaction, error) {
	ctx, err := m.onchain(client, opts)
	if err != nil {
		return nil, err
	}
	address, err := client.Oracle(ctx, nil)
	if err != nil {
		return nil, err
	}
	if address == (common.Address{}) {
		return nil, protocol.ErrOracleNotConfigured
	}
	seq, err := client.OraclePairMapSeq(ctx, params.Maker, nil)
	if err != nil {
		return nil, err
	}
	next, err := oracle.NewPairMap(client.ChainID(), address, params.Maker, seq+1, params.Pairs)
	if err != nil {
		return nil, err
	}
	signature, err := oracle.SignPairMap(ctx, next, params.Signer)
	if err != nil {
		return nil, err
	}
	return client.SetOraclePairMap(opts, next, signature)
}

// UpdatePrices converts the prices of one slot group to ticks, signs them,
// wraps them in a transaction from a pool account and writes it to
// marketstream for conditional inclusion. It reads no chain state: the account,
// its nonce, the signed block and the inclusion deadline come from
// params.Accounts.
//
// Success confirms only a network write. The relayer's answer arrives through
// Next as an OracleAcked event carrying the same UUID and Seq; an accepted
// update is included only when the relayer's conditions are met, so read the
// price with protocol.Client.OraclePrice to see what landed. A newer update of
// the same group replaces an older one that has not landed. Updates are never
// replayed on reconnect.
//
// A PublishError distinguishes failures before sending, which leave the
// account free, from uncertain delivery. On uncertain delivery the returned
// PriceUpdate is still filled in and the account stays reserved like after a
// successful write. Callers must not mutate params while the call is running.
func (m *Maker) UpdatePrices(ctx context.Context, params UpdatePricesParams) (PriceUpdate, error) {
	fail := func(err error) (PriceUpdate, error) {
		return PriceUpdate{}, &PublishError{Outcome: NotSent, Err: err}
	}
	if m == nil || m.impl == nil {
		return fail(errors.New("maker: maker is not connected"))
	}
	if ctx == nil {
		return fail(errors.New("maker: context is nil"))
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	if params.Accounts == nil {
		return fail(errors.New("maker: account pool is required"))
	}
	if params.GasFeeCap == nil || params.GasTipCap == nil || params.GasTipCap.Sign() < 0 ||
		params.GasFeeCap.Cmp(params.GasTipCap) < 0 || params.GasFeeCap.BitLen() > 256 {
		return fail(errors.New("maker: gas fee cap and tip cap are required, with 0 <= tip cap <= fee cap"))
	}
	group, err := params.PairMap.StreamOf(slices.Collect(maps.Keys(params.Prices)))
	if err != nil {
		return fail(err)
	}
	ticks := make([][oracle.SlotPairs]uint32, len(group.Slots))
	for i, slot := range group.Slots {
		for position, id := range params.PairMap.SlotPairs(slot) {
			if id == 0 {
				continue
			}
			if ticks[i][position], err = oracleTick(params.Prices[id], params.Pairs[id], id); err != nil {
				return fail(fmt.Errorf("maker: pair %d: %w", id, err))
			}
		}
	}
	lease, err := params.Accounts.Acquire(group.ID)
	if err != nil {
		return fail(err)
	}
	update, raw, err := signPriceUpdate(ctx, params, group, ticks, lease)
	if err != nil {
		lease.Release()
		return fail(err)
	}
	update.Seq = nextOracleSeq()
	err = m.impl.UpdateOracle(ctx, &pb.OracleUpdate{
		ChainId: params.PairMap.ChainID, Uuid: update.UUID[:], Seq: update.Seq,
		Tx: raw, MaxBlockNumber: update.MaxBlockNumber, Force: params.Force,
	})
	var failed *PublishError
	if errors.As(err, &failed) && failed.Outcome == NotSent {
		lease.Release()
		return PriceUpdate{}, err
	}
	lease.Sent()
	return update, err
}

// CancelPrices withdraws the pending update of a quote stream, so the relayer
// no longer includes it. It returns the seq of the cancellation, which the
// answering OracleAcked event carries. An update that already landed is not
// affected; to remove a stored price, update it to "0". Errors are reported
// like those of UpdatePrices.
func (m *Maker) CancelPrices(ctx context.Context, params CancelPricesParams) (uint64, error) {
	fail := func(err error) (uint64, error) {
		return 0, &PublishError{Outcome: NotSent, Err: err}
	}
	if m == nil || m.impl == nil {
		return fail(errors.New("maker: maker is not connected"))
	}
	if ctx == nil {
		return fail(errors.New("maker: context is nil"))
	}
	if params.ChainID == 0 {
		return fail(errors.New("maker: chain ID must be positive"))
	}
	seq := nextOracleSeq()
	return seq, m.impl.UpdateOracle(ctx, &pb.OracleUpdate{ChainId: params.ChainID, Uuid: params.UUID[:], Seq: seq})
}

// oracleTick converts a pair's decimal price to its base tick; "0" is tick 0.
func oracleTick(price string, pair PairParams, pairID uint32) (uint32, error) {
	if price == "0" {
		return 0, nil
	}
	if pair.PairID != pairID {
		return 0, errors.New("pair metadata is missing")
	}
	if err := frame.ValidatePair(pair); err != nil {
		return 0, err
	}
	tick, err := quoteUnits(price, 18+int(pair.QuoteDecimals)-int(pair.BaseDecimals), pair.PriceTickSize, false)
	if err != nil {
		return 0, fmt.Errorf("price: %w", err)
	}
	return tick, nil
}

// signPriceUpdate builds the signed transaction that writes ticks to the
// group's slots with the lease's account, nonce and signed block.
func signPriceUpdate(ctx context.Context, params UpdatePricesParams, group oracle.Stream, ticks [][oracle.SlotPairs]uint32, lease *accounts.Lease) (PriceUpdate, []byte, error) {
	m := params.PairMap
	words := make([]*big.Int, len(group.Slots))
	for i, slot := range group.Slots {
		word, err := oracle.PackSlot(slot, lease.SignedBlock, ticks[i])
		if err != nil {
			return PriceUpdate{}, nil, err
		}
		words[i] = word
	}
	signature, err := oracle.SignPrices(ctx, m, words, params.Signer)
	if err != nil {
		return PriceUpdate{}, nil, err
	}
	data, err := oracle.UpdatePricesCalldata(m.Maker, words, signature)
	if err != nil {
		return PriceUpdate{}, nil, err
	}
	gas := params.GasLimit
	if gas == 0 {
		gas = oracleBaseGas + oraclePerSlotGas*uint64(len(words))
	}
	chainID := new(big.Int).SetUint64(m.ChainID)
	unsigned := types.NewTx(&types.DynamicFeeTx{
		ChainID: chainID, Nonce: lease.Nonce, To: &m.Oracle, Data: data, Gas: gas,
		GasFeeCap: params.GasFeeCap, GasTipCap: params.GasTipCap,
	})
	signed, err := lease.Sign(unsigned)
	if err != nil {
		return PriceUpdate{}, nil, fmt.Errorf("maker: sign transaction: %w", err)
	}
	if signed == nil {
		return PriceUpdate{}, nil, errors.New("maker: account signer returned no transaction")
	}
	// The account must sign for this chain and may only add a signature.
	signer := types.LatestSignerForChainID(chainID)
	sender, err := types.Sender(signer, signed)
	if err != nil {
		return PriceUpdate{}, nil, fmt.Errorf("maker: account %s signed for another chain or invalidly: %w", lease.From, err)
	}
	if sender != lease.From || signer.Hash(signed) != signer.Hash(unsigned) {
		return PriceUpdate{}, nil, fmt.Errorf("maker: account %s signer changed the transaction", lease.From)
	}
	raw, err := signed.MarshalBinary()
	if err != nil {
		return PriceUpdate{}, nil, err
	}
	return PriceUpdate{
		UUID:  oracle.StreamUUID(m.ChainID, m.Maker, group.ID),
		Slots: group.Slots, TxHash: signed.Hash(), Account: lease.From, Nonce: lease.Nonce,
		TargetBlock: lease.TargetBlock, SignedBlock: lease.SignedBlock, MaxBlockNumber: lease.MaxBlockNumber,
	}, raw, nil
}

// oracleSeq is the last sequence number handed out by this process.
var oracleSeq atomic.Uint64

// nextOracleSeq returns a sequence number above every earlier one: the clock
// in microseconds, or the previous number plus one when the clock has not moved.
func nextOracleSeq() uint64 {
	for {
		last := oracleSeq.Load()
		next := max(uint64(time.Now().UnixMicro()), last+1)
		if oracleSeq.CompareAndSwap(last, next) {
			return next
		}
	}
}

// onchain validates the inputs shared by the methods that send a transaction
// through a protocol client and returns the context of the transaction options.
func (m *Maker) onchain(client *protocol.Client, opts *bind.TransactOpts) (context.Context, error) {
	if m == nil {
		return nil, errors.New("maker: maker is nil")
	}
	if client == nil || client.ChainID() == 0 || client.Proxy() == (common.Address{}) {
		return nil, errors.New("maker: initialized protocol client is required")
	}
	if opts == nil || opts.Signer == nil || opts.From == (common.Address{}) {
		return nil, errors.New("maker: transaction options require sender and signer")
	}
	ctx := opts.Context
	if ctx == nil {
		ctx = context.Background()
	}
	return ctx, ctx.Err()
}
