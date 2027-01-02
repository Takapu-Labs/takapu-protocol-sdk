package protocol

import (
	"context"
	"errors"
	"fmt"
	"math/big"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle"
	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/accounts/abi/bind/v2"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// oracleExtensionABIJSON holds the protocol v2.1.0 entries for the Oracle. They
// are kept apart from the embedded protocol ABI, whose makerConfigs getter
// still has the three outputs of earlier versions.
const oracleExtensionABIJSON = `[
{"type":"function","name":"oracle","stateMutability":"view","inputs":[],"outputs":[{"name":"","type":"address"}]},
{"type":"function","name":"makerConfigs","stateMutability":"view","inputs":[{"name":"maker","type":"address"}],"outputs":[{"name":"stateChangedBlock","type":"uint32"},{"name":"active","type":"bool"},{"name":"customDecayEnabled","type":"bool"},{"name":"oracleEnabled","type":"bool"}]},
{"type":"error","name":"OraclePriceOutOfBounds","inputs":[]},
{"type":"error","name":"InvalidOracle","inputs":[]}
]`

var (
	oracleExtensionABI = mustABI(oracleExtensionABIJSON)
	oracleABI          = oracle.ABI()
)

var (
	// ErrOracleNotConfigured means the protocol has no Oracle set.
	ErrOracleNotConfigured = errors.New("protocol: no Oracle is configured")
	// ErrNoOraclePairMap means the maker has never set a pair map.
	ErrNoOraclePairMap = errors.New("protocol: maker has no Oracle pair map")
)

// Oracle reads the Oracle contract the protocol takes prices from at
// blockNumber (nil means latest). A zero address means none is configured.
func (c *Client) Oracle(ctx context.Context, blockNumber *big.Int) (common.Address, error) {
	values, err := c.call(ctx, oracleExtensionABI, c.cfg.Proxy, blockNumber, "oracle")
	if err != nil {
		return common.Address{}, err
	}
	return values[0].(common.Address), nil
}

// OracleEnabled reports whether the protocol applies the maker's Oracle prices
// at blockNumber (nil means latest). The protocol operator enables it per
// maker; until then swaps and quotes use the maker's signed frames unchanged.
func (c *Client) OracleEnabled(ctx context.Context, maker common.Address, blockNumber *big.Int) (bool, error) {
	values, err := c.call(ctx, oracleExtensionABI, c.cfg.Proxy, blockNumber, "makerConfigs", maker)
	if err != nil {
		return false, err
	}
	return values[3].(bool), nil
}

// OraclePairMapSeq reads the version of the maker's current pair map at
// blockNumber (nil means latest). Zero means no map has been set; the next map
// must carry this value plus one.
func (c *Client) OraclePairMapSeq(ctx context.Context, maker common.Address, blockNumber *big.Int) (uint64, error) {
	address, err := c.configuredOracle(ctx, blockNumber)
	if err != nil {
		return 0, err
	}
	return c.pairMapSeq(ctx, address, maker, blockNumber)
}

// OraclePairMap reads the maker's current pair map at blockNumber (nil means
// latest), ready for signing price updates. It returns ErrNoOraclePairMap when
// the maker has not set one. The map is checked against the Oracle's stored
// hash; a mismatch means the map changed between the reads, so read it again.
func (c *Client) OraclePairMap(ctx context.Context, maker common.Address, blockNumber *big.Int) (oracle.PairMap, error) {
	address, err := c.configuredOracle(ctx, blockNumber)
	if err != nil {
		return oracle.PairMap{}, err
	}
	seq, err := c.pairMapSeq(ctx, address, maker, blockNumber)
	if err != nil {
		return oracle.PairMap{}, err
	}
	if seq == 0 {
		return oracle.PairMap{}, ErrNoOraclePairMap
	}
	values, err := c.call(ctx, oracleABI, address, blockNumber, "getPairMap", maker)
	if err != nil {
		return oracle.PairMap{}, err
	}
	m, err := oracle.DecodePairMap(c.cfg.ChainID, address, maker, seq, values[0].([]uint32), values[1].([]uint16))
	if err != nil {
		return oracle.PairMap{}, err
	}
	values, err = c.call(ctx, oracleABI, address, blockNumber, "getPairMapHash", maker)
	if err != nil {
		return oracle.PairMap{}, err
	}
	if stored := common.Hash(values[0].([32]byte)); stored != m.Hash {
		return oracle.PairMap{}, fmt.Errorf("protocol: Oracle pair map hash %s does not match the map read (%s); read it again", stored, m.Hash)
	}
	return m, nil
}

// OraclePrice reads the stored Oracle price of one pair at blockNumber (nil
// means latest). A zero BaseTick means the pair has no Oracle price: it is not
// in the maker's map, was never written, or was written as zero. The price is
// returned as stored; whether the protocol applies it to a swap also depends
// on its age and on the maker's current frame.
func (c *Client) OraclePrice(ctx context.Context, maker common.Address, pairID uint32, blockNumber *big.Int) (oracle.Price, error) {
	address, err := c.configuredOracle(ctx, blockNumber)
	if err != nil {
		return oracle.Price{}, err
	}
	values, err := c.call(ctx, oracleABI, address, blockNumber, "getPrice", maker, pairID)
	if err != nil {
		return oracle.Price{}, err
	}
	price := values[0].(struct {
		BaseTick    *big.Int       `json:"baseTick"`
		SignedBlock uint32         `json:"signedBlock"`
		Signer      common.Address `json:"signer"`
	})
	if !price.BaseTick.IsUint64() || price.BaseTick.Uint64() > uint64(oracle.MaxTick) {
		return oracle.Price{}, errors.New("protocol: Oracle base tick exceeds uint24")
	}
	return oracle.Price{BaseTick: uint32(price.BaseTick.Uint64()), SignedBlock: price.SignedBlock, Signer: price.Signer}, nil
}

// SetOraclePairMap submits a pair map signed by the maker's frame signer to
// the map's Oracle. The map must carry the current on-chain seq plus one, and
// replaces the previous map as a whole: prices stored under the old map and
// price updates signed for it stop being valid. The protocol must have the
// maker registered and active. Transaction options and broadcast errors follow
// the rules of Swap.
func (c *Client) SetOraclePairMap(opts *bind.TransactOpts, m oracle.PairMap, signature []byte) (*types.Transaction, error) {
	if m.ChainID != c.cfg.ChainID {
		return nil, fmt.Errorf("protocol: pair map chain ID %d does not match client %d", m.ChainID, c.cfg.ChainID)
	}
	data, err := oracle.SetPairMapCalldata(m, signature)
	if err != nil {
		return nil, err
	}
	return c.transact(opts, m.Oracle, data)
}

func (c *Client) configuredOracle(ctx context.Context, blockNumber *big.Int) (common.Address, error) {
	address, err := c.Oracle(ctx, blockNumber)
	if err != nil {
		return common.Address{}, err
	}
	if address == (common.Address{}) {
		return common.Address{}, ErrOracleNotConfigured
	}
	return address, nil
}

func (c *Client) pairMapSeq(ctx context.Context, address, maker common.Address, blockNumber *big.Int) (uint64, error) {
	values, err := c.call(ctx, oracleABI, address, blockNumber, "seq", maker)
	if err != nil {
		return 0, err
	}
	seq := values[0].(*big.Int)
	if !seq.IsUint64() {
		return 0, errors.New("protocol: Oracle pair map seq exceeds uint64")
	}
	return seq.Uint64(), nil
}

// call reads one view function of a contract and decodes its outputs.
func (c *Client) call(ctx context.Context, definition abi.ABI, to common.Address, blockNumber *big.Int, method string, args ...any) ([]any, error) {
	if err := validateBlock(ctx, blockNumber); err != nil {
		return nil, err
	}
	data, err := definition.Pack(method, args...)
	if err != nil {
		return nil, err
	}
	raw, err := c.rpc.CallContract(ctx, ethereum.CallMsg{To: &to, Data: data}, blockNumber)
	if err != nil {
		return nil, ParseRevert(err)
	}
	values, err := definition.Unpack(method, raw)
	if err != nil {
		return nil, fmt.Errorf("protocol: decode %s: %w", method, err)
	}
	return values, nil
}
