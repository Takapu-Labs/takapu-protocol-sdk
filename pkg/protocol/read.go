package protocol

import (
	"context"
	"errors"
	"fmt"
	"math/big"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
)

// PairConfig contains the pair's on-chain tokens, native-unit scales and fee.
// FeeRate is measured in parts per million. Inactive pairs are returned as data;
// callers must check Active before constructing a swap.
type PairConfig struct {
	BaseToken     common.Address
	QuoteToken    common.Address
	PriceTickSize *big.Int
	LotSize       *big.Int
	Active        bool
	FeeToken      common.Address
	FeeRate       uint32
}

// PairConfig reads a registered pair at one explicit block (nil means latest).
// Its fee fields determine the pair fee. It rejects missing or invalid
// configurations and does not cache the result.
func (c *Client) PairConfig(ctx context.Context, pairID uint32, blockNumber *big.Int) (PairConfig, error) {
	if err := validateBlock(ctx, blockNumber); err != nil {
		return PairConfig{}, err
	}
	if pairID == 0 {
		return PairConfig{}, errors.New("protocol: pair ID must be positive")
	}
	data, err := contractABI.Pack("pairConfigs", pairID)
	if err != nil {
		return PairConfig{}, err
	}
	raw, err := c.rpc.CallContract(ctx, ethereum.CallMsg{To: &c.cfg.Proxy, Data: data}, blockNumber)
	if err != nil {
		return PairConfig{}, ParseRevert(err)
	}
	values, err := contractABI.Unpack("pairConfigs", raw)
	if err != nil {
		return PairConfig{}, fmt.Errorf("protocol: decode pair configuration: %w", err)
	}
	if len(values) != 7 {
		return PairConfig{}, errors.New("protocol: malformed pair configuration")
	}
	cfg := PairConfig{
		BaseToken: values[0].(common.Address), QuoteToken: values[1].(common.Address),
		PriceTickSize: values[2].(*big.Int), LotSize: values[3].(*big.Int),
		Active: values[4].(bool), FeeToken: values[5].(common.Address),
	}
	if cfg.BaseToken == (common.Address{}) || cfg.QuoteToken == (common.Address{}) || cfg.BaseToken == cfg.QuoteToken {
		return PairConfig{}, errors.New("protocol: pair is unregistered or has invalid tokens")
	}
	if cfg.PriceTickSize.Sign() <= 0 || cfg.PriceTickSize.BitLen() > 128 || cfg.LotSize.Sign() <= 0 || cfg.LotSize.BitLen() > 128 {
		return PairConfig{}, errors.New("protocol: pair scales must be positive uint128 values")
	}
	// The ABI decoder represents uint24 as *big.Int. Check the full value
	// before narrowing it so malformed responses cannot silently truncate.
	feeRate := values[6].(*big.Int)
	if !feeRate.IsUint64() || feeRate.Uint64() >= uint64(PPMDenominator) {
		return PairConfig{}, errors.New("protocol: pair fee rate must be below 1000000 PPM")
	}
	cfg.FeeRate = uint32(feeRate.Uint64())
	if (cfg.FeeRate == 0) != (cfg.FeeToken == (common.Address{})) ||
		(cfg.FeeToken != (common.Address{}) && cfg.FeeToken != cfg.BaseToken && cfg.FeeToken != cfg.QuoteToken) {
		return PairConfig{}, errors.New("protocol: invalid pair fee token")
	}
	return cfg, nil
}

// FeeRecipient reads the protocol's global fee recipient at one explicit block
// (nil means latest). A zero address means the recipient is unset.
func (c *Client) FeeRecipient(ctx context.Context, blockNumber *big.Int) (common.Address, error) {
	if err := validateBlock(ctx, blockNumber); err != nil {
		return common.Address{}, err
	}
	data, err := contractABI.Pack("feeRecipient")
	if err != nil {
		return common.Address{}, err
	}
	raw, err := c.rpc.CallContract(ctx, ethereum.CallMsg{To: &c.cfg.Proxy, Data: data}, blockNumber)
	if err != nil {
		return common.Address{}, ParseRevert(err)
	}
	values, err := contractABI.Unpack("feeRecipient", raw)
	if err != nil {
		return common.Address{}, fmt.Errorf("protocol: decode fee recipient: %w", err)
	}
	if len(values) != 1 {
		return common.Address{}, errors.New("protocol: malformed fee recipient")
	}
	return values[0].(common.Address), nil
}

// MakerConfig contains the maker's lifecycle cutoff and operator settings.
type MakerConfig struct {
	StateChangedBlock  uint32
	Active             bool
	CustomDecayEnabled bool
}

// MakerConfig reads the maker registration at blockNumber (nil means latest).
func (c *Client) MakerConfig(ctx context.Context, maker common.Address, blockNumber *big.Int) (MakerConfig, error) {
	var cfg MakerConfig
	if err := c.readConfig(ctx, blockNumber, &cfg, "makerConfigs", maker); err != nil {
		return MakerConfig{}, err
	}
	return cfg, nil
}

// EffectiveDecayConfig reads the curve selected by the contract for pairID
// at blockNumber (nil means latest). An unset curve returns ErrInvalidDecayConfig.
func (c *Client) EffectiveDecayConfig(ctx context.Context, pairID uint32, blockNumber *big.Int) (DecayConfig, error) {
	if pairID == 0 {
		return DecayConfig{}, errors.New("protocol: pair ID must be positive")
	}
	// The function returns a single tuple containing the four config fields.
	var out struct{ Config DecayConfig }
	if err := c.readConfig(ctx, blockNumber, &out, "effectiveDecayConfig", pairID); err != nil {
		return DecayConfig{}, err
	}
	if err := out.Config.Validate(); err != nil {
		return DecayConfig{}, err
	}
	return out.Config, nil
}

func (c *Client) readConfig(ctx context.Context, blockNumber *big.Int, out any, method string, args ...any) error {
	if err := validateBlock(ctx, blockNumber); err != nil {
		return err
	}
	data, err := contractABI.Pack(method, args...)
	if err != nil {
		return err
	}
	raw, err := c.rpc.CallContract(ctx, ethereum.CallMsg{To: &c.cfg.Proxy, Data: data}, blockNumber)
	if err != nil {
		return ParseRevert(err)
	}
	if err := contractABI.UnpackIntoInterface(out, method, raw); err != nil {
		return fmt.Errorf("protocol: decode %s: %w", method, err)
	}
	return nil
}

// Allowance reads the owner's ERC-20 allowance at the latest block, always using
// this client's protocol proxy as spender. The amount is in token native units.
func (c *Client) Allowance(ctx context.Context, token, owner common.Address) (*big.Int, error) {
	if err := validateBlock(ctx, nil); err != nil {
		return nil, err
	}
	if token == (common.Address{}) || owner == (common.Address{}) {
		return nil, errors.New("protocol: token and owner must be nonzero")
	}
	data, err := tokenABI.Pack("allowance", owner, c.cfg.Proxy)
	if err != nil {
		return nil, err
	}
	raw, err := c.rpc.CallContract(ctx, ethereum.CallMsg{To: &token, Data: data}, nil)
	if err != nil {
		return nil, ParseRevert(err)
	}
	values, err := tokenABI.Unpack("allowance", raw)
	if err != nil {
		return nil, fmt.Errorf("protocol: decode allowance: %w", err)
	}
	if len(values) != 1 {
		return nil, errors.New("protocol: malformed allowance result")
	}
	return values[0].(*big.Int), nil
}
