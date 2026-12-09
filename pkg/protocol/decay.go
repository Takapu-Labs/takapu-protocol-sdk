package protocol

import (
	"errors"
	"fmt"
	"math/big"
)

var (
	// ErrInvalidDecayConfig indicates that on-chain decay constraints are violated.
	ErrInvalidDecayConfig = errors.New("protocol: invalid decay configuration")
	// ErrExpiredFrame indicates a frame whose age has reached the configured limit.
	ErrExpiredFrame = errors.New("protocol: frame has expired")
)

// DecayConfig describes the default or pair-specific curve in blocks since the
// signed target block. MaxDecayPpm is the maximum output haircut in parts per million.
type DecayConfig struct {
	DecayStartBlocks uint32
	DecayEndBlocks   uint32
	MaxAgeBlocks     uint32
	MaxDecayPpm      uint32
}

// Validate checks the exact on-chain configuration constraints.
func (c DecayConfig) Validate() error {
	if c.DecayStartBlocks >= c.DecayEndBlocks || c.DecayEndBlocks >= c.MaxAgeBlocks || c.MaxDecayPpm >= PPMDenominator {
		return ErrInvalidDecayConfig
	}
	return nil
}

// DecayPPM computes the base decay for a stored frame at blockNumber.
// Age saturates at zero on a reorg. A maker's custom decay can override the result.
func DecayPPM(targetBlock uint32, blockNumber uint64, cfg DecayConfig) (uint32, error) {
	if err := cfg.Validate(); err != nil {
		return 0, err
	}
	if blockNumber <= uint64(targetBlock) {
		return 0, nil
	}
	age := blockNumber - uint64(targetBlock)
	if age >= uint64(cfg.MaxAgeBlocks) {
		return 0, ErrExpiredFrame
	}
	start, end := uint64(cfg.DecayStartBlocks), uint64(cfg.DecayEndBlocks)
	if age <= start {
		return 0, nil
	}
	if age >= end {
		return cfg.MaxDecayPpm, nil
	}
	return uint32(uint64(cfg.MaxDecayPpm) * (age - start) / (end - start)), nil
}

// ApplyDecay returns floor(grossAmountOut*decayPpm/1e6) and the amount remaining
// after that deduction. Both results are fresh objects. Output fees have not yet
// been deducted from decayedGross.
func ApplyDecay(grossAmountOut *big.Int, decayPpm uint32) (decayAmount, decayedGross *big.Int, err error) {
	if err = uint256("grossAmountOut", grossAmountOut, false); err != nil {
		return nil, nil, err
	}
	if decayPpm >= PPMDenominator {
		return nil, nil, fmt.Errorf("protocol: decay PPM must be below %d", PPMDenominator)
	}
	decayAmount = new(big.Int).Mul(grossAmountOut, new(big.Int).SetUint64(uint64(decayPpm)))
	decayAmount.Quo(decayAmount, new(big.Int).SetUint64(uint64(PPMDenominator)))
	return decayAmount, new(big.Int).Sub(grossAmountOut, decayAmount), nil
}
