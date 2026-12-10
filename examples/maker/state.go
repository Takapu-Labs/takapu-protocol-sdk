package main

import (
	"context"
	"errors"
	"fmt"
	"math/big"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/frame"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/protocol"
	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
)

type chainState struct {
	Pair              frame.PairParams
	StateChangedBlock uint32
	Block             string
	FeeToken          common.Address
	FeeRatePPM        uint32
	BaseBalance       string
	QuoteBalance      string
}

// loadState reads pair parameters, maker lifecycle and balances at one block.
func loadState(ctx context.Context, rpc *ethclient.Client, contract *protocol.Client, c config) (chainState, error) {
	var state chainState
	c.logf("state", "Loading Pair parameters, maker lifecycle and balances at the latest block...")
	head, err := rpc.HeaderByNumber(ctx, nil)
	if err != nil {
		return state, err
	}
	if head == nil || head.Number == nil || head.Number.Sign() < 0 {
		return state, errors.New("RPC returned a block without a valid number")
	}
	call := func(address common.Address, signature string, args []byte, size int) ([]byte, error) {
		data := append(crypto.Keccak256([]byte(signature))[:4], args...)
		raw, err := rpc.CallContract(ctx, ethereum.CallMsg{To: &address, Data: data}, head.Number)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", signature, err)
		}
		if len(raw) != size {
			return nil, fmt.Errorf("%s: unexpected ABI response length %d", signature, len(raw))
		}
		return raw, nil
	}
	maker := common.HexToAddress(c.Maker)
	makerConfig, err := contract.MakerConfig(ctx, maker, head.Number)
	if err != nil {
		return state, err
	}
	if !makerConfig.Active {
		return state, fmt.Errorf("maker %s is inactive", maker.Hex())
	}
	state.StateChangedBlock = makerConfig.StateChangedBlock
	c.logf("state", "Maker lifecycle cutoff block=%d", state.StateChangedBlock)
	pairConfig, err := contract.PairConfig(ctx, c.Pair.ID, head.Number)
	if err != nil {
		return state, err
	}
	pair := frame.PairParams{
		PairID:        c.Pair.ID,
		BaseToken:     pairConfig.BaseToken,
		QuoteToken:    pairConfig.QuoteToken,
		PriceTickSize: pairConfig.PriceTickSize,
		LotSize:       pairConfig.LotSize,
	}
	state.FeeToken, state.FeeRatePPM = pairConfig.FeeToken, pairConfig.FeeRate
	for _, token := range []struct {
		address  common.Address
		decimals *uint8
		balance  *string
	}{
		{address: pair.BaseToken, decimals: &pair.BaseDecimals, balance: &state.BaseBalance},
		{address: pair.QuoteToken, decimals: &pair.QuoteDecimals, balance: &state.QuoteBalance},
	} {
		raw, err := call(token.address, "decimals()", nil, 32)
		if err != nil {
			return state, err
		}
		*token.decimals = uint8(new(big.Int).SetBytes(raw).Uint64())
		raw, err = call(token.address, "balanceOf(address)", common.LeftPadBytes(maker.Bytes(), 32), 32)
		if err != nil {
			return state, err
		}
		*token.balance = new(big.Int).SetBytes(raw).String()
	}
	state.Pair, state.Block = pair, head.Number.String()
	c.logf("pair", "Pair %d loaded; base=%s (%d decimals), quote=%s (%d decimals)", pair.PairID, pair.BaseToken.Hex(), pair.BaseDecimals, pair.QuoteToken.Hex(), pair.QuoteDecimals)
	c.logf("pair", "1 lot=%s base; raw priceTickSize=%s; fee=%d ppm (%s%%), fee token=%s", tokenUnits(pair.LotSize.String(), pair.BaseDecimals), pair.PriceTickSize, state.FeeRatePPM, tokenUnits(fmt.Sprint(state.FeeRatePPM), 4), state.FeeToken.Hex())
	return state, nil
}
