package main

import (
	"context"
	"fmt"
	"math"
	"math/big"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/maker"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/protocol"
	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
)

// pairParams reads the on-chain parameters of the given pairs: their tokens,
// the tokens' decimals, the price tick size and the lot size. A price sent
// with other values than the protocol's would be a different price on chain.
func pairParams(ctx context.Context, eth *ethclient.Client, client *protocol.Client, ids []uint32) (map[uint32]maker.PairParams, error) {
	decimals := func(token common.Address) (uint8, error) {
		call := ethereum.CallMsg{To: &token, Data: crypto.Keccak256([]byte("decimals()"))[:4]}
		raw, err := eth.CallContract(ctx, call, nil)
		if err != nil {
			return 0, fmt.Errorf("decimals of token %s: %w", token, err)
		}
		value := new(big.Int).SetBytes(raw)
		if len(raw) != 32 || !value.IsUint64() || value.Uint64() > math.MaxUint8 {
			return 0, fmt.Errorf("decimals of token %s: unexpected answer", token)
		}
		return uint8(value.Uint64()), nil
	}
	pairs := make(map[uint32]maker.PairParams, len(ids))
	for _, id := range ids {
		cfg, err := client.PairConfig(ctx, id, nil)
		if err != nil {
			return nil, fmt.Errorf("pair %d: %w", id, err)
		}
		base, err := decimals(cfg.BaseToken)
		if err != nil {
			return nil, fmt.Errorf("pair %d: %w", id, err)
		}
		quote, err := decimals(cfg.QuoteToken)
		if err != nil {
			return nil, fmt.Errorf("pair %d: %w", id, err)
		}
		pairs[id] = maker.PairParams{
			PairID: id, BaseToken: cfg.BaseToken, QuoteToken: cfg.QuoteToken,
			BaseDecimals: base, QuoteDecimals: quote, PriceTickSize: cfg.PriceTickSize, LotSize: cfg.LotSize,
		}
		fmt.Printf("pair %d: price tick size %s, base %d decimals, quote %d decimals\n", id, cfg.PriceTickSize, base, quote)
	}
	return pairs, nil
}
