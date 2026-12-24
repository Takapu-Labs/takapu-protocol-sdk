package main

import (
	"errors"
	"fmt"
	"math/big"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/listing"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/router"
	"github.com/ethereum/go-ethereum/common"
)

// swapConfig is one quote request: the pair, the direction, and the amount.
// Listing supplies the pair metadata and fee. Maker is optional; leave it empty
// to quote every Maker's cached book for the pair and use the best one.
// AmountIn uses the input token's native units.
type swapConfig struct {
	ChainID     uint64 `json:"chain_id"`
	PairID      uint32 `json:"pair_id"`
	Maker       string `json:"maker,omitempty"`
	Protocol    string `json:"protocol"`
	Recipient   string `json:"recipient"`
	TokenIn     string `json:"token_in"`
	TokenOut    string `json:"token_out"`
	AmountIn    string `json:"amount_in"`
	SlippageBPS uint32 `json:"slippage_bps"`
}

func positiveInteger(name, value string, bits int) (*big.Int, error) {
	for _, ch := range value {
		if ch < '0' || ch > '9' {
			return nil, fmt.Errorf("swap.%s must be a positive uint%d decimal string", name, bits)
		}
	}
	n, ok := new(big.Int).SetString(value, 10)
	if !ok || n.Sign() <= 0 || n.BitLen() > bits {
		return nil, fmt.Errorf("swap.%s must be a positive uint%d decimal string", name, bits)
	}
	return n, nil
}

func (s swapConfig) validate() error {
	if s.ChainID == 0 || s.PairID == 0 || s.SlippageBPS >= 10000 {
		return errors.New("swap requires positive chain_id/pair_id and slippage_bps below 10000")
	}
	for name, value := range map[string]string{
		"maker": s.Maker, "protocol": s.Protocol, "recipient": s.Recipient,
		"token_in": s.TokenIn, "token_out": s.TokenOut,
	} {
		if name == "maker" && value == "" {
			continue
		}
		if !common.IsHexAddress(value) || common.HexToAddress(value) == (common.Address{}) {
			return fmt.Errorf("swap.%s must be a nonzero EVM address", name)
		}
	}
	if common.HexToAddress(s.TokenIn) == common.HexToAddress(s.TokenOut) {
		return errors.New("swap token_in and token_out must differ")
	}
	if _, err := positiveInteger("amount_in", s.AmountIn, 256); err != nil {
		return err
	}
	return nil
}

func quoteConfig(pair listing.Pair) (router.QuoteConfig, error) {
	if !pair.Active {
		return router.QuoteConfig{}, fmt.Errorf("pair %d is inactive", pair.PairID)
	}
	metadata, err := pair.FrameParams()
	if err != nil {
		return router.QuoteConfig{}, err
	}
	params := router.QuoteConfig{Pair: metadata}
	if pair.Tax != nil && pair.Tax.RatePPM > 0 {
		params.FeeToken, params.FeeRatePPM = pair.Tax.Token, pair.Tax.RatePPM
	}
	return params, nil
}

// showSwap answers one quote request from the application's cache. books holds
// the current frame of each Maker for the requested pair, so the request does
// not wait for the stream. It quotes every book locally, keeps the largest net
// output, and builds calldata from that Maker's signed frame.
func (c config) showSwap(books []router.FrameUpdate, params router.QuoteConfig) error {
	s := c.Swap
	amountIn, err := positiveInteger("amount_in", s.AmountIn, 256)
	if err != nil {
		return err
	}
	tokenIn, tokenOut := common.HexToAddress(s.TokenIn), common.HexToAddress(s.TokenOut)
	var best router.FrameUpdate
	var amountOut *big.Int
	err = errors.New("no frame cached for the requested pair")
	for _, book := range books {
		// Quote checks the publication time and matches the locally held book.
		// Use protocol.Client.SimulateSwap to confirm the executable amount after decay.
		out, quoteErr := router.Quote(book.Frame, tokenIn, tokenOut, amountIn, params)
		if quoteErr != nil {
			err = quoteErr
			continue
		}
		if amountOut == nil || out.Cmp(amountOut) > 0 {
			best, amountOut = book, out
		}
	}
	if amountOut == nil {
		return err
	}
	minOut := new(big.Int).Mul(amountOut, new(big.Int).SetUint64(uint64(10000-s.SlippageBPS)))
	minOut.Quo(minOut, big.NewInt(10000))
	_, calldata, err := router.BuildSwap(best.Frame, tokenIn, tokenOut, amountIn, minOut, common.HexToAddress(s.Recipient))
	if err != nil {
		return err
	}
	c.logf("amount-out", "maker=%s books=%d amount_in_cap=%s amount_out=%s min_amount_out=%s (native token units; partial fills possible)", best.Key.Maker.Hex(), len(books), amountIn, amountOut, minOut)
	c.logf("calldata", "chain=%d to=%s data=0x%x", s.ChainID, s.Protocol, calldata)
	return nil
}
