package main

import (
	"context"
	"errors"
	"math"
	"math/big"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/pkg/maker"
	"github.com/Takapu-Labs/takapu-protocol-sdk/pkg/protocol"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
)

// prepareNextQuote applies the same target block and durable version policy to
// WebSocket publishing and direct on-chain submission.
func prepareNextQuote(ctx context.Context, rpc *ethclient.Client, contract *protocol.Client, state chainState, signer localSigner, cfg *config, configPath string, i, count int) (maker.PublishParams, error) {
	head, err := rpc.BlockNumber(ctx)
	if err != nil {
		return maker.PublishParams{}, err
	}
	if head >= math.MaxUint32 {
		return maker.PublishParams{}, errors.New("next target block exceeds uint32")
	}
	targetBlock := uint32(head + 1)
	if targetBlock <= state.StateChangedBlock {
		return maker.PublishParams{}, errors.New("target block must be after maker lifecycle cutoff")
	}
	decay, err := contract.EffectiveDecayConfig(ctx, state.Pair.PairID, new(big.Int).SetUint64(head))
	if err != nil {
		return maker.PublishParams{}, err
	}
	updated := time.Now().Unix()
	if updated <= 0 || updated > math.MaxUint32 {
		return maker.PublishParams{}, errors.New("quote timestamp outside uint32 range")
	}
	major, minor := cfg.NextVersion.Major, cfg.NextVersion.Minor
	cfg.logf("quote", "%d/%d: version=(%d,%d), target block=%d, updatedAt=%d, on-chain max age=%d blocks", i+1, count, major, minor, targetBlock, updated, decay.MaxAgeBlocks)
	params := maker.PublishParams{
		ChainID:      cfg.ChainID,
		Protocol:     common.HexToAddress(cfg.Protocol),
		Maker:        common.HexToAddress(cfg.Maker),
		Pair:         state.Pair,
		Bids:         cfg.Quote.Bids,
		Asks:         cfg.Quote.Asks,
		TargetBlock:  targetBlock,
		UpdatedAt:    uint32(updated),
		MajorVersion: major,
		MinorVersion: uint8(minor),
		Signer:       signer,
	}
	for index, bid := range params.Bids {
		cfg.logf("bid", "Level %d: price=%s quote/base, quantity=%s base", index+1, bid.Price, bid.Amount)
	}
	for index, ask := range params.Asks {
		cfg.logf("ask", "Level %d: price=%s quote/base, quantity=%s base", index+1, ask.Price, ask.Amount)
	}
	// Reserve before signing or submission, including NoSend and failed attempts.
	if err := cfg.reserveVersion(configPath); err != nil {
		return maker.PublishParams{}, err
	}
	cfg.logf("version", "Next version (%d,%d) saved; this quote version remains reserved even if signing or submission fails", cfg.NextVersion.Major, cfg.NextVersion.Minor)
	return params, nil
}
