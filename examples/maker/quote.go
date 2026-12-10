package main

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/maker"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
)

// headPollInterval is how often prepareNextQuote rereads the head while it waits
// for a block after the maker lifecycle cutoff.
const headPollInterval = 200 * time.Millisecond

// prepareNextQuote applies the same signed block and durable version policy to
// WebSocket publishing and direct on-chain submission.
func prepareNextQuote(ctx context.Context, rpc *ethclient.Client, state chainState, signer localSigner, cfg *config, configPath string, i, count int) (maker.PublishParams, error) {
	// The signed block must be after the maker lifecycle cutoff. Right after the
	// maker is enabled the head is still the cutoff block, so wait for the next one.
	var head uint64
	for waiting := false; ; {
		var err error
		if head, err = rpc.BlockNumber(ctx); err != nil {
			return maker.PublishParams{}, err
		}
		if head > uint64(state.StateChangedBlock) {
			break
		}
		if !waiting {
			waiting = true
			cfg.logf("quote", "Head %d is not after the lifecycle cutoff %d; waiting for the next block", head, state.StateChangedBlock)
		}
		select {
		case <-ctx.Done():
			return maker.PublishParams{}, ctx.Err()
		case <-time.After(headPollInterval):
		}
	}
	if head > math.MaxUint32 {
		return maker.PublishParams{}, errors.New("signed block exceeds uint32")
	}
	signedBlock := uint32(head)
	updated := time.Now().Unix()
	if updated <= 0 || updated > math.MaxUint32 {
		return maker.PublishParams{}, errors.New("quote timestamp outside uint32 range")
	}
	major, minor := cfg.NextVersion.Major, cfg.NextVersion.Minor
	cfg.logf("quote", "%d/%d: version=(%d,%d), signed block=%d, updatedAt=%d", i+1, count, major, minor, signedBlock, updated)
	params := maker.PublishParams{
		ChainID:      cfg.ChainID,
		Protocol:     common.HexToAddress(cfg.Protocol),
		Maker:        common.HexToAddress(cfg.Maker),
		Pair:         state.Pair,
		Bids:         cfg.Quote.Bids,
		Asks:         cfg.Quote.Asks,
		SignedBlock:  signedBlock,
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
