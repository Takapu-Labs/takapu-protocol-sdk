package execution

import (
	"context"
	"errors"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"golang.org/x/sync/errgroup"
)

// HeaderReader supplies exact block headers for both transaction and receipt checks.
type HeaderReader interface {
	HeaderByNumber(context.Context, *big.Int) (*types.Header, error)
}

// BranchBatch bounds concurrent reads for one contiguous proof.
const BranchBatch = 16

// ErrBranch indicates a broken parent link. An RPC error leaves the proof incomplete.
var ErrBranch = errors.New("disconnected block headers")

// A provider serving a stale height must never shorten the branch proof.
func HeaderAt(ctx context.Context, chain HeaderReader, height *big.Int) (*types.Header, error) {
	h, err := chain.HeaderByNumber(ctx, height)
	if err == nil && (h == nil || h.Number == nil || h.Number.Cmp(height) != 0) {
		return nil, errors.New("unexpected header height")
	}
	return h, err
}

// Link reads at most one batch concurrently and verifies the parents in height
// order. The supplied tip is the final link when the batch reaches its height.
func Link(ctx context.Context, chain HeaderReader, anchor *types.Header, height uint64, hash common.Hash, n uint64) (common.Hash, error) {
	if n > BranchBatch {
		return common.Hash{}, ErrBranch
	}
	var headers [BranchBatch]*types.Header
	var reads errgroup.Group

	for j := range n {
		h := height + j + 1
		if h == anchor.Number.Uint64() {
			headers[j] = anchor
			continue
		}
		reads.Go(func() (err error) {
			headers[j], err = HeaderAt(ctx, chain, new(big.Int).SetUint64(h))
			return err
		})
	}
	if err := reads.Wait(); err != nil {
		return common.Hash{}, err
	}
	for _, header := range headers[:n] {
		if header.ParentHash != hash {
			return common.Hash{}, ErrBranch
		}
		hash = header.Hash()
	}

	return hash, nil
}
