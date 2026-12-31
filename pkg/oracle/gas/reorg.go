package gas

import (
	"cmp"
	"context"
	"errors"
	"math/big"
	"slices"
	"sync"

	exec "github.com/Takapu-Labs/takapu-protocol-sdk/v2/internal/execution"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"golang.org/x/sync/errgroup"
)

// Verified prefix of a gap. Its end must still connect to the current branch.
type branchProof struct {
	start, hash common.Hash
	height      uint64
}

// Use each idle poll to verify the next parent link, avoiding a full walk on the next spend.
func (a *account) checkLastInclusion(ctx context.Context, chain GasReader, head uint64, last *types.Receipt) (common.Hash, error) {
	height := last.BlockNumber.Uint64()
	if proof := a.proof[0]; proof.start == last.BlockHash {
		height = proof.height
	}
	if !a.bound && !a.rollback && len(a.displaced) == 0 && height < head {
		next, err := exec.HeaderAt(ctx, chain, new(big.Int).SetUint64(height+1))
		if err != nil {
			return common.Hash{}, err
		}
		if ok, err := a.sameBranch(ctx, chain, next, []blockRef{receiptBlock(last)}); ok || err != nil {
			return last.BlockHash, err
		}
	}
	h, err := exec.HeaderAt(ctx, chain, last.BlockNumber)
	if err != nil {
		return common.Hash{}, err
	}
	return h.Hash(), nil
}

type blockRef struct {
	height uint64
	hash   common.Hash
}

func receiptBlock(r *types.Receipt) blockRef { return blockRef{r.BlockNumber.Uint64(), r.BlockHash} }

// Link each receipt to one tip in bounded batches. Resume only at checked parent links.
func (a *account) sameBranch(ctx context.Context, chain GasReader, anchor *types.Header, path []blockRef) (bool, error) {
	path = append(path, blockRef{anchor.Number.Uint64(), anchor.Hash()})
	for i, r := range path[:len(path)-1] {
		height, hash := r.height, r.hash
		end, want := path[i+1].height, path[i+1].hash

		proof := &a.proof[i]
		if height < end && proof.start == hash && proof.height <= end {
			height, hash = proof.height, proof.hash
		}
		for height < end { // Verify each parallel batch in order.
			if err := ctx.Err(); err != nil {
				return false, err
			}
			n := min(uint64(exec.BranchBatch), end-height)
			next, err := exec.Link(ctx, chain, anchor, height, hash, n)
			if errors.Is(err, exec.ErrBranch) {
				*proof = branchProof{}
				return false, nil
			}
			if err != nil {
				return false, err
			}
			hash = next
			height += n
			*proof = branchProof{start: r.hash, hash: hash, height: height}
		}
		if height != end || hash != want {
			*proof = branchProof{}
			return false, nil
		}
	}
	return true, nil
}

// Find the first changed spend. Stop at the nearest unchanged ancestor even if older reads stall.
func (a *account) repairStart(ctx context.Context, chain GasReader) (int, error) {
	first := len(a.history) - 1
	if first == 0 {
		return 0, nil
	}
	same := func(i int) (bool, error) {
		r := a.history[i].receipt
		h, err := exec.HeaderAt(ctx, chain, r.BlockNumber)
		return err == nil && h.Hash() == r.BlockHash, err
	}
	if ok, err := same(first - 1); ok || err != nil {
		return first, err
	}
	first--
	ctx, cancel := context.WithCancel(ctx)
	var checks [historyDepth]errgroup.Group
	var found [historyDepth]bool
	for i := range first {
		checks[i].Go(func() (err error) { found[i], err = same(i); return err })
		defer func() { _ = checks[i].Wait() }()
	}
	defer cancel()
	for first > 0 {
		if err := checks[first-1].Wait(); err != nil || found[first-1] {
			return first, err
		}
		first--
	}
	return first, nil
}

// Publish all changes against one anchor, rechecking it on rollback or rebound.
func (a *account) reconcileHistory(ctx context.Context, chain GasReader, head uint64, v accountRead, status *GasStatus, drop bool) error {
	n := len(a.history)
	if v.anchor == nil {
		var err error
		v.anchor, err = exec.HeaderAt(ctx, chain, new(big.Int).SetUint64(head))
		if err != nil {
			return err
		}
	}
	first, end := n, n
	if a.rollback {
		a.blocked = "nonce rollback"
		var err error
		first, err = a.repairStart(ctx, chain)
		if err != nil {
			return err
		}
		if first == 0 && a.history[0].hashes == nil {
			a.blocked = "reorg beyond history" // Require the original boundary exec.
			old := a.history[0].receipt
			if old.BlockHash != v.canonical {
				return nil
			}
			boundary := candidates{hashes: []common.Hash{old.TxHash}}
			r, _, err := boundary.stage(ctx, chain, head, false)
			if err != nil || r == nil || execution(r) != execution(old) {
				return err
			}
			first++
		}
		if drop {
			end--
		}
	}
	a.history = slices.Clone(a.history) // Stage on a private history.
	ok, err := a.verifyHistory(ctx, chain, v, first, end)
	if ok && err == nil && (a.rollback || len(a.displaced) > 0) {
		ok, err = a.confirmFork(ctx, chain, v, drop)
		if !ok && err == nil {
			a.discardRepair()
		}
	}
	if ok && err == nil {
		a.commitHistory(status, v, first, end)
	}
	return err
}

// Verify the anchor again after the walk. Retreats also require absence and matching nonces.
func (a *account) confirmFork(ctx context.Context, chain GasReader, v accountRead, drop bool) (bool, error) {
	var reads sync.WaitGroup
	var tip, lastHeader *types.Header
	var tipErr, lastErr, receiptErr error
	var absent bool
	var current accountRead
	reads.Go(func() { tip, tipErr = exec.HeaderAt(ctx, chain, v.anchor.Number) })
	if a.rollback {
		last := a.history[len(a.history)-1].receipt
		reads.Go(func() { lastHeader, lastErr = exec.HeaderAt(ctx, chain, last.BlockNumber) })
		if drop {
			reads.Go(func() { absent, receiptErr = receiptMissing(ctx, chain, last.TxHash) })
			current.readNonces(&reads, ctx, chain, a.payer.From, v.anchor.Number)
		}
	}
	reads.Wait()
	if err := errors.Join(tipErr, lastErr, receiptErr, current.nonceErr, current.pendingErr); err != nil {
		return false, err
	}
	withdrawn := !drop || absent && current.confirmed == v.confirmed && current.pending == v.confirmed
	return withdrawn && tip.Hash() == v.anchor.Hash() && (!a.rollback || lastHeader.Hash() == v.canonical), nil
}

// Stage winners and connect them to the same canonical branch before exposing corrections.
func (a *account) verifyHistory(ctx context.Context, chain GasReader, v accountRead, first, end int) (bool, error) {
	for i := end - 1; i >= first; i-- {
		v.resumed = cmp.Or(a.history[i].tentative, v.resumed)
	}
	if r := v.resumed; r != nil {
		lookup := receiptLookup{hash: r.TxHash, receipt: r}
		if ok, err := lookup.canonical(ctx, chain, v.anchor.Number.Uint64(), v.anchor); err != nil || !ok {
			a.discardRepair()
			return false, err
		}
	}
	path := make([]blockRef, 0, end-first+len(v.incoming)+2)
	if first > 0 {
		path = append(path, receiptBlock(a.history[first-1].receipt))
	}
	for i := first; i < end; i++ {
		record := &a.history[i]
		r, _, err := record.stage(ctx, chain, v.anchor.Number.Uint64(), false)
		if err != nil || r == nil {
			return false, err
		}
		path = append(path, receiptBlock(r))
	}
	if end < len(a.history) {
		replacement := blockRef{a.history[end].receipt.BlockNumber.Uint64(), v.canonical}
		i, _ := slices.BinarySearchFunc(path, replacement.height, func(r blockRef, h uint64) int { return cmp.Compare(r.height, h) })
		path = slices.Insert(path, i, replacement)
	}
	for _, r := range v.incoming {
		path = append(path, receiptBlock(r))
	}
	ok, err := a.sameBranch(ctx, chain, v.anchor, path) // Equal tip reads can hide a fork.
	if err == nil && !ok {
		a.discardRepair()
	}
	return ok, err
}

// Only interrupted proofs may retain provisional winners.
func (a *account) discardRepair() {
	clear(a.proof[:])
	a.discardIncoming()
	for i := range a.history {
		a.history[i].tentative = nil
	}
}

// Clear provisional spends while retaining hashes and earlier proven links.
func (a *account) discardIncoming() {
	a.tentative = nil
	for i := range a.displaced {
		a.displaced[i].tentative = nil
	}
}

// Apply corrections before a withdrawal or new spends. Outcome represents the last change.
func (a *account) commitHistory(status *GasStatus, v accountRead, first, end int) {
	n := len(a.history)
	for i := first; i < end; i++ {
		record := &a.history[i]
		r := record.tentative
		if old, current := execution(record.receipt), execution(r); old != current {
			change := ExecutionCorrection{Nonce: a.nonce - uint64(n-i), Previous: old, Canonical: current}
			status.Corrections = append(status.Corrections, change)
			status.Outcome = current.Outcome
		}
		record.receipt = r
	}
	if end < n {
		if len(a.hashes) > 0 || len(a.displaced) > 0 {
			a.displaced = append(a.displaced, candidates{hashes: a.hashes})
		}
		a.validThrough = max(a.validThrough, a.history[n-1].validThrough)
		a.candidates = candidates{hashes: a.history[n-1].hashes}
		a.history = a.history[:n-1]
		a.bound, a.nonce, status.Outcome = false, v.confirmed, "reorg"
	}
	for _, r := range v.incoming {
		a.record(r, status)
	}
	a.rollback = false
	a.discardRepair()
}
