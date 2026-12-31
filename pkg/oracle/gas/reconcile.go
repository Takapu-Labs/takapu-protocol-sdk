package gas

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"sync"
	"time"

	exec "github.com/Takapu-Labs/takapu-protocol-sdk/v2/internal/execution"
	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"golang.org/x/sync/singleflight"
)

// Share only concurrent initial header reads. A batch has one reader and
// deadline. Monitor workers have separate deadlines and a common revision.
// Never share the independent confirmation reads that commit a fork repair.
type sharedHeaders struct {
	GasReader
	group *singleflight.Group
	scope string
}

func (r sharedHeaders) HeaderByNumber(ctx context.Context, height *big.Int) (*types.Header, error) {
	key := r.scope + "/" + height.String() // A nil height denotes the latest tip.
	read := func() (*types.Header, error) { return r.GasReader.HeaderByNumber(ctx, height) }
	if r.scope == "" {
		value, err, _ := r.group.Do(key, func() (any, error) { return read() })
		return value.(*types.Header), err
	}
	h, err := exec.JoinRead(ctx, r.group, key, read)
	// A worker may have joined a request whose owner ran out of time.
	if ctx.Err() == nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return exec.JoinRead(ctx, r.group, key, read)
	}
	return h, err
}

// Reconcile polls concurrently in payer order. Supply a deadline. Only canonical receipts prove spends.
func (p *GasPool) Reconcile(ctx context.Context, chain GasReader, head uint64) []GasStatus {
	var wg sync.WaitGroup
	statuses := make([]GasStatus, len(p.accounts))
	var headers singleflight.Group
	for i := range p.accounts {
		wg.Go(func() { statuses[i] = p.reconcileAccount(ctx, chain, head, i, &headers) })
	}
	wg.Wait()
	return statuses
}

// ReconcileAccount commits one generation. A higher head blocks old leases even on failure. Retry busy or superseded reads.
func (p *GasPool) ReconcileAccount(ctx context.Context, chain GasReader, head uint64, i int) GasStatus {
	return p.reconcileAccount(ctx, chain, head, i, nil)
}

func (p *GasPool) reconcileAccount(ctx context.Context, chain GasReader, head uint64, i int, batch *singleflight.Group) GasStatus {
	height, preview := ctx.Value(exec.PreviewHeight{}).(uint64)
	revision, monitor := ctx.Value(exec.MonitorRevision{}).(uint64)
	p.mu.Lock()
	if height == 0 {
		p.head = max(p.head, head)
	}
	status := GasStatus{Address: p.accounts[i].payer.From, State: "busy"}
	// An unrelated release can wake every busy monitor. Skip the account
	// snapshot and RPC setup unless this poll must confirm a retreat.
	retreat := head < p.head && height == 0
	if !retreat && p.accounts[i].lease != nil {
		p.mu.Unlock()
		return status
	}
	a, highest := p.accounts[i], p.head
	p.mu.Unlock()
	reads := chain
	if batch != nil {
		reads = sharedHeaders{GasReader: chain, group: batch}
	} else if monitor && (head < highest || a.bound || len(a.history) > 0) {
		reads = sharedHeaders{chain, &p.previews, fmt.Sprintf("head/%d/%d", revision, head)}
	}
	// Only a matching latest header can lower the watermark. Keep nonce and receipt history.
	if retreat {
		tip, err := reads.HeaderByNumber(ctx, nil)
		if err != nil || tip == nil || tip.Number == nil || tip.Number.Uint64() != head {
			return status
		}
		p.mu.Lock()
		if p.head == highest {
			p.head = head
			for i := range p.accounts {
				p.accounts[i].generation++ // Invalidate old branch reads even when heights repeat.
				p.accounts[i].blocked = "refresh required"
			}
		}
		a = p.accounts[i]
		p.mu.Unlock()
		if a.lease != nil {
			return status
		}
	}
	a.short = a.short && head <= a.head
	a.displaced = slices.Clone(a.displaced)
	// Join only live reads for this generation. A preview never commits state.
	v, err := p.inspect(ctx, reads, &a, head, monitor || preview, height != 0)
	if height != 0 {
		return status
	}
	if err != nil || a.refresh(ctx, chain, head, p.minimum, &status, v) != nil {
		a.blocked = "rpc unavailable"
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if current := &p.accounts[i]; current.generation != a.generation || p.head != head {
		if current.lease == nil && (current.head != p.head || current.blocked == "refresh required") {
			p.notify()
		}
		return GasStatus{Address: status.Address, Balance: status.Balance, State: "superseded"}
	}
	a.generation, a.head = a.generation+1, head
	p.accounts[i] = a
	status.Nonce, status.State = a.nonce, a.blocked
	if status.State == "" {
		p.wakeWaiters()
		status.State = "ready"
		if a.bound {
			status.State = "in flight"
		}
	}
	return status
}

// Only confirmed nonce and canonical history gate publication. Balance and pending gate reuse.
type accountRead struct {
	confirmed, pending               uint64
	nonceErr, pendingErr, balanceErr error
	balance                          *big.Int
	canonical                        common.Hash      // Canonical block hash at the last receipt's height.
	prefetch                         *candidates      // Isolated until the confirmed nonce actually advances.
	resumed                          *types.Receipt   // Provisional spend carried over from an incomplete proof.
	incoming                         []*types.Receipt // Staged winners for all newly consumed nonces, in order.
	anchor                           *types.Header    // Exact tip shared by new receipts and corrections.
	proofErr                         error            // Relevant only when the confirmed nonce advanced.
}

func (p *GasPool) inspect(ctx context.Context, chain GasReader, a *account, head uint64, monitor, preview bool) (accountRead, error) {
	if !monitor {
		return a.read(ctx, chain, head)
	}
	key := fmt.Sprintf("%s/%d/%d", a.payer.From, head, a.generation)
	raw, err, shared := p.previews.Do(key, func() (any, error) { return a.read(ctx, chain, head) })
	v := raw.(accountRead)
	if shared && !preview && (err != nil || v.balanceErr != nil || v.pendingErr != nil || v.proofErr != nil) {
		return a.read(ctx, chain, head)
	}
	return v, err
}

// readNonces keeps pending failures independent of confirmed execution.
func (v *accountRead) readNonces(reads *sync.WaitGroup, ctx context.Context, chain GasReader, addr common.Address, block *big.Int) {
	reads.Go(func() { v.confirmed, v.nonceErr = chain.NonceAt(ctx, addr, block) })
	reads.Go(func() { v.pending, v.pendingErr = chain.PendingNonceAt(ctx, addr) })
}

// Prefetch short scans on fresh heads, publishing only when the nonce actually advances.
func (a *account) read(ctx context.Context, chain GasReader, head uint64) (accountRead, error) {
	var v accountRead
	var headerErr error
	addr := a.payer.From
	block := new(big.Int).SetUint64(head)
	var reads sync.WaitGroup
	v.readNonces(&reads, ctx, chain, addr, block)
	reads.Go(func() { v.balance, v.balanceErr = chain.BalanceAt(ctx, addr, block) })
	n := len(a.history)
	if n > 0 {
		reads.Go(func() { v.canonical, headerErr = a.checkLastInclusion(ctx, chain, head, a.history[n-1].receipt) })
	}
	if a.bound && head > a.head && !a.rollback && a.tentative == nil && len(a.displaced) == 0 && len(a.hashes) <= 4 {
		staged := a.candidates // Private until nonce confirmation.
		v.prefetch = &staged
		reads.Go(func() { _, v.anchor, v.proofErr = staged.stage(ctx, chain, head, true) })
	}
	reads.Wait()
	return v, errors.Join(v.nonceErr, headerErr)
}

// Restore at most one protected nonce per poll. A larger retreat stays blocked.
func (a *account) refresh(ctx context.Context, chain GasReader, head uint64, minBalance *big.Int, status *GasStatus, v accountRead) error {
	var err error
	n, confirmed := len(a.history), v.confirmed
	if !a.initialized {
		a.nonce, a.initialized = confirmed, true
	}
	drop := confirmed < a.nonce
	if confirmed <= a.nonce {
		a.discardIncoming()
	}
	if drop {
		a.rollback = n > 0
		a.blocked = "nonce rollback"
		if a.nonce-confirmed != 1 || n == 0 {
			return nil
		}
		last := &a.history[n-1]
		if last.hashes == nil || head < max(a.validThrough, last.validThrough) || v.canonical == last.receipt.BlockHash {
			return nil
		}
		if absent, err := receiptMissing(ctx, chain, last.receipt.TxHash); err != nil || !absent {
			return err
		}
		if v.pendingErr != nil || v.pending != confirmed {
			return v.pendingErr
		}
	}
	if confirmed > a.nonce {
		a.blocked = "unexplained nonce"
		v.incoming, err = a.nextReceipts(ctx, chain, head, &v)
		if err != nil || len(v.incoming) == 0 {
			return err
		}
	}
	a.rollback = n > 0 && (a.rollback || v.canonical != a.history[n-1].receipt.BlockHash)
	if a.rollback || len(v.incoming) > 0 {
		err = a.reconcileHistory(ctx, chain, head, v, status, drop)
		if err != nil || a.rollback || a.nonce != confirmed {
			return err
		}
	}
	return a.ready(head, v, minBalance, status)
}

// A lookup failure is not evidence that a previously mined payment vanished.
func receiptMissing(ctx context.Context, chain GasReader, hash common.Hash) (bool, error) {
	_, err := chain.TransactionReceipt(ctx, hash)
	if errors.Is(err, ethereum.NotFound) {
		return true, nil
	}
	return false, err
}

// Pending conflicts veto expiry. Balance failures cannot undo proven spends.
func (a *account) ready(head uint64, v accountRead, minBalance *big.Int, status *GasStatus) error {
	if v.pendingErr != nil || v.pending != v.confirmed {
		a.blocked = "pending nonce"
		return v.pendingErr
	}
	// Expiry removes slot ownership, but a retreat can make the old transaction
	// eligible again. Never resurrect a binding from a later lease's slot or window.
	if !a.bound && head < a.validThrough {
		a.blocked = "nonce protected"
		return nil
	}
	if a.bound && head >= a.validThrough {
		if len(a.hashes) > maxExpiredHashes { // Late reverts can still spend the nonce.
			a.hashes = slices.Clone(a.hashes[len(a.hashes)-maxExpiredHashes:])
		}
		a.scanned, a.bound, status.Outcome = 0, false, "expired"
	}
	if v.balanceErr != nil {
		return v.balanceErr
	}
	a.balance, status.Balance, a.blocked = new(big.Int).Set(v.balance), v.balance, ""
	if v.balance.Sign() == 0 || v.balance.Cmp(minBalance) < 0 || a.short {
		a.blocked = "insufficient gas"
	}
	return nil
}

// Resolve a rebound in nonce order. Displaced nonces are stored newest first.
func (a *account) nextReceipts(ctx context.Context, chain GasReader, head uint64, v *accountRead) ([]*types.Receipt, error) {
	count := v.confirmed - a.nonce
	if count > 1+uint64(len(a.displaced)) {
		return nil, nil
	}
	v.resumed = a.tentative
	receipts := make([]*types.Receipt, count)
	for i := range receipts {
		var err error
		switch {
		case i > 0:
			receipts[i], _, err = a.displaced[len(a.displaced)-i].stage(ctx, chain, head, false)
		case v.prefetch != nil:
			a.candidates = *v.prefetch
			receipts[i], err = a.tentative, v.proofErr
		default:
			receipts[i], v.anchor, err = a.stage(ctx, chain, head, len(a.displaced) == 0)
		}
		if err != nil || receipts[i] == nil {
			return nil, err
		}
	}
	return receipts, nil
}

// Commit one spend, then restore the next displaced nonce if present.
func (a *account) record(r *types.Receipt, status *GasStatus) {
	a.history = append(a.history, inclusion{candidates: candidates{hashes: a.hashes}, receipt: r, validThrough: a.validThrough})
	if len(a.history) > historyDepth {
		a.history = a.history[len(a.history)-historyDepth-1:]
		a.history[0].hashes = nil
	}
	result := execution(r)
	status.Consumed = append(status.Consumed, Consumption{a.nonce, result})
	status.Outcome = result.Outcome
	a.nonce++
	a.deadline, a.candidates = 0, candidates{}
	if n := len(a.displaced); n > 0 {
		// Displaced candidates share the longest retained protection boundary.
		a.candidates, a.displaced = a.displaced[n-1], a.displaced[:n-1]
	} else {
		a.validThrough = 0
	}
	a.bound = false
}

type receiptLookup struct {
	hash    common.Hash
	receipt *types.Receipt
	err     error
}

// Check the requested hash and height before proving ancestry.
func (l receiptLookup) canonical(ctx context.Context, chain GasReader, head uint64, latest *types.Header) (bool, error) {
	if errors.Is(l.err, ethereum.NotFound) {
		return false, nil
	}
	if l.err != nil {
		return false, l.err
	}
	r := l.receipt
	if r == nil || r.BlockNumber == nil || !r.BlockNumber.IsUint64() || r.TxHash != l.hash {
		return false, errors.New("invalid receipt for requested transaction")
	}
	if r.BlockNumber.Uint64() > head {
		return false, nil
	}
	if latest != nil && r.BlockNumber.Uint64() == head {
		return latest.Hash() == r.BlockHash, nil
	}
	h, err := exec.HeaderAt(ctx, chain, r.BlockNumber)
	return err == nil && h.Hash() == r.BlockHash, err
}

// Scan newest first, resuming interrupted batches. A provisional result still needs a branch proof.
func (c *candidates) stage(ctx context.Context, chain GasReader, head uint64, fetchHead bool) (*types.Receipt, *types.Header, error) {
	if c.tentative != nil {
		return c.tentative, nil, nil
	}
	const width = 4
	hashes, start := c.hashes, c.scanned
	var failure, headErr error
	var latest *types.Header
	for c.scanned < len(hashes) {
		var results [width]receiptLookup
		var wg sync.WaitGroup
		if fetchHead && c.scanned == start {
			wg.Go(func() { latest, headErr = exec.HeaderAt(ctx, chain, new(big.Int).SetUint64(head)) })
		}
		n := min(width, len(hashes)-c.scanned)
		for i := range n {
			l := &results[i]
			l.hash = hashes[len(hashes)-1-c.scanned-i]
			wg.Go(func() {
				lookup, stop := context.WithTimeout(ctx, 500*time.Millisecond)
				defer stop()
				l.receipt, l.err = chain.TransactionReceipt(lookup, l.hash)
			})
		}
		wg.Wait()
		if headErr != nil {
			return nil, nil, headErr
		}
		for _, l := range results[:n] {
			ok, err := l.canonical(ctx, chain, head, latest)
			if err != nil {
				failure = err
			}
			if ok {
				c.scanned = 0
				c.tentative = l.receipt
				return l.receipt, latest, nil
			}
		}
		if ctx.Err() != nil { // Resume at the next batch after a full-budget timeout.
			if c.scanned == start {
				c.scanned = (c.scanned + n) % len(hashes)
			}
			return nil, nil, ctx.Err()
		}
		c.scanned += n
	}
	c.scanned = 0
	return nil, nil, failure
}
