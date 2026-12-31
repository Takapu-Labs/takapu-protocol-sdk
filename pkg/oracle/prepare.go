package oracle

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"math/big"
	"sync"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/internal/execution"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/contract"
	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"golang.org/x/sync/errgroup"
)

// One slot and cutoff share Maker calldata and fee terms across payer attempts.
type priceAttempt struct {
	feeQuote
	job                quoteJob
	lease              *Lease
	update             *PreparedUpdate
	elapsed, leaseWait time.Duration
	reprobe            bool
}

func (d *Publisher) preparePrice(ctx context.Context, s *slotWorker, p *priceAttempt) error {
	j, started := p.job, time.Now()
	prep, poll := errgroup.WithContext(ctx)
	// Only the sampler waits for these two results. Fee lookup can overlap Maker signing.
	var leased, recovery sync.WaitGroup
	var word *big.Int
	prep.Go(func() (err error) {
		p.feeQuote, err = d.fees(poll, j)
		return err
	})
	leased.Add(1)
	prep.Go(func() (err error) {
		defer leased.Done()
		p.lease, err = d.lease(poll, s, j)
		p.leaseWait = time.Since(started)
		return err
	})
	if s.uncertain {
		recovery.Add(1)
		prep.Go(func() (err error) {
			defer recovery.Done()
			word, err = d.client.PriceSlot(poll, s.id)
			return err
		})
	}
	latest := func() (*big.Int, error) {
		p.elapsed = time.Since(started)
		recovery.Wait() // Authorization must precede recovery.
		if word != nil {
			d.printf("recovery slot=%d block=%d", s.id, uint32(word.Uint64()>>32))
			if err := s.checkRecovery(j.head, word); err != nil {
				return nil, err
			}
		}
		leased.Wait()
		if p.lease == nil {
			return nil, poll.Err()
		}
		p.reprobe = p.lease.Recovering || p.lease.RepeatedTimeout(d.cfg.Schedule)
		if d.waitForSample(poll, s, p) {
			p.job = s.sample(j)
		}
		return p.job.word, poll.Err()
	}
	prep.Go(func() (err error) {
		p.update, err = contract.PrepareAtHead(poll, d.client, d.hash, j.head, latest)
		return err
	})
	err := prep.Wait()
	if d.cfg.Trace {
		d.printf("[oracle_prepare] slot=%d revision=%d head=%d started_us=%d lease_us=%d bindings_us=%d header_us=%d tip_us=%d total_us=%d ok=%t fee_head=%d monitor_head=%d changed=%t", s.id, p.job.revision, j.head, started.UnixMicro(), p.leaseWait.Microseconds(), p.elapsed.Microseconds(), p.headerTime.Microseconds(), p.tipTime.Microseconds(), time.Since(started).Microseconds(), err == nil && p.lease != nil, p.height, d.head.Load(), err == errNewHead)
	}
	if err != nil || p.lease == nil {
		return err
	}
	p.elapsed = max(p.elapsed, p.headerTime) // A joined preview hides part of the RPC round.
	if d.head.Load() >= j.window.Deadline || s.invalid(p.job) {
		return errNewHead
	}
	if s.replacementTooLate(p.job, time.Until(signingDeadline(ctx, j.window.CutoffMS)), p.elapsed) {
		p.update = nil
	}
	return nil
}

// Verify ancestry after signing. At H+1 the tip already proves the parent at H.
func (d *Publisher) verify(ctx context.Context, p *priceAttempt, a *payerResult) error {
	start := time.Now()
	defer func() { a.headTime += time.Since(start) }()
	j := p.job
	left := time.Until(signingDeadline(ctx, j.window.CutoffMS))
	budget := min(left, max(left*3/4, p.elapsed+schedulingSlack))
	poll, stop := context.WithTimeout(ctx, budget)
	version := d.revision.Load()
	tip, err := d.chain.HeaderByNumber(poll, nil)
	stop()
	if err != nil && ctx.Err() == nil {
		// Fetch the header at the reported tip, never an unrelated copy of H.
		var h uint64
		h, err = d.chain.BlockNumber(ctx)
		if err == nil {
			tip, err = execution.HeaderAt(ctx, d.chain, new(big.Int).SetUint64(h))
		}
	}
	if err = cmp.Or(err, ctx.Err()); err != nil {
		return err
	}
	head := tip.Number.Uint64()
	if head > math.MaxUint32 {
		return errNewHead
	}
	var ok bool
	hash := tip.Hash()
	a.revision, ok = d.recordHead(version, j.head, head, hash)
	if !ok || head < j.head || head >= j.window.Deadline {
		return errNewHead
	}
	switch {
	case head == j.head && hash != p.anchor:
		return errNewHead
	case head == j.head+1 && tip.ParentHash != p.anchor:
		return errNewHead
	case head > j.head+1:
		// Link reuses the observed tip and reads only the missing headers.
		_, err = execution.Link(ctx, d.chain, tip, j.head, p.anchor, head-j.head)
		if errors.Is(err, execution.ErrBranch) {
			return errNewHead
		}
		if err != nil {
			return err
		}
	}
	if head > j.head {
		nonce, err := d.chain.NonceAt(ctx, a.lease.Payer.From, new(big.Int).SetUint64(head)) // An earlier replacement may have landed.
		if err != nil || nonce != a.lease.Payer.Nonce.Uint64() {
			return cmp.Or(err, errNewHead)
		}
	}
	if d.revision.Load() != a.revision {
		return errNewHead
	}
	a.verifiedHead = head
	return ctx.Err()
}

const monitorTimeout = 2 * time.Second

// Install bounded worker mailboxes before any price can advance the head.
func (d *Publisher) startMonitor(ctx context.Context) <-chan struct{} {
	for i := range d.wakes {
		d.wakes[i] = make(chan struct{}, 1)
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() { d.pollHeads(ctx) })
	for i, wake := range d.wakes {
		wg.Go(func() {
			var retry <-chan struct{}
			for waitFor(ctx, wake, retry) {
				retry = d.pool.Availability() // Subscribe first to catch concurrent releases.
				poll, cancel := context.WithTimeout(ctx, monitorTimeout)
				revision, head := d.revision.Load(), d.head.Load()
				status := d.pool.ReconcileAccount(context.WithValue(poll, execution.MonitorRevision{}, revision), d.chain, head, i)
				cancel()
				if status.State == "busy" || status.State == "superseded" {
					continue
				}
				retry = nil
				if d.cfg.OnGas != nil {
					d.cfg.OnGas(i, head, status)
				}
			}
		})
	}
	go func() { wg.Wait(); close(done) }()
	return done
}

// Use the same tip observation at startup and during polling. A forwarded
// write can wait for the socket through a fork at the same height.
func (d *Publisher) monitorHead(ctx context.Context) (uint64, common.Hash, error) {
	tip, err := d.chain.HeaderByNumber(ctx, nil)
	if err == nil {
		return tip.Number.Uint64(), tip.Hash(), nil
	}
	if ctx.Err() != nil {
		return 0, common.Hash{}, err
	}
	head, err := d.chain.BlockNumber(ctx)
	return head, common.Hash{}, err
}

// Refresh even on a stalled chain to clear transient RPC and pending conflicts.
func (d *Publisher) pollHeads(ctx context.Context) {
	timer := time.NewTicker(50 * time.Millisecond)
	defer timer.Stop()
	refreshed := d.initialRefresh
	for waitFor(ctx, timer.C, nil) {
		version, before := d.revision.Load(), d.head.Load()
		poll, cancel := context.WithTimeout(ctx, monitorTimeout)
		head, hash, err := d.monitorHead(poll)
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				d.printf("gas head unavailable: %s", d.cfg.redact(err))
			}
			continue
		}
		rev, ok := d.recordHead(version, before, head, hash)
		// recordHead wakes workers on changes. Refresh an idle tip every three seconds.
		if !ok || rev == version && time.Since(refreshed) < 3*time.Second {
			continue
		}
		if rev == version {
			d.wakeAccounts()
		}
		refreshed = time.Now()
	}
}

// wakeAccounts coalesces notifications. Each consumer reads the latest head independently.
func (d *Publisher) wakeAccounts() {
	for _, wake := range d.wakes {
		signal(wake)
	}
	for _, s := range d.slots {
		signal(s.wake)
	}
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// The session owns shared RPCs. Shutdown joins them before closing the client.
func sessionRead[T any](d *Publisher, read func(context.Context) (T, error)) func() (T, error) {
	return func() (zero T, err error) {
		d.reads.RLock()
		defer d.reads.RUnlock()
		scope := cmp.Or(d.session, context.Background())
		if err := scope.Err(); err != nil {
			return zero, err
		}
		return read(scope)
	}
}

type feeQuote struct {
	anchor              common.Hash
	height              uint64
	tipErr              error
	tip, twiceBase      *big.Int
	headerTime, tipTime time.Duration
}

// Share in-flight fee calls at the same head and cutoff. A cancelled waiter cannot cancel its peers.
func (d *Publisher) fees(ctx context.Context, j quoteJob) (feeQuote, error) {
	key := fmt.Sprintf("fees/%d/%d", j.head, j.window.CutoffMS)
	return execution.JoinRead(ctx, &d.transition, key, sessionRead(d, func(scope context.Context) (feeQuote, error) {
		until := minTime(time.UnixMilli(int64(j.window.CutoffMS)), time.Now().Add(maxPriceAge-schedulingSlack))
		poll, cancel := context.WithDeadline(scope, until)
		defer cancel()
		q, err := d.readFees(poll, j.head)
		// A live tip failure must not cancel an outstanding recovery check.
		if h, _ := ctx.Value(execution.PreviewHeight{}).(uint64); h > 0 {
			err = cmp.Or(err, q.tipErr)
		}
		return q, err
	}))
}

// readFees pins the signing anchor. Keep twice the base fee separate so each
// payer can supply its own tip. Legacy chains defer pricing to the signer.
func (d *Publisher) readFees(ctx context.Context, head uint64) (feeQuote, error) {
	started := time.Now()
	var q feeQuote
	poll, cancel := context.WithCancel(ctx)
	defer cancel()
	var tip sync.WaitGroup
	if !d.fixedTips {
		tip.Go(func() { q.tip, q.tipErr = d.chain.SuggestGasTipCap(poll); q.tipTime = time.Since(started) })
	}
	number := new(big.Int).SetUint64(head)
	header, err := d.chain.HeaderByNumber(ctx, number)
	if errors.Is(err, ethereum.NotFound) && ctx.Err() == nil {
		header, err = d.chain.HeaderByNumber(ctx, number) // RPC indexing may trail head notification.
	}
	q.headerTime = time.Since(started)
	if err == nil && header.Number.Uint64() != head {
		err = errNewHead
	} else if err == nil {
		q.anchor, q.height = header.Hash(), head
	}
	if err != nil || header.BaseFee == nil {
		cancel()
		tip.Wait()
		q.tip, q.tipErr = nil, nil
		return q, err
	}
	tip.Wait()
	q.twiceBase = new(big.Int).Lsh(header.BaseFee, 1)
	return q, nil
}

// Overlap pinned reads with late mining. Never sign, lease or advance the head.
func (d *Publisher) preview(j quoteJob, interval time.Duration) {
	d.transition.DoChan(fmt.Sprint("next/", j.window.CutoffMS), sessionRead(d, func(scope context.Context) (any, error) {
		end := time.UnixMilli(int64(j.window.CutoffMS))
		if !waitFor(scope, time.After(time.Until(end)-interval/3+schedulingSlack), nil) || d.head.Load() != j.head {
			return nil, nil
		}
		j.head++
		ctx, stop := context.WithDeadline(scope, end)
		defer stop()
		pre := context.WithValue(ctx, execution.PreviewHeight{}, j.head)
		var reads sync.WaitGroup
		reads.Go(func() { _, _ = d.fees(pre, j) })
		reads.Go(func() {
			_, _ = contract.PrepareAtHead(pre, d.client, d.hash, j.head, func() (*big.Int, error) { return nil, nil })
		})
		d.pool.Reconcile(pre, d.chain, j.head)
		reads.Wait()
		return nil, nil
	}))
}
