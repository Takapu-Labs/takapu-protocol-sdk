package oracle

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/internal/execution"
	"github.com/ethereum/go-ethereum/common"
	"golang.org/x/sync/errgroup"
)

var errNewHead = errors.New("head changed before submission")

// Only the latest complete, unsent pure price can cross a cutoff.
func (s *slotWorker) canCarry(j quoteJob) bool {
	s.validation.Lock()
	defer s.validation.Unlock()
	return !s.halted && !s.sessionChanged(j) && s.latestInput.word != nil && j.revision == s.latestInput.revision &&
		j.revision > max(s.invalidThrough, s.submitted.revision) && time.Since(j.received) < maxPriceAge
}

// waitFor distinguishes cancellation from timer and mailbox wakes.
func waitFor[T any](ctx context.Context, timer <-chan T, wake <-chan struct{}) bool {
	select {
	case <-ctx.Done():
	case <-timer:
	case <-wake:
	}
	return ctx.Err() == nil
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// Never extend the original input lifetime or allow a third window.
func (d *Publisher) priceExpiry(j quoteJob) time.Time {
	first := d.cfg.Schedule.Next(j.received, j.head)
	end := time.UnixMilli(int64(first.CutoffMS) + d.cfg.Schedule.IntervalMS)
	return minTime(end, j.received.Add(maxPriceAge))
}

// Invalidate the private word until the latest input is rebuilt against a fresh height.
func (d *Publisher) carry(ctx context.Context, s *slotWorker, j *quoteJob) error {
	j.word = nil
	end := d.priceExpiry(*j)
	poll, stop := context.WithDeadline(ctx, end)
	defer stop()
	for s.canCarry(*j) && poll.Err() == nil { // A prior write may still be mining.
		h, err := d.chain.BlockNumber(poll)
		if err != nil || !time.Now().Before(end) {
			return err
		}
		if h > s.submitted.head || s.submitted.cutoff != j.window.CutoffMS {
			_, err = d.repack(s, j, h, time.Now())
			return err
		}
		if !waitFor(poll, time.After(20*time.Millisecond), nil) {
			return poll.Err()
		}
	}
	return nil
}

// Commit height, word and deadline together after checking for supersession.
func (d *Publisher) repack(s *slotWorker, j *quoteJob, h uint64, windowTime time.Time) (bool, error) {
	next := *j
	if err := d.pack(s, &next, h, windowTime); err != nil {
		return false, err
	}
	s.validation.Lock()
	defer s.validation.Unlock()
	if s.latestInput.revision != j.revision || j.revision <= s.invalidThrough || h < s.validHead || h < d.head.Load() || s.sessionChanged(*j) {
		return false, nil
	}
	s.validHead = h
	d.observePriceHead(j.head, h)
	next.carried = j.carried || next.window.CutoffMS != j.window.CutoffMS
	*j = next
	return true, nil
}

// Separate ordinary reads from transition probes. Share overlapping reads by head and cutoff, without coupling slot cancellation.
func (d *Publisher) priceHead(ctx context.Context, s *slotWorker, j quoteJob) (uint64, error) {
	interval := time.Duration(d.cfg.Schedule.IntervalMS) * time.Millisecond
	// Intake may cross a window; writers already have their own cutoff.
	budget := min(maxPriceAge, interval/3)
	if j.requiresFrameOrder() {
		poll, cancel := context.WithTimeout(ctx, budget)
		defer cancel()
		return d.chain.BlockNumber(poll)
	}
	s.validation.Lock()
	prev := s.submitted
	s.validation.Unlock()
	left := time.Until(time.UnixMilli(int64(j.window.CutoffMS)))
	transition := prev.head == j.head && prev.head != 0 && prev.cutoff < j.window.CutoffMS && left >= interval/5
	if current := d.head.Load(); transition && current > j.head {
		return current, ctx.Err()
	}
	if transition && d.session != nil && left <= min(interval/2, maxPriceAge/2) && left > interval/4 {
		d.preview(j, interval)
	}
	key := fmt.Sprintf("head/%d/%d/%t", j.head, j.window.CutoffMS, transition)
	h, err := execution.JoinRead(ctx, &d.transition, key, sessionRead(d, func(scope context.Context) (uint64, error) {
		poll, cancel := context.WithTimeout(scope, budget)
		defer cancel()
		if !transition {
			return d.chain.BlockNumber(poll)
		}
		spacing, limit := 50*time.Millisecond, 2
		switch {
		case left <= min(interval/2, 200*time.Millisecond):
			// Spread seven observations across 84 ms. All slots share the same cutoff.
			spacing, limit = 14*time.Millisecond, 7
		case left <= interval/2:
			spacing = 15 * time.Millisecond
		}
		return d.probeHead(poll, spacing, limit, j.head)
	}))
	if current := d.head.Load(); transition && ctx.Err() == nil && current > j.head && (err != nil || current > h) {
		return current, nil
	}
	if err == nil {
		d.observePriceHead(j.head, h)
	}
	return h, err
}

// A delayed observation cannot overwrite a more recent monitor decision.
func (d *Publisher) observePriceHead(previous, current uint64) {
	if current > previous && current <= math.MaxUint32 {
		d.recordHead(d.revision.Load(), previous, current, common.Hash{})
	}
}

// Record one observation. A delayed response can agree with a newer result,
// but cannot roll it back. Advance the revision before exposing a changed tip
// so queued socket claims also reject a return to a previously seen height.
func (d *Publisher) recordHead(version, previous, current uint64, hash common.Hash) (uint64, bool) {
	d.headMu.Lock()
	defer d.headMu.Unlock()
	rev, old := d.revision.Load(), d.head.Load()
	if version != rev || old != previous && old != current {
		return rev, old == current && hash == d.headHash
	}
	changed := old != current || hash != (common.Hash{}) && d.headHash != (common.Hash{}) && d.headHash != hash
	if changed {
		rev = d.revision.Add(1)
		d.head.Store(current)
		d.headHash = hash
		d.wakeAccounts()
	} else if hash != (common.Hash{}) {
		d.headHash = hash
	}
	return rev, true
}

// One flight owns and joins all probes. Keep the follow-up when the first slow read still saw the old block.
func (d *Publisher) probeHead(ctx context.Context, spacing time.Duration, limit int, previous uint64) (uint64, error) {
	poll, stop := context.WithCancel(ctx)
	defer stop()
	var reads errgroup.Group
	var height atomic.Uint64
	start := time.Now()
	for i := range limit {
		reads.Go(func() error {
			if i > 0 && !waitFor(poll, time.After(time.Duration(i)*spacing), nil) {
				return poll.Err()
			}
			h, err := d.chain.BlockNumber(poll)
			if err != nil || h < previous { // Keep probing on stale replicas.
				return cmp.Or(err, errNewHead)
			}
			if h > previous || time.Since(start) < spacing {
				stop()
			}
			height.CompareAndSwap(0, h)
			height.CompareAndSwap(previous, h)
			return nil
		})
	}
	if err := reads.Wait(); height.Load() == 0 {
		return 0, err
	}
	return height.Load(), nil
}

const schedulingSlack = 10 * time.Millisecond

func (s *slotWorker) replacementTooLate(j quoteJob, remaining, rpc time.Duration) bool {
	reserve := max(s.submissionTime, rpc+min(rpc, s.submissionTime)) // Only replacements may discount one slow read.
	return !s.uncertain && s.submitted.head == j.head && s.submitted.cutoff == j.window.CutoffMS && remaining <= reserve+schedulingSlack
}

// Sample only if a second attempt cannot fit. A rotation has no fallback.
func (p *priceAttempt) sampleDelay(remaining, previous, interval time.Duration, rotating bool) time.Duration {
	span, limit := max(previous, 2*p.elapsed), interval*2/5
	if p.reprobe || remaining >= 2*(span+schedulingSlack)+p.leaseWait || span+p.leaseWait >= limit ||
		rotating && remaining <= limit+previous+schedulingSlack {
		return 0
	}
	return max(0, remaining-min(span+3*p.leaseWait, limit))
}

// Re-evaluate queued work at dispatch, before leasing or allocating a sequence.
func (d *Publisher) assignWindow(ctx context.Context, s *slotWorker, j *quoteJob) (bool, error) {
	now := time.Now()
	if j.window.Closed(now) {
		if !j.requiresFrameOrder() {
			err := d.carry(ctx, s, j)
			return j.word != nil, err
		}
		if !now.Before(d.priceExpiry(*j)) {
			return false, nil
		}
		h, err := d.chain.BlockNumber(ctx)
		if err != nil || h != j.head {
			return false, cmp.Or(err, errNewHead)
		}
		j.window, j.carried = d.cfg.Schedule.Next(now, h), true
	}
	window := j.window
	if s.submitted.head != j.head || s.submitted.cutoff >= window.CutoffMS {
		return !s.replacementTooLate(*j, time.Until(signingDeadline(ctx, window.CutoffMS)), 0), nil
	}
	return d.waitNextHead(ctx, s, j)
}

// Wait for a previous snapshot while reserving half the usable interval for rotation.
func (d *Publisher) waitNextHead(ctx context.Context, s *slotWorker, j *quoteJob) (bool, error) {
	deadline := signingDeadline(ctx, j.window.CutoffMS)
	interval := min(maxPriceAge, time.Duration(d.cfg.Schedule.IntervalMS)*time.Millisecond)
	until := deadline.Add(-interval / 2)
	late := deadline.Add(-interval / 5) // Allow a coalesced successor.
	if quiet := j.received.Add(schedulingSlack); quiet.After(until) && quiet.Before(late) {
		until = quiet
	}
	timer := time.After(time.Until(until))
	for d.head.Load() <= j.head && time.Now().Before(until) && s.readyRevision.Load() == j.revision {
		if !waitFor(ctx, timer, s.wake) {
			return false, ctx.Err()
		}
	}
	probe := time.Now().Before(late)
	if s.readyRevision.Load() != j.revision || s.invalid(*j) || (probe && s.sample(*j).revision > j.revision) {
		return false, nil
	}
	if j.carried || j.requiresFrameOrder() || !probe {
		return true, nil
	}
	poll, stop := context.WithDeadline(ctx, deadline)
	defer stop()
	fresh, err := d.priceHead(poll, s, *j)
	if err != nil || fresh == j.head {
		return err == nil, err
	}
	return d.repack(s, j, fresh, j.received)
}

// Only the latest unsent price may defer once.
func (s *slotWorker) deferUnsent(j quoteJob, err error) bool {
	missed := j.window.Closed(time.Now()) || (err == nil && s.submitted.cutoff == j.window.CutoffMS)
	return !j.carried && missed && s.canCarry(j)
}

// Sample late only for a compatible replacement or rotation.
func (d *Publisher) waitForSample(ctx context.Context, s *slotWorker, p *priceAttempt) bool {
	j := p.job
	cutoff, interval := j.window.CutoffMS, d.cfg.Schedule.IntervalMS
	replacing := s.submitted.cutoff == cutoff && s.submitted.head == j.head
	rotating := s.submitted.cutoff+uint64(interval) == cutoff && s.submitted.head < j.head
	if (!replacing && !rotating) || s.sample(j).revision <= j.revision {
		return true
	}
	remaining := time.Until(signingDeadline(ctx, cutoff))
	wait := p.sampleDelay(remaining, s.submissionTime, time.Duration(interval)*time.Millisecond, rotating)
	return wait <= 0 || s.replacementTooLate(j, remaining-wait, p.elapsed) || waitFor(ctx, time.After(wait), nil)
}

// signingDeadline bounds work without changing the window ID used for leases.
func signingDeadline(ctx context.Context, cutoff uint64) time.Time {
	end := time.UnixMilli(int64(cutoff))
	deadline, _ := ctx.Deadline()
	return minTime(end, cmp.Or(deadline, end))
}
