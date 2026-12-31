package oracle

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/internal/execution"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/gas"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// Reserve a sequential fallback without starving the primary on a long window.
func probeBudget(left, rpc, previous time.Duration, recovering bool) time.Duration {
	if recovering {
		return min(maxPriceAge, left*2/5, 2*rpc)
	}
	limit := left * 2 / 3
	if limit < rpc {
		return 0
	}
	reserve := min(2*rpc, max(rpc, cmp.Or(previous, 2*rpc)))
	limit = min(limit, max(left/2, 3*rpc+reserve))
	return min(maxPriceAge, limit, max(2*rpc+schedulingSlack, left-reserve-schedulingSlack))
}

// probeTimeout escalates only repeated payer faults with overlapping healthy peers.
func probeTimeout(l *Lease, schedule Schedule, cutoff uint64, payerFailure, peer bool) (uint64, bool) {
	if payerFailure && peer && (l.Recovering || l.RepeatedTimeout(schedule)) {
		return l.IsolateSlow(schedule), true
	}
	if payerFailure || l.Recovering {
		return l.IsolateUnconfirmed(), true
	}
	// A shared timeout is not evidence against a healthy payer.
	return cutoff, false
}

type signProbe struct {
	cutoff      uint64
	start, end  time.Time
	replacement time.Time
}

// Capacity checks count recent successes. Attribution additionally needs
// overlapping intervals, and one stalled peer vetoes a payer-specific penalty.
func (d *Publisher) healthyPeers(slot *slotWorker, cutoff uint64, started, end time.Time, rpcTime time.Duration) int {
	n := 0
	for _, peer := range d.slots {
		p := peer.probe.Load()
		if peer == slot || p == nil || p.cutoff != cutoff {
			continue
		}
		if !end.IsZero() && p.start.Before(end) && !p.replacement.IsZero() && end.Sub(p.replacement) > 2*rpcTime {
			return 0
		}
		if !end.IsZero() && (!p.start.Before(end) || !p.end.IsZero() && p.end.Before(started)) {
			continue
		}
		if !p.end.IsZero() && p.end.Sub(p.start) <= 2*rpcTime {
			n++
		} else if !end.IsZero() {
			return 0
		}
	}
	return n
}

// Wait once for peer evidence while reserving two RPC rounds.
func (d *Publisher) healthyPeer(ctx context.Context, slot *slotWorker, cutoff uint64, started, end time.Time, rpcTime time.Duration) bool {
	fast := func() bool { return d.healthyPeers(slot, cutoff, started, end, rpcTime) > 0 }
	wait := min(time.Until(signingDeadline(ctx, cutoff))-2*rpcTime-schedulingSlack, time.Until(started.Add(3*rpcTime)))
	return len(d.slots) >= 2 && (fast() || wait > 0 && waitFor(ctx, time.After(wait), nil) && fast())
}

type payerResult struct {
	verifiedHead, revision uint64
	lease                  *Lease
	tx                     *types.Transaction
	err                    error
	started, finished      time.Time
	timing                 SignTiming
	headTime               time.Duration
	checked, covered       bool
}

// sign shares calldata and base fee across attempts. Apply the selected payer's
// overrides before computing cost. A spare may use different fee settings.
func (p *priceAttempt) sign(ctx context.Context, l *Lease, timeout time.Duration) payerResult {
	opts := l.Payer
	a := payerResult{lease: l, started: time.Now()}
	if opts.GasPrice == nil && p.twiceBase != nil {
		if opts.GasTipCap == nil && p.tipErr != nil {
			a.err, a.finished = p.tipErr, time.Now()
			return a
		}
		opts.GasTipCap = cmp.Or(opts.GasTipCap, p.tip)
		if opts.GasFeeCap == nil {
			opts.GasFeeCap = new(big.Int).Add(p.twiceBase, opts.GasTipCap)
		}
	}
	a.tx, a.timing, a.err = p.update.SignWithTiming(ctx, &opts, timeout)
	a.finished = time.Now()
	return a
}

// signPrimary can start one delayed spare if two other slots signed promptly.
func (d *Publisher) signPrimary(ctx context.Context, s *slotWorker, p *priceAttempt, timeout time.Duration) (payerResult, <-chan payerResult) {
	primary, cutoff := p.lease, p.job.window.CutoffMS
	left := time.Until(signingDeadline(ctx, cutoff))
	budget := cmp.Or(timeout, left)
	// Leave three fifths of the window for the spare, verification and admission.
	delay := max(25*time.Millisecond, left*2/5)
	if gas.IsReplacement(primary) || len(d.slots) < 3 || budget <= delay || left >= 2*budget+3*p.elapsed {
		return p.sign(ctx, primary, timeout), nil
	}
	signing, interrupt := context.WithCancel(ctx)
	defer interrupt()
	// The timer publishes ownership before signing. Stop or join that handoff
	// before returning so the caller can always drain an unused spare.
	launched := make(chan struct{})
	var out chan payerResult
	timer := time.AfterFunc(delay, func() {
		var spare *Lease
		if ctx.Err() == nil && d.healthyPeers(s, cutoff, time.Time{}, time.Time{}, p.elapsed) >= 2 {
			spare, _ = primary.TrySpare()
		}
		if spare == nil {
			close(launched)
			return
		}
		out = make(chan payerResult, 1)
		close(launched)
		a := p.sign(ctx, spare, 0)
		if timeout == 0 && a.funded() {
			interrupt()
		}
		out <- a
	})
	a := p.sign(signing, primary, timeout)
	if timer.Stop() {
		return a, nil
	}
	<-launched
	if out != nil && ctx.Err() == nil && errors.Is(a.err, context.Canceled) && signing.Err() != nil {
		return <-out, nil
	}
	return a, out
}

// CoversCost can block a payer. Check once and only when this result could win.
func (a *payerResult) funded() bool {
	if !a.checked && a.err == nil {
		a.covered = a.lease.CoversCost(a.tx.Cost())
		a.checked = true
	}
	return a.covered
}

// A timed probe may retry its payer or reserve another behind queued writers.
// Existing speculative work takes precedence over a new reservation.
func (d *Publisher) retryTimeout(ctx context.Context, s *slotWorker, p *priceAttempt, a payerResult, hasSpare bool) (next *Lease, retry bool) {
	l, cutoff := a.lease, p.job.window.CutoffMS
	local := errors.Is(a.err, ErrPayerRPC)
	peer := local && d.healthyPeer(ctx, s, cutoff, a.started, a.finished, p.elapsed)
	if ctx.Err() != nil {
		return nil, false
	}
	if local && !l.Recovering && !hasSpare {
		next, _ = l.TrySpare()
		if next == nil {
			return l, true
		}
	}
	until, retry := probeTimeout(l, d.cfg.Schedule, cutoff, local, peer)
	if retry && d.cfg.Trace {
		step := uint64(d.cfg.Schedule.IntervalMS)
		d.printf("probe payer=%s slot=%d window=%d started_ms=%d elapsed=%s peer=%t recovering=%t skip=%d next_eligible=%d", l.Payer.From, s.id, cutoff, a.started.UnixMilli(), a.finished.Sub(a.started), peer, l.Recovering, (until-cutoff)/step, until+step)
	}
	if until != cutoff {
		d.printf("Oracle slot=%d payer=%s isolated until cutoff=%d: %s", s.id, l.Payer.From, until, d.cfg.redact(a.err))
	}
	return next, retry
}

// Release unused attempts without disturbing earlier candidates.
func (p *priceAttempt) replaceLease(next *Lease) {
	if p.lease != nil && p.lease != next {
		p.lease.Finish(common.Hash{}, 0)
	}
	p.lease = next
}

// preferReadyPayer spends at most one short recovery probe waiting for a healthy spare.
func (d *Publisher) preferReadyPayer(ctx context.Context, p *priceAttempt, previous time.Duration) time.Duration {
	cutoff := signingDeadline(ctx, p.job.window.CutoffMS)
	remaining := time.Until(cutoff)
	probe := probeBudget(remaining, p.elapsed, previous, p.reprobe)
	room := remaining > probe+max(3*p.elapsed, previous)+schedulingSlack
	if room && p.reprobe && !p.lease.Recovering {
		return min(maxPriceAge, remaining-3*p.elapsed)
	}
	if room || !p.reprobe {
		return probe
	}
	wait := schedulingSlack
	if previous > 0 {
		// One slow admission must not eliminate the wait for a ready payer.
		wait = min(probe, max(0, remaining-min(previous, 2*p.elapsed)-schedulingSlack))
	}
	deadline := time.Now().Add(wait)
	for {
		ready := d.pool.Availability()
		if spare, err := p.lease.TrySpare(); err == nil {
			if !spare.Recovering && !spare.RepeatedTimeout(d.cfg.Schedule) {
				p.replaceLease(spare)
				return 0
			}
			spare.Finish(common.Hash{}, 0)
			break
		}
		if left := time.Until(deadline); left <= 0 || !waitFor(ctx, time.After(left), ready) {
			break
		}
	}
	return probeBudget(time.Until(cutoff), p.elapsed, previous, true)
}

// Start the final header read after both live checks. Response order cannot prove sampling order.
func (d *Publisher) signPayer(ctx context.Context, s *slotWorker, p *priceAttempt) (payerResult, error) {
	a := d.selectPayer(ctx, s, p)
	if a.err != nil || a.tx == nil {
		if d.cfg.Trace {
			d.printf("[oracle_payer_failed] slot=%d revision=%d nonce_us=%d estimate_us=%d timeout=%t", s.id, p.job.revision, a.timing.Nonce.Microseconds(), a.timing.Estimate.Microseconds(), errors.Is(a.err, context.DeadlineExceeded))
		}
		return a, a.err
	}
	err := d.verify(ctx, p, &a)
	if d.cfg.Trace {
		d.printf("[oracle_sign] slot=%d revision=%d started_us=%d nonce_us=%d estimate_us=%d outer_sign_us=%d final_head_us=%d head=%d expected=%d deadline=%d ok=%t cutoffMs=%d payer=%s nonce=%d", s.id, p.job.revision, a.started.UnixMicro(), a.timing.Nonce.Microseconds(), a.timing.Estimate.Microseconds(), a.timing.Sign.Microseconds(), a.headTime.Microseconds(), a.verifiedHead, p.job.head, p.job.window.Deadline, err == nil, p.job.window.CutoffMS, a.lease.Payer.From, a.tx.Nonce())
	}
	if err != nil {
		return payerResult{}, err
	}

	return a, nil
}

// selectPayer transfers only the chosen lease to submitPrice and drains any spare.
func (d *Publisher) selectPayer(ctx context.Context, s *slotWorker, p *priceAttempt) payerResult {
	j := p.job
	var timeout time.Duration
	probe := signProbe{cutoff: j.window.CutoffMS, start: time.Now()}
	if !gas.IsReplacement(p.lease) {
		timeout = d.preferReadyPayer(ctx, p, s.submissionTime)
	} else if last := s.probe.Load(); last != nil && last.cutoff == probe.cutoff {
		probe.replacement = probe.start // Preserve evidence until a shared slowdown.
		probe.start, probe.end = last.start, last.end
	}
	s.probe.Store(&probe)
	defer s.probe.CompareAndSwap(&probe, nil) // Clear only unfinished probes.
	ctx, stop := context.WithCancel(ctx)
	a, spare := d.signPrimary(ctx, s, p, timeout)
	// Transfer the spare exactly once, including a failed signature. Only
	// the selected lease survives through verification and dispatch.
	takeSpare := func() payerResult {
		b := <-spare
		spare, timeout = nil, 0
		p.replaceLease(b.lease)
		return b
	}
	defer func() {
		stop()
		if spare != nil {
			(<-spare).lease.Finish(common.Hash{}, 0)
		}
	}()
	p.replaceLease(a.lease) // The spare may have interrupted the primary.
	for first := true; ; first = false {
		if d.head.Load() >= j.window.Deadline {
			return payerResult{err: errNewHead}
		}
		var next *Lease
		retry := true
		switch {
		case a.err == nil:
			s.probe.Store(&signProbe{cutoff: probe.cutoff, start: a.started, end: a.finished})
			if a.funded() {
				return a
			}
		case ctx.Err() != nil:
			return a
		case errors.Is(a.err, context.DeadlineExceeded):
			retry = false
			if timeout != 0 {
				timeout = 0
				next, retry = d.retryTimeout(ctx, s, p, a, spare != nil)
			}
			// A shared timeout permits only an already completed, funded spare.
			if !retry && len(spare) > 0 && ctx.Err() == nil {
				if b := takeSpare(); b.funded() {
					return b
				}
			}
		case !errors.Is(a.err, ErrPayerRPC):
			return a
		case errors.Is(a.err, execution.ErrNonceChanged):
			a.lease.Isolate()
			d.printf("Oracle slot=%d payer=%s isolated until cutoff=%d: %s", s.id, a.lease.Payer.From, j.window.CutoffMS, d.cfg.redact(a.err))
		default:
			timeout = 0
			retry = first
			if first && spare == nil {
				next, _ = a.lease.TrySpare()
				retry = next != nil
			}
		}
		if !retry {
			return a
		}
		if s.invalid(j) || j.window.Closed(time.Now()) {
			p.replaceLease(next)
			return payerResult{err: a.err}
		}
		if spare != nil {
			a = takeSpare()
			continue
		}
		p.replaceLease(next)
		if next == nil {
			var err error
			p.lease, err = d.pool.Acquire(s.id, j.head, j.window.CutoffMS)
			if err != nil {
				return payerResult{err: err}
			}
		}
		a = p.sign(ctx, p.lease, timeout)
	}
}

// lease waits for capacity while a compatible sample remains eligible.
func (d *Publisher) lease(ctx context.Context, s *slotWorker, j quoteJob) (*Lease, error) {
	for {
		latest := s.readyRevision.Load()
		if s.invalid(j) || (latest != j.revision && s.sample(j).revision < latest) {
			return nil, nil
		}
		if d.head.Load() > j.head {
			return nil, errNewHead
		}
		if j.window.Closed(time.Now()) {
			return nil, fmt.Errorf("snapshot cutoff passed waiting for gas; supply fresh prices")
		}
		ready := d.pool.Availability() // Subscribe before attempting acquisition.
		l, err := d.pool.Acquire(s.id, j.head, j.window.CutoffMS)
		if err == nil {
			return l, nil
		}
		if !waitFor(ctx, time.After(50*time.Millisecond), ready) {
			return nil, fmt.Errorf("slot %d: %w", s.id, err)
		}
	}
}
