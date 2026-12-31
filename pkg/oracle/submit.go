package oracle

import (
	"cmp"
	"context"
	"errors"
	"math"
	"time"

	stream "github.com/Takapu-Labs/takapu-protocol-sdk/v2/internal"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/maker"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/transport"
	pb "github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/types"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// Each cancellation retry retains its deadline. The writer keeps the sampled revision and assigned window on retry.
func (d *Publisher) submit(ctx context.Context, sender oracleSender, s *slotWorker, j *quoteJob) error {
	retry := j.cancelAttempted
	var deadline time.Time
	if j.Cancel {
		j.cancelAttempted = true
		if j.cancelExpired(retry, d.head.Load()) {
			return errCancelExpired
		}
		deadline = time.Now().Add(min(4*time.Second, time.Duration(d.cfg.Schedule.IntervalMS)*time.Millisecond/3))
	} else if j.word == nil || s.invalid(*j) {
		return nil
	} else {
		deadline = d.priceExpiry(*j)
	}
	work, stop := context.WithDeadline(ctx, deadline)
	defer stop()
	if s.halted {
		return errors.New("slot paused; check stream ownership and clock")
	}
	if !j.Cancel {
		return d.submitPrice(ctx, work, sender, s, j)
	}
	ready, err := d.anchorCancellation(work, j, retry)
	if err == nil && ready {
		_, err = d.publish(work, sender, s, j, payerResult{})
	}
	return err
}

// submitPrice owns the lease through dispatch. After socket claim, the ACK may arrive past cutoff.
func (d *Publisher) submitPrice(ctx, work context.Context, sender oracleSender, s *slotWorker, j *quoteJob) error {
	ok, err := d.assignWindow(work, s, j)
	if err != nil || !ok {
		return err
	}
	cutoff := time.UnixMilli(int64(j.window.CutoffMS))
	sign, stop := context.WithDeadline(work, cutoff)
	defer stop()
	p := priceAttempt{job: *j}
	var submitted common.Hash // Zero until possible delivery.
	defer func() {
		if p.lease == nil {
			d.pool.CancelWait(s.id, j.window.CutoffMS)
		} else {
			p.lease.Finish(submitted, p.job.window.Deadline)
		}
	}()
	err = d.preparePrice(sign, s, &p)
	*j = p.job
	if err != nil || p.update == nil {
		return err
	}
	signed, err := d.signPayer(sign, s, &p)
	if err != nil || signed.tx == nil || s.invalid(p.job) {
		return err
	}
	if p.job.window.Closed(time.Now()) {
		return errors.New("snapshot cutoff passed during signing; supply fresh prices")
	}
	submitted, err = d.publish(ctx, sender, s, j, signed)
	return err
}

func (d *Publisher) traceQuote(slot uint8, j *quoteJob, req Request, tx *types.Transaction) {
	payload := "tx=0x"
	if !j.Cancel {
		payload = "txHash=" + tx.Hash().Hex()
		d.printf("[signed candidate] Oracle.updatePrices(maker=%s, packedPrices=[%s], signature=<redacted>) slot=%d signedBlock=%d ticks=%v", d.cfg.Maker, j.word, slot, j.head, j.Ticks)
	}
	d.printf("[WS] OracleUpdate(chainId=%d, maker=%s, slotId=%d, uuid=%s, seq=%d, maxBlockNumber=%d, %s)", d.cfg.ChainID, d.cfg.Maker, slot, req.UUID, req.Seq, req.Deadline, payload)
}

// Send distinguishes a definite refusal from a possibly delivered write.
type oracleSender interface {
	Send(context.Context, transport.Message) (transport.Reply, bool, error)
}

func (d *Publisher) exchange(ctx context.Context, sender oracleSender, s *slotWorker, j quoteJob, req Request) (transport.Reply, bool, error) {
	m := transport.Message{Request: req, ChainID: d.cfg.ChainID, Maker: d.cfg.Maker, SlotID: s.id, Generation: j.generation}
	if len(req.Tx) > 0 {
		m.Cutoff = minTime(time.UnixMilli(int64(j.window.CutoffMS)), j.received.Add(maxPriceAge))
		defer s.watchSuccessor(j.revision, m.Cutoff)()
	}
	if d.cfg.Trace {
		m.Trace = func(t maker.OracleTiming, a *pb.OracleAck, err error) { d.traceDelivery(s.id, j, req.Seq, t, a, err) }
	}
	ack, unknown, err := sender.Send(ctx, m)
	if !unknown && errors.Is(err, stream.ErrOracleHeadChanged) {
		err = errNewHead
	}
	return ack, unknown, err
}

// Allocate seq at dispatch. A cancel never resolves an uncertain price.
func (d *Publisher) publish(ctx context.Context, sender oracleSender, s *slotWorker, j *quoteJob, price payerResult) (common.Hash, error) {
	var candidate, hash common.Hash
	var tx []byte
	if !j.Cancel {
		var err error
		tx, err = price.tx.MarshalBinary()
		if err != nil {
			return candidate, err
		}
		if time.Since(j.received) >= maxPriceAge || ctx.Err() != nil {
			return candidate, cmp.Or(ctx.Err(), context.DeadlineExceeded)
		}
		if d.head.Load() != price.verifiedHead || d.revision.Load() != price.revision { // Marketstream rechecks under the write lock.
			return candidate, errNewHead
		}
		ctx = stream.WithOracleHead(ctx, &d.revision, price.revision)
	}
	req := s.stream.Next(tx, j.window.Deadline)
	if d.cfg.Trace {
		d.traceQuote(s.id, j, req, price.tx)
	}
	ack, unknown, err := d.exchange(ctx, sender, s, *j, req)
	if err == nil {
		err = d.applyReply(s, j, req, ack)
	}
	if !j.Cancel {
		hash = price.tx.Hash()
		s.uncertain = unknown
		if err == nil || unknown {
			s.remember(*j)
			candidate = hash
		} else if _, refused := errors.AsType[transport.Rejection](err); refused {
			s.validation.Lock() // Retire even queued copies.
			s.invalidThrough = max(s.invalidThrough, j.revision)
			s.validation.Unlock()
		}
		if err == nil {
			s.submissionTime = time.Since(price.started)
		}
	}
	if notify := d.cfg.OnDelivery; notify != nil {
		notify(Delivery{SlotID: s.id, Seq: req.Seq, Deadline: j.window.Deadline, Cancel: j.Cancel, Unknown: unknown, TxHash: hash, Err: d.cfg.wrap(err)})
	}
	return candidate, err
}

// applyReply checks cancellation coverage at admission. An ACK never proves execution.
func (d *Publisher) applyReply(s *slotWorker, pending *quoteJob, req Request, ack transport.Reply) error {
	existing := ack.Error == "uuid has been canceled"
	if pending.Cancel && (existing || ack.Error == "") {
		if !existing && ack.Deadline < req.Deadline {
			return errors.New("unconfirmed cancellation deadline")
		}
		if ack.AcceptedHead >= req.Deadline {
			return errCancelExpired
		}
		pending.acceptedHead = ack.AcceptedHead
		pending.window.Deadline = max(pending.window.Deadline, ack.Deadline)
		if existing && ack.Deadline >= req.Deadline {
			ack.Error = ""
		}
	}
	stale := ack.Error == "stale seq"
	s.halted = s.halted || ack.Error == "uuid belongs to another maker" || (stale && !s.allowStaleOnce)
	s.allowStaleOnce = !stale
	if ack.Error != "" {
		return transport.Reject(ack.Error, "relayer rejected quote")
	}
	if existing {
		d.printf("Oracle cancellation confirmed slot=%d (existing barrier)", s.id)
		return nil
	}
	if d.cfg.Trace {
		d.printf("[WS reply] uuid=%s seq=%d accepted=true", ack.UUID, ack.Seq)
	}
	d.printf("Oracle accepted slot=%d cancel=%t deadline=%d", s.id, pending.Cancel, pending.window.Deadline)
	return nil
}

// Log WS timestamps from the publisher clock. An interrupted write may already have reached the peer.
func (d *Publisher) traceDelivery(slot uint8, j quoteJob, seq uint64, t maker.OracleTiming, ack *pb.OracleAck, err error) {
	outcome := ack.GetOutcome().String()
	if err != nil {
		switch {
		case errors.Is(err, context.DeadlineExceeded):
			outcome = "timeout"
		case errors.Is(err, context.Canceled):
			outcome = "interrupted"
		default:
			outcome = "transport_error"
		}
	}
	us := func(at time.Time) int64 {
		if at.IsZero() {
			return 0
		}
		return at.UnixMicro()
	}
	d.printf("[oracle_ws] slot=%d revision=%d seq=%d generation=%d request_id=%d received_us=%d cutoff_ms=%d queued_us=%d started_us=%d written_us=%d finished_us=%d outcome=%s", slot, j.revision, seq, t.Generation, t.RequestID, us(j.received), j.window.CutoffMS, us(t.Queued), us(t.Started), us(t.Written), us(t.Finished), outcome)
}

// One writer owns sequence, cancellation and deferral through reconnects and drain.
func (slot *slotWorker) sendJobs(ctx context.Context, d *Publisher, sender oracleSender, q <-chan quoteJob) {
	var c cancelState
	var carryAt <-chan time.Time
	var deferred quoteJob
	for q != nil || carryAt != nil || len(slot.cancels) > 0 {
		var job quoteJob
		var ok bool
		select {
		case <-ctx.Done():
			return
		case job = <-slot.cancels:
		case <-carryAt:
			job = deferred
			job.carried = true // Consume the only deferral. assignWindow rebuilds before signing.
		case job, ok = <-q:
			if !ok {
				q = nil
				continue
			}
		case <-c.retry:
			job = c.pending
		}
		carryAt = nil

		if job.Cancel {
			c.replace(job)
			err := d.submit(ctx, sender, slot, &c.pending)
			c.settle(slot, d.head.Load(), err, d.report)
			if c.retry != nil {
				d.printf("Oracle slot=%d cancellation pending deadline=%d: %s", slot.id, c.pending.window.Deadline, d.cfg.redact(err))
			}
			continue
		}
		c.expire(job.head, slot, c.retry != nil, d.report)
		if job.head <= c.paused || job.revision <= slot.submitted.revision || len(slot.cancels) > 0 {
			continue
		}

		deferred, carryAt = slot.sendPrice(ctx, d, sender, job)
	}
	if c.retry != nil {
		d.report(slot.id, errors.New("stopped with unconfirmed cancellation"))
	}
}

// Intake can interrupt preparation or delivery but cannot take over the lease.
func (slot *slotWorker) sendPrice(ctx context.Context, d *Publisher, sender oracleSender, job quoteJob) (quoteJob, <-chan time.Time) {
	attempt, abort := context.WithCancel(ctx)
	slot.validation.Lock()
	slot.interrupt = abort
	slot.validation.Unlock()
	err := d.submit(attempt, sender, slot, &job)
	if errors.Is(err, errNewHead) && slot.canCarry(job) {
		retry := job // Preserve the original for deferral.
		err = d.carry(attempt, slot, &retry)
		if err == nil && retry.word != nil {
			job = retry
			err = d.submit(attempt, sender, slot, &job)
		}
	}
	slot.validation.Lock()
	slot.interrupt = nil
	interrupted := attempt.Err() != nil
	slot.validation.Unlock()
	abort()
	if interrupted { // Never replay an ambiguous write.
		return quoteJob{}, nil
	}
	if at := time.UnixMilli(int64(job.window.CutoffMS)); at.Before(job.received.Add(maxPriceAge)) && slot.deferUnsent(job, err) {
		return job, time.After(time.Until(at))
	}
	if err != nil {
		d.report(slot.id, err)
	}
	return quoteJob{}, nil
}

var errCancelTimingUnknown = errors.New("relayer did not confirm acceptance height for prior cancellation")

var errCancelExpired = errors.New("cancellation unconfirmed at deadline")

// A new request replaces pending work, retaining every earlier uncovered deadline.
// A successful reply confirms coverage at admission. A failure schedules a retry
// only while the barrier is live. Both paths pause prices through the longest deadline.
type cancelState struct {
	paused, confirmed uint64
	pending           quoteJob
	retry             <-chan time.Time
	outstanding       []uint64
}

// Report each distinct expired deadline once, even after a failed refresh.
func (c *cancelState) expire(head uint64, slot *slotWorker, includePending bool, report func(uint8, error)) {
	var last uint64
	for len(c.outstanding) > 0 && c.outstanding[0] <= head {
		last = c.outstanding[0]
		report(slot.id, errCancelExpired)
		c.outstanding = c.outstanding[1:]
	}
	deadline := c.pending.window.Deadline
	if includePending && deadline != 0 && head >= deadline {
		if deadline != last && (c.pending.refreshDeadline || deadline > c.confirmed) {
			report(slot.id, errCancelExpired)
		}
		c.retry = nil
	}
}

// Append only strictly increasing deadlines to the pending barrier.
func appendDeadline(deadlines []uint64, deadline uint64) []uint64 {
	if deadline != 0 && (len(deadlines) == 0 || deadlines[len(deadlines)-1] < deadline) {
		return append(deadlines, deadline)
	}
	return deadlines
}

// Merge barriers but retain earlier unconfirmed deadlines for the acceptance check.
func (c *cancelState) replace(job quoteJob) {
	if job.revision != c.pending.revision && (c.retry != nil || c.confirmed != 0) {
		deadline := c.pending.window.Deadline
		if c.retry != nil {
			c.outstanding = appendDeadline(c.outstanding, deadline)
		}
		job.window.Deadline = max(job.window.Deadline, c.confirmed, deadline)
		job.coveredUntil = c.confirmed
	}
	for _, deadline := range job.priorDeadlines { // An in-flight ACK may already cover these.
		if deadline > c.confirmed {
			c.outstanding = appendDeadline(c.outstanding, deadline)
		}
	}
	job.priorDeadlines = nil
	c.pending, c.retry = job, nil
}

// settle detects gaps when a later ACK covers earlier unconfirmed deadlines.
func (c *cancelState) settle(slot *slotWorker, head uint64, err error, report func(uint8, error)) {
	observed := c.pending.head // Prefer admission over ACK arrival.
	if err != nil {
		observed = max(observed, head)
		if errors.Is(err, errCancelExpired) {
			observed = max(observed, c.pending.window.Deadline)
		}
	} else if c.pending.acceptedHead != 0 {
		observed = c.pending.acceptedHead
	}
	c.expire(observed, slot, err != nil && !slot.halted, report)
	c.paused = cmp.Or(c.pending.window.Deadline, uint64(math.MaxUint64))
	if err == nil {
		if len(c.outstanding) > 0 && c.pending.acceptedHead == 0 && c.outstanding[0] < c.paused {
			report(slot.id, errCancelTimingUnknown)
		}
		c.outstanding, c.confirmed = nil, c.paused
		return
	}
	if slot.halted {
		report(slot.id, err)
	} else if c.pending.window.Deadline == 0 || observed < c.paused {
		c.retry = time.After(100 * time.Millisecond)
	}
}

func (j quoteJob) cancelExpired(retry bool, h uint64) bool {
	return (retry || !j.refreshDeadline) && j.window.Deadline != 0 && h >= j.window.Deadline
}

// Only a fresh cancellation may extend an anchored barrier.
func (d *Publisher) anchorCancellation(ctx context.Context, j *quoteJob, retry bool) (bool, error) {
	h, err := d.chain.BlockNumber(ctx)
	if err != nil {
		return false, err
	}
	j.head = max(j.head, h)
	if j.cancelExpired(retry, h) {
		return false, errCancelExpired
	}
	if j.window.Deadline == 0 || j.refreshDeadline {
		if h == 0 {
			return false, errors.New("waiting for chain head")
		}
		fresh := d.cfg.Schedule.Next(j.received, j.head)
		j.window.Deadline = max(j.window.Deadline, fresh.Deadline)
		j.refreshDeadline = false // Never extend after a lost ACK.
	}
	j.window.Deadline = max(j.window.Deadline, j.coveredUntil)
	return j.window.Deadline > j.coveredUntil, nil
}
