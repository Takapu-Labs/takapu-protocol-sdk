package oracle

import (
	"cmp"
	"context"
	"errors"
	"math"
	"math/big"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/frame"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/maker"
	"github.com/ethereum/go-ethereum/common"
)

type submission struct{ head, cutoff, revision uint64 }

// One Frame producer and one Oracle writer per slot. Never hold validation across network I/O.
type slotWorker struct {
	ingress sync.Mutex
	id      uint8
	stream  *Stream
	session *maker.Maker
	wake    chan struct{} // Coalesced change to the head or validated input.
	queue   chan []quoteJob
	cancels chan quoteJob

	// Input, Frame publisher and Oracle writer synchronize here.
	validation                           sync.Mutex
	invalidThrough, lastFrame, validHead uint64
	latestInput                          quoteJob
	interrupt                            context.CancelFunc
	yieldAck                             func(uint64)              // let a validated successor interrupt the ACK wait at cutoff
	readyRevision                        atomic.Uint64             // newest validated job available to the signer
	probe                                atomic.Pointer[signProbe] // peer observations for payer recovery
	submitted                            submission                // single writer, Frame publisher reads under validation
	started                              atomic.Bool               // first complete Frame batch published

	// Owned by the Frame publisher.
	qty             uint32
	major           uint64 // next Frame version, including the exhausted value above MaxUint32
	frameIncomplete bool
	frameGeneration uint64

	// Owned by the Oracle writer.
	halted, uncertain bool
	submissionTime    time.Duration // signing through WS acknowledgement
	candidates        map[common.Hash]bool
	allowStaleOnce    bool // Only a preceding non-stale reply permits one stale seq.
}

type marketEvent struct {
	received time.Time
	Ticks    map[uint32]uint32
	Frame    bool
	Qty      uint32
	Cancel   bool
}

// Only pure prices may overwrite an earlier queued price.
func (e marketEvent) requiresFrameOrder() bool { return e.Frame || e.Qty != 0 }

var errFrameQty = errors.New("qty exceeds the 24-bit Frame limit")

// Age limits admission. An already claimed write can still receive its ACK.
const maxPriceAge = time.Second

// Bound ordered work per mailbox. The consumer may own one additional batch.
const maxQueuedJobs = 64

var errQueueFull = errors.New("oracle: slot depth queue full; retry with fresh input")

// The input timestamp and revision survive repacking. Each dispatch receives a fresh sequence.
type quoteJob struct {
	generation uint64
	carried    bool
	marketEvent
	window         Window
	revision, head uint64
	word           *big.Int // nil for cancellation. Repacking may clear a private copy.
	// Cancellation only. A new request can extend the barrier once. Retries
	// keep its deadline even if the first acknowledgement was lost.
	refreshDeadline bool
	cancelAttempted bool
	acceptedHead    uint64   // Admission height from a confirmed reply, independent of ACK arrival.
	coveredUntil    uint64   // already confirmed barrier when refreshing a repeated cancel
	priorDeadlines  []uint64 // earlier cancellations coalesced before the writer took this job
}

// Mark an input barrier and interrupt a pending price, never a cancellation.
func (s *slotWorker) invalidate(through uint64) {
	s.invalidThrough = max(s.invalidThrough, through)
	if s.interrupt != nil {
		s.interrupt()
	}
}

// The word, height and deadline are one snapshot. Callers work on a private job.
func (d *Publisher) pack(s *slotWorker, j *quoteJob, head uint64, at time.Time) error {
	if head == 0 || head > math.MaxUint32 {
		return errNewHead
	}
	word, err := d.layout.Pack(s.id, uint32(head), j.Ticks)
	if err == nil {
		j.head, j.word, j.window = head, word, d.cfg.Schedule.Next(at, head)
	}
	return err
}

// Serialize validation with dispatch so incomplete input invalidates pending signatures.
func (d *Publisher) prepare(s *slotWorker, e marketEvent) (quoteJob, error) {
	s.validation.Lock()
	defer s.validation.Unlock()
	j := quoteJob{marketEvent: e, revision: s.latestInput.revision + 1, head: d.head.Load(), refreshDeadline: e.Cancel}
	var err error
	switch {
	case e.Cancel:
		if j.head != 0 {
			j.window = d.cfg.Schedule.Next(j.received, j.head)
		}
	case e.Qty > frame.MaxTick:
		err = errFrameQty
	default:
		s.validHead = max(j.head, s.validHead)
		if s.session != nil {
			j.generation = s.session.Status().Generation
		}
		err = d.pack(s, &j, s.validHead, j.received)
	}
	if j.word != nil && !e.requiresFrameOrder() {
		s.latestInput = j
		return j, nil
	}
	s.latestInput = quoteJob{revision: j.revision}
	if j.word == nil {
		s.invalidate(j.revision)
	} else {
		s.lastFrame = j.revision
		s.invalidate(0) // Interrupt signing but preserve earlier ordered depth changes.
	}
	return j, err
}

// Only sample a checked price at this height without crossing a depth change or cancel.
func (s *slotWorker) sample(j quoteJob) quoteJob {
	s.validation.Lock()
	defer s.validation.Unlock()
	n := s.latestInput
	eligible := j.revision > max(s.invalidThrough, s.lastFrame) && j.head == s.validHead
	if eligible && n.word != nil && n.revision > j.revision && n.generation == j.generation && n.head == j.head && n.window == j.window {
		return n
	}
	return j
}

func (s *slotWorker) sessionChanged(j quoteJob) bool {
	if s.session == nil {
		return false
	}
	status := s.session.Status()
	return status.Phase != maker.Connected || status.Generation != j.generation
}

// invalid checks price eligibility. Cancels expire by height.
func (s *slotWorker) invalid(j quoteJob) bool {
	s.validation.Lock()
	defer s.validation.Unlock()
	return j.word != nil && (s.staleLocked(j) || j.revision < s.lastFrame || j.carried && j.revision != s.latestInput.revision)
}

// Under validation, older depth requests may still update the book in order.
func (s *slotWorker) staleLocked(j quoteJob) bool {
	return s.sessionChanged(j) || j.head != s.validHead || j.revision <= s.invalidThrough || time.Since(j.received) >= maxPriceAge
}

// Bound intake reads independently of the final signing check.
func (d *Publisher) readHead(ctx context.Context, slot *slotWorker, job quoteJob) (uint64, error) {
	head, err := d.priceHead(ctx, slot, job)
	slot.validation.Lock()
	defer slot.validation.Unlock()
	if err != nil || head == 0 || head > math.MaxUint32 {
		slot.invalidate(job.revision)
		return 0, errors.New("chain head unavailable; skipping event, supply a fresh snapshot")
	}
	slot.validHead = head
	return head, nil
}

// Prepare Frames independently of ACK waits. Reuse a read only within its original window.
func (slot *slotWorker) prepareJobs(ctx context.Context, d *Publisher, out chan quoteJob) {
	defer close(out)
	for batch := range slot.queue {
		for len(batch) > 0 {
			job := batch[0]
			batch = batch[1:]
			if time.Since(job.received) >= maxPriceAge {
				continue
			}
			readStarted := time.Now()
			head, err := d.readHead(ctx, slot, job)
			if d.cfg.Trace {
				d.printf("[oracle_input] slot=%d revision=%d received_us=%d queue_us=%d head_us=%d head=%d ok=%t", slot.id, job.revision, job.received.UnixMicro(), readStarted.Sub(job.received).Microseconds(), time.Since(readStarted).Microseconds(), head, err == nil)
			}
			if err != nil {
				d.report(slot.id, err)
				continue
			}
			if slot.started.Load() && len(batch) == 0 && !job.requiresFrameOrder() {
				batch = take(slot.queue)
				if len(batch) == 1 && !batch[0].requiresFrameOrder() {
					if batch[0].window.CutoffMS != job.window.CutoffMS || batch[0].head > head {
						continue
					}
					job, batch = batch[0], nil
				}
			}
			ready, err := d.bindPrice(ctx, slot, &job, head)
			if err != nil {
				d.report(slot.id, err)
			}
			if !ready {
				continue
			}
			slot.markReady(job.revision)
			take(out)
			out <- job
		}
	}
}

// Take ownership of the pending value, or return the zero value without blocking.
func take[T any](ch <-chan T) (value T) {
	select {
	case value = <-ch:
	default:
	}
	return value
}

// Keep the seed and ordered depth changes, coalescing only a trailing pure price.
func enqueue(batch []quoteJob, s *slotWorker, job quoteJob) {
	if job.Cancel {
		if prev := take(s.cancels); prev.Cancel {
			job.priorDeadlines = appendDeadline(prev.priorDeadlines, prev.window.Deadline)
			job.window.Deadline = max(job.window.Deadline, prev.window.Deadline)
		}
		s.cancels <- job
		return
	}
	if n := len(batch); n > 0 && (n > 1 || s.started.Load()) && !batch[n-1].requiresFrameOrder() { // Preserve the initial Frame seed.
		batch = batch[:n-1]
	}
	s.queue <- append(batch, job)
}

// Serialize offers per slot. Closing queues needs the exclusive lifecycle lock.
func (d *Publisher) offer(ctx context.Context, id uint8, e marketEvent) error {
	d.lifecycle.RLock()
	defer d.lifecycle.RUnlock()
	if d.session == nil || d.stopping || d.session.Err() != nil {
		return errPublisherState
	}
	s := d.slots[id]
	if s == nil {
		return ErrUnknownSlot
	}
	s.ingress.Lock()
	defer s.ingress.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	e.received = time.Now()
	batch := take(s.queue)
	for len(batch) > 0 && e.received.Sub(batch[0].received) >= maxPriceAge {
		batch[0] = quoteJob{}
		batch = batch[1:]
	}
	if !e.Cancel && len(batch) >= maxQueuedJobs && batch[len(batch)-1].requiresFrameOrder() {
		s.queue <- batch
		return errQueueFull
	}
	j, err := d.prepare(s, e)
	if err == nil {
		enqueue(batch, s, j)
	} else if len(batch) > 0 {
		s.queue <- batch
	}
	return err
}

// markReady lets only validated successors interrupt a waiter.
func (s *slotWorker) markReady(revision uint64) {
	s.validation.Lock()
	defer s.validation.Unlock()
	s.readyRevision.Store(revision)
	signal(s.wake)
	if s.yieldAck != nil {
		s.yieldAck(revision)
	}
}

// After cutoff only a validated successor may preempt an outstanding ACK wait.
func (s *slotWorker) watchSuccessor(revision uint64, cutoff time.Time) func() {
	s.validation.Lock()
	defer s.validation.Unlock()
	abort := s.interrupt
	var timer *time.Timer
	s.yieldAck = func(latest uint64) {
		if latest > revision && abort != nil && timer == nil {
			timer = time.AfterFunc(time.Until(cutoff), abort)
		}
	}
	s.yieldAck(s.readyRevision.Load())
	return func() {
		s.validation.Lock()
		s.yieldAck = nil
		if timer != nil {
			timer.Stop()
		}
		s.validation.Unlock()
	}
}

// Remember every possible winner at this signed block, including lost ACKs.
func (s *slotWorker) remember(j quoteJob) {
	if s.submitted.head != j.head {
		s.candidates = make(map[common.Hash]bool)
	}
	s.candidates[common.BigToHash(j.word)] = true
	s.validation.Lock()
	s.submitted = submission{head: j.head, cutoff: j.window.CutoffMS, revision: j.revision}
	s.validation.Unlock()
}

// checkRecovery halts on an unexpected winner. Only the pool can release the nonce.
func (s *slotWorker) checkRecovery(head uint64, word *big.Int) error {
	_, block, _, err := Unpack(word)
	if err != nil {
		return err
	}
	if block != 0 && uint64(block) >= s.submitted.head {
		if !s.candidates[common.BigToHash(word)] {
			s.halted = true
			return errors.New("unexpected on-chain price; check for competing writers")
		}
		if uint64(block) >= head {
			return errors.New("slot already updated; wait for a newer block")
		}
	}
	s.uncertain = false
	return nil
}

type framePublisher interface {
	Status() maker.ClientStatus
	PublishTicksAtGeneration(context.Context, frame.FrameSpec, frame.Signer, uint64) error
}

// Only the Frame producer reads the batch state.
func (s *slotWorker) needsFrame(e marketEvent, generation uint64) bool {
	return !s.started.Load() || s.frameIncomplete || generation != s.frameGeneration || e.Frame || e.Qty != 0 && e.Qty != s.qty
}

// pushFrames requires a complete batch on one session. Retry partial writes at a higher major.
func (d *Publisher) pushFrames(ctx context.Context, w framePublisher, s *slotWorker, e marketEvent, head uint32, expected uint64) (bool, error) {
	first := !s.started.Load()
	generation := w.Status().Generation
	if expected != 0 && generation != expected {
		return false, errors.New("session changed before Frame batch")
	}
	ctx, stop := context.WithDeadline(ctx, e.received.Add(maxPriceAge))
	defer stop()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	// A zero Oracle tick has no corresponding Frame base price. Check the
	// entire batch before changing quantity, reserving a version or writing.
	for _, tick := range e.Ticks {
		if tick == 0 {
			return false, errors.New("a Frame batch requires a positive tick for every mapped pair")
		}
	}
	s.qty = cmp.Or(e.Qty, s.qty)
	if s.qty == 0 {
		return false, errors.New("set a positive qty for the first Frame")
	}
	s.frameIncomplete = true // Never reuse a partially sent version.
	if s.major > math.MaxUint32 {
		return false, errors.New("no higher Frame major version is available")
	}
	major := uint32(s.major)
	s.major++
	for _, id := range d.layout[s.id] {
		if id == 0 {
			continue
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		bids, asks := d.cfg.Depth(id, e.Ticks[id], s.qty)
		if err := ctx.Err(); err != nil {
			return false, err
		}
		spec := frame.FrameSpec{
			ChainID: d.cfg.ChainID, Protocol: d.cfg.Protocol, Maker: d.cfg.Maker, Pair: d.cfg.FramePairs[id],
			BaseTick: e.Ticks[id], Bids: bids, Asks: asks, SignedBlock: head,
			UpdatedAt: uint32(time.Now().Unix()), MajorVersion: major, CodecVersion: frame.CodecVersion,
		}
		if err := w.PublishTicksAtGeneration(ctx, spec, d.cfg.Signer, generation); err != nil {
			return false, err
		}
		if w.Status().Generation != generation {
			return false, errors.New("session changed during Frame batch")
		}
		d.printf("Frame sent pair=%d major=%d tick=%d block=%d", id, major, spec.BaseTick, head)
	}
	s.frameGeneration, s.frameIncomplete = generation, false
	s.started.Store(true)
	return first, nil
}

// Refresh the word before optional depth work. Price-only updates still require the original Maker session.
func (d *Publisher) bindPrice(ctx context.Context, slot *slotWorker, job *quoteJob, head uint64) (bool, error) {
	if job.head != head {
		if err := d.pack(slot, job, head, job.received); err != nil {
			return false, err
		}
	}
	if d.cfg.Depth == nil || !slot.needsFrame(job.marketEvent, job.generation) {
		return !slot.invalid(*job), nil
	}
	slot.validation.Lock()
	started := slot.started.Load()
	discard := slot.staleLocked(*job) || (started && !job.requiresFrameOrder() && job.revision < slot.lastFrame)
	if !discard && started && slot.frameGeneration != job.generation {
		slot.invalidate(job.revision - 1)
	}
	slot.validation.Unlock()
	if discard {
		return false, nil
	}
	first, err := d.pushFrames(ctx, slot.session, slot, job.marketEvent, uint32(head), job.generation)
	job.generation = slot.frameGeneration
	return err == nil && !first && !slot.invalid(*job), err
}
