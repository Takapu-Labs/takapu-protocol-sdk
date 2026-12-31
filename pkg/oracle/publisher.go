// Package oracle plans Pair Maps and publishes whole-slot prices. Start one Publisher per Maker and chain.
// Update queues work. Delivery reports admission and GasStatus reports execution. Always Close to drain.
package oracle

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/maker"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/transport"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
	"golang.org/x/sync/singleflight"
)

// Publisher owns one writer per slot. Never copy it or run competing writers.
type Publisher struct {
	lifecycle   sync.RWMutex
	stopping    bool
	failed      atomic.Bool
	done, drain chan struct{}
	session     context.Context
	result      error
	transport   *http.Transport
	head        atomic.Uint64
	headMu      sync.Mutex // Serializes height, hash and revision changes without holding a lock across RPCs.
	headHash    common.Hash
	revision    atomic.Uint64
	fixedTips   bool
	reads       sync.RWMutex
	transition  singleflight.Group
	wakes       []chan struct{}
	cfg         Config
	pool        *GasPool
	chain       *ethclient.Client
	client      *Client
	layout      Layout
	hash        common.Hash
	slots       map[uint8]*slotWorker

	initialRefresh time.Time // Set only after a fully successful startup poll.
}

// NewPublisher checks the chain and signer without writing. Start sets the session lifetime.
func NewPublisher(ctx context.Context, c Config) (*Publisher, error) {
	d := &Publisher{cfg: c.snapshot(), done: make(chan struct{}), drain: make(chan struct{})}
	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		base = &http.Transport{Proxy: http.ProxyFromEnvironment}
	}
	d.transport = base.Clone()
	d.transport.MaxIdleConnsPerHost = d.transport.MaxIdleConns
	node, err := rpc.DialOptions(ctx, c.RPC, rpc.WithHTTPClient(&http.Client{Transport: d.transport}))
	if err != nil {
		d.transport.CloseIdleConnections()
		return nil, c.wrap(err)
	}
	d.chain = ethclient.NewClient(node)
	d.client, err = NewClient(ctx, d.chain, c.ChainID, c.Protocol, c.Maker, d.cfg.Signer)
	if err != nil {
		d.Close()
		return nil, c.wrap(err)
	}
	return d, nil
}

// Client returns the verified contract client, valid until Close.
func (d *Publisher) Client() *Client { return d.client }

// Preview returns the base hash and planned layout without sending transactions.
func (d *Publisher) Preview(ctx context.Context) (common.Hash, Layout, error) {
	d.lifecycle.Lock()
	defer d.lifecycle.Unlock()
	if d.session != nil || d.stopping {
		return common.Hash{}, nil, errPublisherState
	}
	_, err := d.plan(ctx)
	return d.hash, maps.Clone(d.layout), d.cfg.wrap(err)
}

// InitializeMap submits and verifies changed locations. Pin BaseHash to Preview. Start never writes.
func (d *Publisher) InitializeMap(ctx context.Context) error {
	d.lifecycle.Lock()
	defer d.lifecycle.Unlock()
	if d.session != nil || d.stopping {
		return errPublisherState
	}
	return d.cfg.wrap(d.loadMap(ctx, true))
}

// ErrUnknownSlot means the active Pair Map has no such slot.
var ErrUnknownSlot = errors.New("missing or unknown slot")

var errPublisherState = errors.New("oracle: invalid publisher lifecycle state")

// Start checks the live map and opens one authenticated Maker session for
// prices, cancellations and any managed Frames. Cancel ctx to abort or Close to drain.
func (d *Publisher) Start(ctx context.Context) error {
	d.lifecycle.Lock()
	defer d.lifecycle.Unlock()
	if d.session != nil || d.stopping {
		return errPublisherState
	}
	if err := d.validateStream(); err != nil {
		return err
	}
	setup, stop := context.WithTimeout(ctx, time.Minute)
	defer stop()
	if err := d.loadMap(setup, false); err != nil {
		return d.cfg.wrap(err)
	}
	w, err := maker.Dial(ctx, maker.MakerConfig{Connection: maker.ConnectionConfig{URL: d.cfg.WSURL, APIKey: d.cfg.APIKey}})
	if err != nil {
		return d.cfg.wrap(err)
	}
	d.launch(ctx, w, transport.ViaMarketstream(w))
	return nil
}

// Update copies and queues a full slot. A newer price can supersede it before delivery.
// A full queue with an ordered tail rejects the input before tick validation,
// leaving pending work intact. Retry with a fresh snapshot when capacity returns.
func (d *Publisher) Update(ctx context.Context, u SlotUpdate) error {
	if d.cfg.Depth == nil && (u.Frame || u.Qty != 0) {
		return errors.New("managed Frames disabled")
	}
	return d.offer(ctx, u.SlotID, marketEvent{Ticks: maps.Clone(u.Ticks), Frame: u.Frame, Qty: u.Qty})
}

// Cancel supersedes waiting prices and queues a cancellation barrier.
func (d *Publisher) Cancel(ctx context.Context, id uint8) error {
	return d.offer(ctx, id, marketEvent{Cancel: true})
}

// Done closes after worker shutdown. Call Close for cleanup and the final result.
func (d *Publisher) Done() <-chan struct{} { return d.done }

// Close stops intake and drains validated jobs. Wait for it outside callbacks before restarting.
func (d *Publisher) Close() error {
	d.lifecycle.Lock()
	if !d.stopping {
		d.stopping = true
		if d.session == nil {
			d.release()
			close(d.done)
		} else {
			close(d.drain)
		}
	}
	d.lifecycle.Unlock()
	<-d.done
	return d.result
}

func (d *Publisher) printf(format string, args ...any) {
	if d.cfg.Logger != nil {
		d.cfg.Logger.Printf(format, args...)
	}
}

func (d *Publisher) release() {
	d.chain.Close()
	if d.transport != nil {
		d.transport.CloseIdleConnections()
	}
}

func (d *Publisher) report(id uint8, err error) {
	d.failed.Store(true)
	err = d.cfg.wrap(err)
	d.printf("Oracle slot=%d: %s", id, err)
	if d.cfg.OnError != nil {
		d.cfg.OnError(id, err)
	}
}

// launch installs all mailboxes before intake and closes them after the last producer leaves.
func (d *Publisher) launch(ctx context.Context, w *maker.Maker, sender oracleSender) {
	session, abort := context.WithCancelCause(ctx)
	d.session = session
	monitorDone := d.startMonitor(session)
	var jobs, reader sync.WaitGroup
	reader.Go(func() { readEvents(session, w, abort) })
	for _, slot := range d.slots {
		slot.session, slot.cancels, slot.queue = w, make(chan quoteJob, 1), make(chan []quoteJob, 1)
		out := make(chan quoteJob, 1)
		jobs.Go(func() { slot.sendJobs(session, d, sender, out) })
		jobs.Go(func() { slot.prepareJobs(session, d, out) })
	}
	go func() {
		waitFor(session, d.drain, nil)
		d.lifecycle.Lock()
		d.stopping = true
		for _, slot := range d.slots {
			close(slot.queue)
		}
		d.lifecycle.Unlock()
		jobs.Wait()
		abort(nil)
		<-monitorDone
		reader.Wait()
		w.Close()
		if cause := context.Cause(session); cause != context.Canceled || ctx.Err() != nil {
			d.result = d.cfg.wrap(cause)
		} else if d.failed.Load() {
			d.result = errors.New("one or more Oracle requests failed")
		}
		d.reads.Lock() // Join shared reads before closing RPC.
		d.release()
		d.reads.Unlock()
		close(d.done)
	}()
}

// readEvents keeps asynchronous rejections visible through the final drain.
func readEvents(ctx context.Context, w *maker.Maker, abort context.CancelCauseFunc) {
	for {
		event, err := w.Next(ctx)
		if err != nil {
			abort(fmt.Errorf("frame stream ended: %w", err))
			return
		}
		if a := event.Rejection; a != nil {
			abort(fmt.Errorf("frame rejected: pair=%d version=(%d,%d)", a.GetPair().GetPairId(), a.MajorVersion, a.MinorVersion))
			return
		}
	}
}
