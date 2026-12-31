package oracle

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"math/big"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/internal/transaction"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/frame"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/transport"
	"github.com/ethereum/go-ethereum/accounts/abi/bind/v2"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/gorilla/websocket"
)

// Config describes one Publisher. NewPublisher copies pair metadata and gas settings. Signers and callbacks must support concurrent calls.
type Config struct {
	Logger          *log.Logger // Optional diagnostics. Nil disables logging.
	RPC             string      // Chain RPC endpoint.
	ChainID         uint64
	Protocol, Maker common.Address
	Signer          frame.Signer // Registered Frame signer, also signs Oracle updates.
	Pairs           []PairPlan   // Complete desired map, including inactive pairs to retain.
	BaseHash        string       // Optional reviewed hash from Preview.
	Schedule        Schedule
	GasPool         GasPoolConfig

	// WSURL and APIKey authenticate the Maker session for Frames, prices and cancellations.
	WSURL, APIKey string

	// Depth enables managed Frames. The first input seeds depth. Leave nil for independent prices.
	Depth      func(pairID, tick, qty uint32) (bids, asks []frame.Level)
	FramePairs map[uint32]frame.Pair
	Major, Qty uint32 // First Frame version and initial quantity in lots.
	Trace      bool   // Include detailed timings and candidate hashes.

	// Callbacks run inline on concurrent workers. Return promptly without calling back into Publisher.
	OnGas func(index int, head uint64, status GasStatus)
	// OnDelivery reports each sequenced dispatch attempt, including failures.
	// Skipped inputs and cancellations covered without dispatch produce no callback.
	OnDelivery func(Delivery)
	OnError    func(slot uint8, err error)
}

// GasPoolConfig takes dedicated signers, for example from DerivePayers.
type GasPoolConfig struct {
	Payers               []*bind.TransactOpts
	MinBalance           *big.Int // Wei. Nil uses 10^16.
	TrustRelayerDeadline bool     // Only when the upstream Relayer enforces maxBlockNumber.
}

// Snapshot mutable inputs once. Signers, callbacks and the logger remain caller-owned.
func (c Config) snapshot() Config {
	c.Pairs = slices.Clone(c.Pairs)
	for i, p := range c.Pairs {
		if p.Slot != nil {
			c.Pairs[i].Slot = new(*p.Slot)
		}
		if p.Position != nil {
			c.Pairs[i].Position = new(*p.Position)
		}
	}
	c.FramePairs = maps.Clone(c.FramePairs)
	for id, p := range c.FramePairs {
		if p.PriceTickSize != nil {
			p.PriceTickSize = new(big.Int).Set(p.PriceTickSize)
		}
		if p.LotSize != nil {
			p.LotSize = new(big.Int).Set(p.LotSize)
		}
		c.FramePairs[id] = p
	}
	g := &c.GasPool
	g.Payers = slices.Clone(g.Payers)
	for i, p := range g.Payers {
		if p != nil {
			g.Payers[i] = transaction.CloneOpts(p)
		}
	}
	if g.MinBalance != nil {
		g.MinBalance = new(big.Int).Set(g.MinBalance)
	}
	return c
}

type redactedError struct {
	cause error
	text  string
}

func (e *redactedError) Error() string { return e.text }
func (e *redactedError) Unwrap() error { return e.cause }

// Keep transaction hashes for reconciliation while redacting sensitive RPC details.
func (c Config) redact(err error) string {
	if tx, ok := errors.AsType[*MapTransactionError](err); ok {
		return fmt.Sprintf("setPairMap tx=%s: %s", tx.TxHash, c.redact(tx.Err))
	}
	if e, ok := errors.AsType[rpc.HTTPError](err); ok {
		return fmt.Sprintf("RPC HTTP %d %s", e.StatusCode, http.StatusText(e.StatusCode))
	}
	if e, ok := errors.AsType[rpc.Error](err); ok {
		return fmt.Sprintf("RPC error code=%d", e.ErrorCode())
	}
	if e, ok := errors.AsType[*websocket.CloseError](err); ok {
		return fmt.Sprintf("WebSocket closed code=%d", e.Code)
	}
	message := err.Error()
	secrets := []string{c.APIKey}
	for _, raw := range []string{c.RPC, c.WSURL} {
		secrets = append(secrets, raw)
		u, err := url.Parse(raw)
		if err != nil || raw == "" {
			continue
		}
		secrets = append(secrets, u.Redacted())
		if u.User != nil {
			password, _ := u.User.Password()
			secrets = append(secrets, u.User.String(), u.User.Username(), password)
			u.User = nil
			secrets = append(secrets, u.String())
		}
		if u.Path != "/" {
			secrets = append(secrets, u.Path, u.EscapedPath())
		}
		for _, values := range u.Query() {
			for _, v := range values {
				secrets = append(secrets, v, url.QueryEscape(v))
			}
		}
	}
	slices.SortFunc(secrets, func(a, b string) int { return len(b) - len(a) })
	for _, secret := range secrets {
		if secret != "" {
			message = strings.ReplaceAll(message, secret, "[redacted]")
		}
	}
	return message
}

// wrap keeps error identity while masking credentials in diagnostics.
func (c Config) wrap(err error) error {
	if err == nil {
		return nil
	}
	return &redactedError{cause: err, text: c.redact(err)}
}

func (d *Publisher) configure() error {
	c := &d.cfg
	d.slots = make(map[uint8]*slotWorker, len(d.layout))
	if c.Depth != nil {
		for _, plan := range c.Pairs {
			pair := c.FramePairs[plan.ID]
			if pair.PairID != plan.ID {
				return fmt.Errorf("missing frame pair %d", plan.ID)
			}
			if err := frame.ValidatePair(pair); err != nil {
				return err
			}
		}
	}
	for id := range d.layout {
		d.slots[id] = &slotWorker{id: id, wake: make(chan struct{}, 1), stream: NewStream(c.ChainID, c.Maker, id), qty: c.Qty, major: uint64(c.Major)}
		d.slots[id].started.Store(c.Depth == nil)
	}
	return nil
}

func (d *Publisher) validateStream() error {
	c := &d.cfg
	if err := c.Schedule.Validate(); err != nil {
		return err
	}
	if c.Qty > frame.MaxTick {
		return errFrameQty
	}
	if !transport.ValidSocket(c.WSURL) {
		return errors.New("set ws_url to a valid Maker WSS endpoint")
	}
	if c.APIKey == "" {
		return errors.New("set api_key to the Maker API key")
	}
	return nil
}

// plan keeps the verified base hash with the locations used for planning.
func (d *Publisher) plan(ctx context.Context) (bool, error) {
	snapshot, err := d.client.PairMapSnapshot(ctx)
	if err != nil {
		return false, err
	}
	d.hash = snapshot.Hash
	d.layout, err = PlanSlots(snapshot.IDs, snapshot.Locations, d.cfg.Pairs)
	return err == nil && !d.layout.Matches(snapshot.IDs, snapshot.Locations), err
}

// Only explicit initialization with a changed plan can lease a payer for VerifyMap.
func (d *Publisher) loadMap(setup context.Context, initMap bool) error {
	changed, err := d.plan(setup)
	if err != nil {
		return err
	}
	if expected := d.cfg.BaseHash; expected != "" && !strings.EqualFold(expected, d.hash.Hex()) {
		return errors.New("pair map changed since preview; review the map again")
	}
	switch {
	case changed && !initMap:
		return errors.New("pair map differs; initialize it before publishing")
	case !changed && initMap:
		return nil
	case !initMap:
		if err := d.configure(); err != nil {
			return err
		}
	}
	head, err := d.setupPool(setup)
	if err != nil {
		return err
	}
	if !changed {
		hash, err := d.client.MapHash(setup) // Recheck after pool setup.
		if err == nil && hash != d.hash {
			return errors.New("pair map changed during startup")
		}
		return err
	}
	lease, err := d.pool.Acquire(0, head, 0)
	if err != nil {
		return err
	}
	var candidate common.Hash
	defer func() { lease.Finish(candidate, 0) }()
	d.hash, err = d.client.VerifyMap(setup, d.hash, d.layout, &lease.Payer)
	if sent, ok := errors.AsType[*MapTransactionError](err); ok {
		candidate = sent.TxHash
	}
	if err == nil {
		d.printf("Oracle map verified hash=%s", d.hash)
	}
	return err
}

// setupPool pins initial payer balances and nonces to a common head.
func (d *Publisher) setupPool(ctx context.Context) (uint64, error) {
	cfg := d.cfg.GasPool
	var err error
	d.pool, err = NewGasPool(cfg.Payers, d.cfg.Signer.Address(), cmp.Or(cfg.MinBalance, big.NewInt(1e16)))
	if err != nil {
		return 0, err
	}
	d.fixedTips = !slices.ContainsFunc(cfg.Payers, func(p *bind.TransactOpts) bool {
		return p.GasPrice == nil && p.GasTipCap == nil
	})
	if cfg.TrustRelayerDeadline {
		d.pool.TrustRelayerDeadline()
	}
	head, hash, err := d.monitorHead(ctx)
	if err != nil {
		return 0, err
	}
	d.wakes = make([]chan struct{}, len(cfg.Payers))
	d.head.Store(head)
	d.headHash = hash
	initial, cancel := context.WithTimeout(ctx, monitorTimeout)
	defer cancel()
	// Count setup time against the idle refresh period. Any unavailable payer
	// needs a prompt retry, even if the tip has not changed when monitoring starts.
	d.initialRefresh = time.Time{}
	if hash != (common.Hash{}) {
		d.initialRefresh = time.Now()
	}
	for i, status := range d.pool.Reconcile(initial, d.chain, head) {
		if status.State != "ready" {
			d.initialRefresh = time.Time{}
		}
		if d.cfg.OnGas != nil {
			d.cfg.OnGas(i, head, status)
		}
	}
	return head, nil
}
