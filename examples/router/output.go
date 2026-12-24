package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/frame"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/router"
	pb "github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/types"
	"github.com/ethereum/go-ethereum/common"
	"google.golang.org/protobuf/proto"
)

func (c config) redact(message string) string {
	if c.APIKey != "" {
		return strings.ReplaceAll(message, c.APIKey, "[redacted]")
	}
	return message
}

func (c config) logf(stage, format string, args ...any) {
	fmt.Fprintf(os.Stderr, "%s [%s] %s\n", time.Now().Format("15:04:05.000"), stage, c.redact(fmt.Sprintf(format, args...)))
}

// The event loop owns this cache. No locks are needed because only that loop
// reads or writes it; a concurrent application would provide its own locking.
type quoteObserver struct {
	latest     map[router.FrameKey]router.FrameUpdate
	seen       map[router.FrameKey][32]byte
	generation uint64
	revision   uint64
}

func (o *quoteObserver) sync(status router.ClientStatus) {
	if status.Phase != router.Connected || status.Generation != o.generation || status.SubscriptionRevision != o.revision {
		clear(o.latest)
		clear(o.seen)
		o.generation, o.revision = status.Generation, status.SubscriptionRevision
	}
}

func (o *quoteObserver) accept(update router.FrameUpdate, status router.ClientStatus, limit int) error {
	o.sync(status)
	if !o.current(status, update) {
		return nil
	}
	if _, exists := o.latest[update.Key]; !exists && len(o.latest) >= limit {
		return fmt.Errorf("application frame cache reached its limit of %d streams", limit)
	}
	o.latest[update.Key] = update
	return nil
}

// observe displays every cached frame that changed since the last call.
func (o *quoteObserver) observe(client *router.Router, cfg config) error {
	o.sync(client.Status())
	quotes := make([]router.FrameUpdate, 0, len(o.latest))
	for _, update := range o.latest {
		quotes = append(quotes, update)
	}
	sort.Slice(quotes, func(i, j int) bool {
		a, b := quotes[i].Key, quotes[j].Key
		if a.ChainID != b.ChainID {
			return a.ChainID < b.ChainID
		}
		if a.PairID != b.PairID {
			return a.PairID < b.PairID
		}
		return a.Maker.Hex() < b.Maker.Hex()
	})
	for _, quote := range quotes {
		// A reconnect or subscription replacement invalidates previously received
		// frames, even if its control event has not reached the application yet.
		if !o.current(client.Status(), quote) {
			continue
		}
		wire, err := proto.Marshal(quote.Frame)
		if err != nil {
			return err
		}
		fingerprint := sha256.Sum256(wire)
		if previous, ok := o.seen[quote.Key]; ok && previous == fingerprint {
			continue
		}
		header := frame.DecodeHeader(frame.CompactFrame{Header: [32]byte(quote.Frame.Frame.Header)})
		// Recheck immediately before emitting the snapshot.
		if !o.current(client.Status(), quote) {
			continue
		}
		o.seen[quote.Key] = fingerprint
		cfg.logf("quote", "chain=%d pair=%d maker=%s version=(%d,%d) age=%ds", quote.Key.ChainID, quote.Key.PairID, quote.Key.Maker.Hex(), header.MajorVersion, header.MinorVersion, time.Now().Unix()-int64(quote.Frame.UpdatedAt))
		cfg.logf("book", "bid=[%s] ask=[%s]; format: price in quote/base × amount in base", book(quote.Frame.Bids), book(quote.Frame.Asks))
	}
	return nil
}

// books returns the cached frames a quote request can use: the current frame
// of every Maker for the requested pair, or only the Maker the request names.
func (o *quoteObserver) books(status router.ClientStatus, s swapConfig) []router.FrameUpdate {
	o.sync(status)
	var books []router.FrameUpdate
	for key, update := range o.latest {
		if key.ChainID != s.ChainID || key.PairID != s.PairID || !o.current(status, update) {
			continue
		}
		if s.Maker != "" && key.Maker != common.HexToAddress(s.Maker) {
			continue
		}
		books = append(books, update)
	}
	sort.Slice(books, func(i, j int) bool { return books[i].Key.Maker.Hex() < books[j].Key.Maker.Hex() })
	return books
}

func (o *quoteObserver) current(status router.ClientStatus, quote router.FrameUpdate) bool {
	return status.Phase == router.Connected &&
		status.Generation == o.generation && status.SubscriptionRevision == o.revision &&
		quote.Generation == status.Generation && quote.SubscriptionRevision == status.SubscriptionRevision
}

func book(values []*pb.PriceLevel) string {
	if len(values) == 0 {
		return "empty"
	}
	items := make([]string, 0, len(values))
	for _, value := range values {
		items = append(items, value.GetPrice()+" × "+value.GetAmount())
	}
	return strings.Join(items, "; ")
}
