package main

import (
	"os"
	"testing"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/router"
	pb "github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/types"
	"github.com/ethereum/go-ethereum/common"
)

func TestExampleConfigSubscribesToEverything(t *testing.T) {
	file, err := os.Open("config.example.json")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	cfg, err := readConfig(file)
	if err != nil {
		t.Fatal(err)
	}
	filters, err := cfg.subscriptionFilters(false)
	if err != nil {
		t.Fatal(err)
	}
	if len(filters) != 1 || filters[0].Pair != nil || filters[0].Maker != "" || filters[0].AllowPairGray || filters[0].AllowMakerGray {
		t.Fatalf("the example must subscribe with one empty filter, got %v", filters)
	}
	if cfg.Swap == nil || cfg.Swap.Maker != "" {
		t.Fatal("the example quote request must name a pair and no maker")
	}
}

func TestQuoteRequestReadsItsPairFromTheCache(t *testing.T) {
	o := quoteObserver{
		latest: make(map[router.FrameKey]router.FrameUpdate),
		seen:   make(map[router.FrameKey][32]byte),
	}
	status := router.ClientStatus{Phase: router.Connected, Generation: 1, SubscriptionRevision: 1}
	makerA, makerB := common.HexToAddress("0xa"), common.HexToAddress("0xb")
	for _, key := range []router.FrameKey{
		{ChainID: 1, PairID: 7, Maker: makerB},
		{ChainID: 1, PairID: 7, Maker: makerA},
		{ChainID: 1, PairID: 8, Maker: makerA},
		{ChainID: 2, PairID: 7, Maker: makerA},
	} {
		update := router.FrameUpdate{Key: key, Frame: &pb.MarketFrame{}, Generation: 1, SubscriptionRevision: 1}
		if err := o.accept(update, status, 10); err != nil {
			t.Fatal(err)
		}
	}
	request := swapConfig{ChainID: 1, PairID: 7}
	books := o.books(status, request)
	if len(books) != 2 || books[0].Key.Maker != makerA || books[1].Key.Maker != makerB {
		t.Fatalf("a request must see every Maker's book for its pair, in a stable order: %+v", books)
	}
	request.Maker = makerB.Hex()
	if books := o.books(status, request); len(books) != 1 || books[0].Key.Maker != makerB {
		t.Fatalf("a named maker must restrict the request: %+v", books)
	}
	request.Maker = ""
	status.Generation++
	if books := o.books(status, request); len(books) != 0 {
		t.Fatalf("a reconnect must leave no book for a request: %+v", books)
	}
}

func TestApplicationCacheOwnershipAndInvalidation(t *testing.T) {
	o := quoteObserver{
		latest: make(map[router.FrameKey]router.FrameUpdate),
		seen:   make(map[router.FrameKey][32]byte),
	}
	status := router.ClientStatus{Phase: router.Connected, Generation: 1, SubscriptionRevision: 1}
	first := router.FrameUpdate{
		Key: router.FrameKey{ChainID: 1, PairID: 7}, Frame: &pb.MarketFrame{UpdatedAt: 10},
		Generation: 1, SubscriptionRevision: 1,
	}
	if err := o.accept(first, status, 1); err != nil {
		t.Fatal(err)
	}
	latest := first
	latest.Frame = &pb.MarketFrame{UpdatedAt: 11}
	if err := o.accept(latest, status, 1); err != nil || o.latest[first.Key].Frame != latest.Frame {
		t.Fatalf("same stream must replace the application snapshot: %v", err)
	}
	other := latest
	other.Key.PairID++
	if err := o.accept(other, status, 1); err == nil {
		t.Fatal("application cache must enforce its own capacity")
	}
	o.seen[first.Key] = [32]byte{1}
	status.SubscriptionRevision++
	if err := o.accept(latest, status, 1); err != nil || len(o.latest) != 0 || len(o.seen) != 0 {
		t.Fatal("subscription change must invalidate old cache and discard an in-flight old frame")
	}
	latest.SubscriptionRevision = status.SubscriptionRevision
	if err := o.accept(latest, status, 1); err != nil || len(o.latest) != 1 {
		t.Fatalf("new revision must be accepted: %v", err)
	}
	status.Phase = router.Reconnecting
	o.sync(status)
	if len(o.latest) != 0 {
		t.Fatal("disconnect must invalidate retained frames before reconnect")
	}
	status.Phase = router.Connected
	status.Generation++
	if err := o.accept(latest, status, 1); err != nil || len(o.latest) != 0 {
		t.Fatal("old-generation frame must not repopulate cache after reconnect")
	}
	latest.Generation = status.Generation
	if err := o.accept(latest, status, 1); err != nil || len(o.latest) != 1 {
		t.Fatalf("new generation must be accepted: %v", err)
	}
	status.Phase = router.Stopped
	o.sync(status)
	if len(o.latest) != 0 {
		t.Fatal("shutdown must invalidate retained frames")
	}
}
