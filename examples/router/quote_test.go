package main

import (
	"fmt"
	"math/big"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/frame"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/router"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
)

func TestShowSwapUsesFreshFrame(t *testing.T) {
	cfg, update, pair := quoteFixture(t)
	logged, err := captureShowSwap(t, cfg, []router.FrameUpdate{update}, pair)
	if err != nil {
		t.Fatal(err)
	}
	amounts := "amount_in_cap=1000 amount_out=1000 min_amount_out=990"
	if !strings.Contains(logged, amounts) {
		t.Fatalf("missing expected amounts %q in log:\n%s", amounts, logged)
	}
	selector := crypto.Keccak256([]byte("swap(uint32,bool,uint256,uint256,address,address,((bytes32,bytes32,bytes32),address,bytes)[])"))[:4]
	calldata := fmt.Sprintf("[calldata] chain=1 to=%s data=0x%x", cfg.Swap.Protocol, selector)
	if !strings.Contains(logged, calldata) {
		t.Fatalf("missing swap calldata in log:\n%s", logged)
	}
}

func TestShowSwapUsesReadablePricesAndPairMetadata(t *testing.T) {
	cfg, update, pair := quoteFixture(t)
	for _, test := range []struct {
		name                  string
		edit                  func(*router.QuoteConfig)
		amountOut, minimumOut int64
	}{
		{"tick scale is already decoded", func(p *router.QuoteConfig) { p.Pair.PriceTickSize = big.NewInt(2_000_000_000_000_000_000) }, 1000, 990},
		{"base decimals", func(p *router.QuoteConfig) { p.Pair.BaseDecimals = 2 }, 10, 9},
		{"quote decimals", func(p *router.QuoteConfig) { p.Pair.QuoteDecimals = 2 }, 100000, 99000},
		{"fractional lot fill", func(p *router.QuoteConfig) { p.Pair.LotSize = big.NewInt(3) }, 1000, 990},
		{"input pair fee", func(p *router.QuoteConfig) { p.FeeToken, p.FeeRatePPM = p.Pair.BaseToken, 100_000 }, 909, 899},
		{"output pair fee", func(p *router.QuoteConfig) { p.FeeToken, p.FeeRatePPM = p.Pair.QuoteToken, 100_000 }, 900, 891},
		{"zero pair fee", func(p *router.QuoteConfig) { p.FeeToken, p.FeeRatePPM = common.Address{}, 0 }, 1000, 990},
	} {
		t.Run(test.name, func(t *testing.T) {
			fetched := pair
			test.edit(&fetched)
			logged, err := captureShowSwap(t, cfg, []router.FrameUpdate{update}, fetched)
			if err != nil {
				t.Fatal(err)
			}
			amounts := fmt.Sprintf("amount_in_cap=1000 amount_out=%d min_amount_out=%d", test.amountOut, test.minimumOut)
			if !strings.Contains(logged, amounts) {
				t.Fatalf("missing amounts from fetched pair %q in log:\n%s", amounts, logged)
			}
		})
	}
}

func TestShowSwapRejectsExpiredOrMismatchedPair(t *testing.T) {
	for _, name := range []string{"expired", "token mismatch"} {
		t.Run(name, func(t *testing.T) {
			cfg, update, pair := quoteFixture(t)
			if name == "expired" {
				update.Frame.UpdatedAt -= 4
			} else {
				pair.Pair.BaseToken = common.HexToAddress(cfg.Swap.Recipient)
			}
			logged, err := captureShowSwap(t, cfg, []router.FrameUpdate{update}, pair)
			if err == nil || strings.Contains(logged, "[calldata]") {
				t.Fatalf("invalid pair produced calldata: err=%v log=%s", err, logged)
			}
		})
	}
}

func TestShowSwapUsesTheBestCachedBook(t *testing.T) {
	cfg, update, pair := quoteFixture(t)
	cfg.Swap.Maker = ""
	spec := fixtureSpec()
	spec.Maker = common.HexToAddress("0x4444444444444444444444444444444444444444")
	spec.BaseTick++ // A higher bid: selling base returns more quote.
	better := signedUpdate(t, spec)
	stale := signedUpdate(t, spec)
	stale.Key.Maker = common.HexToAddress("0x5555555555555555555555555555555555555555")
	stale.Frame.UpdatedAt -= 4

	for _, books := range [][]router.FrameUpdate{{update, better, stale}, {stale, better, update}} {
		logged, err := captureShowSwap(t, cfg, books, pair)
		if err != nil {
			t.Fatal(err)
		}
		amounts := fmt.Sprintf("maker=%s books=3 amount_in_cap=1000 amount_out=2000 min_amount_out=1980", spec.Maker.Hex())
		if !strings.Contains(logged, amounts) {
			t.Fatalf("missing best book %q in log:\n%s", amounts, logged)
		}
		if !strings.Contains(logged, strings.ToLower(spec.Maker.Hex()[2:])) {
			t.Fatalf("calldata does not carry the best Maker:\n%s", logged)
		}
	}
	for name, books := range map[string][]router.FrameUpdate{"empty cache": nil, "only stale books": {stale}} {
		logged, err := captureShowSwap(t, cfg, books, pair)
		if err == nil || strings.Contains(logged, "[calldata]") {
			t.Fatalf("%s produced calldata: err=%v log=%s", name, err, logged)
		}
	}
}

func TestSwapMakerIsOptional(t *testing.T) {
	cfg, _, _ := quoteFixture(t)
	if err := cfg.Swap.validate(); err != nil {
		t.Fatal(err)
	}
	cfg.Swap.Maker = ""
	if err := cfg.Swap.validate(); err != nil {
		t.Fatalf("a request without a maker must be valid: %v", err)
	}
	cfg.Swap.Maker = "not-an-address"
	if err := cfg.Swap.validate(); err == nil {
		t.Fatal("invalid maker accepted")
	}
}

func captureShowSwap(t *testing.T, cfg config, books []router.FrameUpdate, pair router.QuoteConfig) (string, error) {
	t.Helper()
	// showSwap logs to stderr; all callers intentionally run serially.
	output, err := os.CreateTemp(t.TempDir(), "quote-log")
	if err != nil {
		t.Fatal(err)
	}
	original := os.Stderr
	os.Stderr = output
	defer func() {
		os.Stderr = original
		_ = output.Close()
	}()
	quoteErr := cfg.showSwap(books, pair)
	logged, err := os.ReadFile(output.Name())
	if err != nil {
		t.Fatal(err)
	}
	return string(logged), quoteErr
}

func fixtureSpec() frame.FrameSpec {
	return frame.FrameSpec{
		ChainID:  1,
		Protocol: common.HexToAddress("0x1111111111111111111111111111111111111111"),
		Maker:    common.HexToAddress("0x2222222222222222222222222222222222222222"),
		Pair: frame.PairParams{
			PairID:        7,
			BaseToken:     common.HexToAddress("0x0000000000000000000000000000000000000001"),
			QuoteToken:    common.HexToAddress("0x0000000000000000000000000000000000000002"),
			PriceTickSize: big.NewInt(1_000_000_000_000_000_000), LotSize: big.NewInt(1),
		},
		BaseTick:    2,
		Bids:        []frame.Level{{Offset: 1, QtyLots: 1000}},
		Asks:        []frame.Level{{Offset: 1, QtyLots: 1000}},
		SignedBlock: 101, UpdatedAt: uint32(time.Now().Unix()), MajorVersion: 1, CodecVersion: frame.CodecVersion,
	}
}

func signedUpdate(t *testing.T, spec frame.FrameSpec) router.FrameUpdate {
	t.Helper()
	prepared, err := frame.Prepare(spec)
	if err != nil {
		t.Fatal(err)
	}
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	payload := prepared.SigningPayload()
	signature, err := crypto.Sign(payload.Digest[:], key)
	if err != nil {
		t.Fatal(err)
	}
	value, err := prepared.AttachSignature(signature, crypto.PubkeyToAddress(key.PublicKey))
	if err != nil {
		t.Fatal(err)
	}
	return router.FrameUpdate{
		Key:   router.FrameKey{ChainID: spec.ChainID, PairID: spec.Pair.PairID, Maker: spec.Maker},
		Frame: value, Generation: 1, SubscriptionRevision: 1,
	}
}

func quoteFixture(t *testing.T) (config, router.FrameUpdate, router.QuoteConfig) {
	t.Helper()
	spec := fixtureSpec()
	cfg := config{Swap: &swapConfig{
		ChainID: spec.ChainID, PairID: spec.Pair.PairID, Maker: spec.Maker.Hex(), Protocol: spec.Protocol.Hex(),
		Recipient: "0x3333333333333333333333333333333333333333",
		TokenIn:   spec.Pair.BaseToken.Hex(), TokenOut: spec.Pair.QuoteToken.Hex(),
		AmountIn: "1000", SlippageBPS: 100,
	}}
	return cfg, signedUpdate(t, spec), router.QuoteConfig{Pair: spec.Pair}
}
