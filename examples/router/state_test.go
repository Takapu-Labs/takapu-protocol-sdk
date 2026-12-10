package main

import (
	"testing"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/listing"
	"github.com/ethereum/go-ethereum/common"
)

func TestQuoteConfigFromListing(t *testing.T) {
	pair := listing.Pair{
		PairID: 7, Active: true,
		BaseToken: common.HexToAddress("0x1"), QuoteToken: common.HexToAddress("0x2"),
		BaseDecimals: 18, QuoteDecimals: 6, PriceTickSize: "10000", LotSize: "30",
	}
	for _, tc := range []struct {
		name     string
		tax      *listing.Tax
		feeToken common.Address
		feeRate  uint32
	}{
		{name: "missing tax"},
		{name: "zero rate", tax: &listing.Tax{Token: pair.BaseToken}},
		{name: "active tax", tax: &listing.Tax{Token: pair.QuoteToken, RatePPM: 1000}, feeToken: pair.QuoteToken, feeRate: 1000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pair.Tax = tc.tax
			cfg, err := quoteConfig(pair)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Pair.PairID != pair.PairID || cfg.Pair.BaseDecimals != 18 || cfg.Pair.QuoteDecimals != 6 ||
				cfg.Pair.LotSize.String() != "30" || cfg.Pair.PriceTickSize.String() != "10000" ||
				cfg.FeeToken != tc.feeToken || cfg.FeeRatePPM != tc.feeRate {
				t.Fatalf("wrong quote configuration: %+v", cfg)
			}
		})
	}
	pair.Active = false
	if _, err := quoteConfig(pair); err == nil {
		t.Fatal("inactive pair accepted")
	}
}
