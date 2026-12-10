package router

import (
	"errors"
	"math"
	"math/big"
	"testing"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/frame"
	pb "github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/types"
	"github.com/ethereum/go-ethereum/common"
)

func TestQuoteAgeBoundaries(t *testing.T) {
	pair := frame.PairParams{
		PairID: 1, BaseToken: common.HexToAddress("0x1"), QuoteToken: common.HexToAddress("0x2"),
		PriceTickSize: big.NewInt(1), LotSize: big.NewInt(1),
	}
	value := &pb.MarketFrame{
		Pair: &pb.PairKey{
			PairId: pair.PairID, BaseToken: pair.BaseToken.Hex(), QuoteToken: pair.QuoteToken.Hex(),
		},
	}
	for _, tc := range []struct {
		updatedAt uint32
		now       uint64
		want      error
	}{
		{1000, 998, ErrFutureFrame},
		{1000, 999, nil},
		{1000, 1000, nil},
		{1000, 1002, nil},
		{1000, 1003, nil},
		{1000, 1004, ErrExpiredFrame},
		{math.MaxUint32, math.MaxUint32 + 3, nil},
		{math.MaxUint32, math.MaxUint64, ErrExpiredFrame},
	} {
		value.UpdatedAt = tc.updatedAt
		err := validateQuote(value, pair.BaseToken, pair.QuoteToken, pair.LotSize, QuoteConfig{Pair: pair}, tc.now)
		if !errors.Is(err, tc.want) {
			t.Fatalf("updatedAt=%d now=%d: got %v, want %v", tc.updatedAt, tc.now, err, tc.want)
		}
	}
}
