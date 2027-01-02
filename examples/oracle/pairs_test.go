package main

import (
	"bytes"
	"errors"
	"math/big"
	"strings"
	"testing"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/maker"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/protocol"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
)

var (
	testProxy = common.HexToAddress("0x1")
	testBase  = common.HexToAddress("0xb")
	testQuote = common.HexToAddress("0xc")
)

// chainStub answers the calls of pairParams for pair 7: base has 18 decimals,
// and quote has 6 unless quoteDecimals holds another answer.
type chainStub struct{ quoteDecimals hexutil.Bytes }

func (chainStub) ChainId() hexutil.Uint64 { return 56 }

func (s chainStub) Call(call struct {
	To    common.Address `json:"to"`
	Input hexutil.Bytes  `json:"input"`
}, _ string,
) (hexutil.Bytes, error) {
	word := func(v int64) []byte { return common.LeftPadBytes(big.NewInt(v).Bytes(), 32) }
	selector := func(signature string) []byte { return crypto.Keccak256([]byte(signature))[:4] }
	switch {
	case call.To == testProxy && bytes.Equal(call.Input, append(selector("pairConfigs(uint32)"), word(7)...)):
		// baseToken, quoteToken, priceTickSize, lotSize, active, feeToken, feeRate.
		return bytes.Join([][]byte{
			common.LeftPadBytes(testBase.Bytes(), 32), common.LeftPadBytes(testQuote.Bytes(), 32),
			word(10_000), word(1_000_000), word(1), word(0), word(0),
		}, nil), nil
	case call.To == testBase && bytes.Equal(call.Input, selector("decimals()")):
		return word(18), nil
	case call.To == testQuote && bytes.Equal(call.Input, selector("decimals()")):
		if s.quoteDecimals != nil {
			return s.quoteDecimals, nil
		}
		return word(6), nil
	}
	return nil, errors.New("unexpected call")
}

func dialStub(t *testing.T, stub chainStub) (*ethclient.Client, *protocol.Client) {
	t.Helper()
	server := rpc.NewServer()
	t.Cleanup(server.Stop)
	if err := server.RegisterName("eth", stub); err != nil {
		t.Fatal(err)
	}
	eth := ethclient.NewClient(rpc.DialInProc(server))
	t.Cleanup(eth.Close)
	client, err := protocol.NewClient(t.Context(), eth, protocol.Config{ChainID: 56, Proxy: testProxy})
	if err != nil {
		t.Fatal(err)
	}
	return eth, client
}

func TestPairParamsComeFromTheChain(t *testing.T) {
	eth, client := dialStub(t, chainStub{})
	pairs, err := pairParams(t.Context(), eth, client, []uint32{7})
	if err != nil {
		t.Fatal(err)
	}
	got, want := pairs[7], maker.PairParams{
		PairID: 7, BaseToken: testBase, QuoteToken: testQuote, BaseDecimals: 18, QuoteDecimals: 6,
		PriceTickSize: big.NewInt(10_000), LotSize: big.NewInt(1_000_000),
	}
	if len(pairs) != 1 || got.PairID != want.PairID || got.BaseToken != want.BaseToken || got.QuoteToken != want.QuoteToken ||
		got.BaseDecimals != want.BaseDecimals || got.QuoteDecimals != want.QuoteDecimals ||
		got.PriceTickSize.Cmp(want.PriceTickSize) != 0 || got.LotSize.Cmp(want.LotSize) != 0 {
		t.Fatalf("pair parameters = %+v, want %+v", pairs, want)
	}

	// An unregistered pair and a token without decimals() are errors.
	if _, err := pairParams(t.Context(), eth, client, []uint32{8}); err == nil || !strings.Contains(err.Error(), "pair 8") {
		t.Fatalf("unregistered pair: %v", err)
	}
	for name, answer := range map[string]hexutil.Bytes{
		"no code":   {},
		"too large": common.LeftPadBytes([]byte{1, 0}, 32),
	} {
		eth, client := dialStub(t, chainStub{quoteDecimals: answer})
		if _, err := pairParams(t.Context(), eth, client, []uint32{7}); err == nil || !strings.Contains(err.Error(), testQuote.Hex()) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestExampleConfigurationLoads(t *testing.T) {
	cfg, err := readConfig("config.example.json")
	if err == nil {
		t.Fatal("placeholder addresses accepted")
	}
	// The file must at least decode: unknown fields are rejected before the
	// addresses are checked.
	if strings.Contains(err.Error(), "decode configuration") {
		t.Fatal(err)
	}
	if prices := cfg.prices(); len(prices) != 1 || prices[1] != "600.5" {
		t.Fatalf("prices = %v", prices)
	}
}
