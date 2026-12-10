package main

import (
	"math/big"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/protocol"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
)

type headRPCStub struct{}

func (headRPCStub) BlockNumber() hexutil.Uint64 { return 100 }

// advancingHeadRPCStub reports block 100 once and block 101 afterwards.
type advancingHeadRPCStub struct{ calls atomic.Int32 }

func (s *advancingHeadRPCStub) BlockNumber() hexutil.Uint64 {
	if s.calls.Add(1) == 1 {
		return 100
	}
	return 101
}

type inactiveMakerRPCStub struct{}

func (inactiveMakerRPCStub) ChainId() hexutil.Uint64 { return 56 }

func (inactiveMakerRPCStub) GetBlockByNumber(string, bool) *types.Header {
	return &types.Header{Number: big.NewInt(100), Difficulty: big.NewInt(1)}
}

func (inactiveMakerRPCStub) Call(map[string]any, string) hexutil.Bytes {
	// An unregistered maker has zero values for all three makerConfigs fields.
	return make(hexutil.Bytes, 3*32)
}

func newMakerRPC(t *testing.T, service any) *ethclient.Client {
	t.Helper()
	server := rpc.NewServer()
	t.Cleanup(server.Stop)
	if err := server.RegisterName("eth", service); err != nil {
		t.Fatal(err)
	}
	client := ethclient.NewClient(rpc.DialInProc(server))
	t.Cleanup(client.Close)
	return client
}

func TestLoadStateRejectsInactiveMaker(t *testing.T) {
	client := newMakerRPC(t, inactiveMakerRPCStub{})
	contract, err := protocol.NewClient(t.Context(), client, protocol.Config{ChainID: 56, Proxy: common.HexToAddress("0x1")})
	if err != nil {
		t.Fatal(err)
	}
	address := common.HexToAddress("0x2").Hex()
	_, err = loadState(t.Context(), client, contract, config{Maker: address})
	if err == nil || !strings.Contains(err.Error(), address) || !strings.Contains(err.Error(), "inactive") {
		t.Fatalf("expected an inactive maker error identifying %s, got %v", address, err)
	}
}

func TestPrepareNextQuoteWithOnlyBlockNumber(t *testing.T) {
	client := newMakerRPC(t, headRPCStub{})
	path := filepath.Join(t.TempDir(), "config.json")
	params, err := prepareNextQuote(t.Context(), client, chainState{}, localSigner{}, &config{}, path, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	if params.SignedBlock != 100 {
		t.Fatalf("signed block = %d, want 100", params.SignedBlock)
	}
}

func TestPrepareNextQuoteWaitsForBlockAfterLifecycleCutoff(t *testing.T) {
	stub := &advancingHeadRPCStub{}
	client := newMakerRPC(t, stub)
	path := filepath.Join(t.TempDir(), "config.json")
	// The maker was enabled in block 100, which is still the head on the first read.
	params, err := prepareNextQuote(t.Context(), client, chainState{StateChangedBlock: 100}, localSigner{}, &config{}, path, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	if params.SignedBlock != 101 || stub.calls.Load() != 2 {
		t.Fatalf("signed block = %d after %d head reads, want 101 after 2", params.SignedBlock, stub.calls.Load())
	}
}
