package contract

import (
	"context"
	"crypto/ecdsa"
	"errors"
	"testing"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/quote"
	"github.com/ethereum/go-ethereum/accounts/abi/bind/v2"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
)

type vectorSigner struct{ key *ecdsa.PrivateKey }

func (v vectorSigner) Address() common.Address { return crypto.PubkeyToAddress(v.key.PublicKey) }
func (v vectorSigner) SignDigest(_ context.Context, digest common.Hash) ([]byte, error) {
	return crypto.Sign(digest[:], v.key)
}

// Constants computed independently with cast abi-encode / keccak and TypedDataEncoder.
func TestOracleReferenceVector(t *testing.T) {
	maker := common.HexToAddress("0x4b4206d69b44a53d5e591b77aa1877744bb7fe18")
	for id, want := range map[uint8]string{0: "0x5931ee8d1f6eb241362c2730a293c01f", 1: "0x9d33562443e95ffe23afa78a3339e5d1", 255: "0x4a720b07843c513c9fd5ec9eceeff4a0"} {
		if got := quote.StreamUUID(31337, maker, id); got != want {
			t.Fatalf("slot %d: got %s", id, got)
		}
	}
	layout := quote.Layout{0: {1, 2}}
	word, err := layout.Pack(0, 103, map[uint32]uint32{1: 3002, 2: 3001})
	if err != nil || common.BigToHash(word).Hex() != "0x000000000000000000000000000000000000000bb9000bba0000006700000000" {
		t.Fatalf("word=%v err=%v", word, err)
	}
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	client := Client{chainID: 31337, maker: maker, signer: vectorSigner{key}, expectedSigner: crypto.PubkeyToAddress(key.PublicKey), oracle: common.HexToAddress("0x10")}
	hash := common.HexToHash("0x83cc886e79a1648063469706bb67338f7c3597ee3bfce3bbdec9e5eed7d53757")
	sig, err := client.signPrice(t.Context(), hash, word)
	if err != nil {
		t.Fatal(err)
	}
	sig[64] -= 27
	digest := common.HexToHash("0x7369147b664f229a23e69b05b3e5120d862e7f55c1dad64cfa977e1ea2ea3d77")
	pub, err := crypto.SigToPub(digest[:], sig)
	if err != nil || !pub.Equal(&key.PublicKey) {
		t.Fatal("wrong PriceBatch signature")
	}
}

type stalledSigningRPC struct{ global bool }

func (r stalledSigningRPC) GetTransactionCount(ctx context.Context, _ common.Address, _ string) (hexutil.Uint64, error) {
	if r.global {
		<-ctx.Done()
		return 0, ctx.Err()
	}
	return 0, nil
}

func (r stalledSigningRPC) EstimateGas(ctx context.Context, _ map[string]any) (hexutil.Uint64, error) {
	<-ctx.Done()
	return 0, ctx.Err()
}

func TestSharedSigningTimeoutDoesNotIsolatePayer(t *testing.T) {
	for _, global := range []bool{true, false} {
		server := rpc.NewServer()
		if err := server.RegisterName("eth", stalledSigningRPC{global}); err != nil {
			t.Fatal(err)
		}
		chain := ethclient.NewClient(rpc.DialInProc(server))
		update := &PreparedUpdate{chain, 31337, common.Address{1}, nil}
		_, err := update.Sign(t.Context(), &bind.TransactOpts{}, 100*time.Millisecond)
		chain.Close()
		server.Stop()
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrPayerRPC) == global {
			t.Fatal(global, err)
		}
	}
}
