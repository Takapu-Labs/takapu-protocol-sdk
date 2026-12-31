package oracle

import (
	"context"
	"crypto/ecdsa"
	"testing"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/maker"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/transport"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
)

type signer struct{ key *ecdsa.PrivateKey }

// Address identifies the configured Frame signer, independent of the gas payer.
func (s signer) Address() common.Address { return crypto.PubkeyToAddress(s.key.PublicKey) }

// SignDigest signs an already hashed payload with the Maker's Frame key.
func (s signer) SignDigest(_ context.Context, h common.Hash) ([]byte, error) {
	return crypto.Sign(h[:], s.key)
}

// testRPC registers only the services exercised by the scenario.
func testRPC(t *testing.T, eth any) *rpc.Server {
	t.Helper()
	srv := rpc.NewServer()
	t.Cleanup(srv.Stop)
	if eth != nil {
		if err := srv.RegisterName("eth", eth); err != nil {
			t.Fatal(err)
		}
	}
	return srv
}

func testChain(t *testing.T, eth any) *ethclient.Client {
	t.Helper()
	srv := testRPC(t, eth)
	chain := ethclient.NewClient(rpc.DialInProc(srv))
	t.Cleanup(chain.Close)
	return chain
}

// Launch with an injected transport. Drive the real Update, Cancel and Close APIs.
func (d *Publisher) startTest(t *testing.T, ctx context.Context, w *maker.Maker, sender oracleSender) {
	t.Helper()
	if w == nil {
		w, _, _ = frameTestClient(t)
	}
	if sender == nil {
		sender = transport.ViaMarketstream(w)
	}
	d.drain = make(chan struct{})
	d.done = make(chan struct{})
	d.launch(ctx, w, sender)
	t.Cleanup(func() { d.Close() })
}
