package contract

import (
	"bytes"
	"context"
	"errors"
	"math/big"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/internal/execution"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/quote"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/accounts/abi/bind/v2"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
)

// Independent cast abi-encode / keccak vectors for (seq, pairIds, locations).
var onePairHash = common.HexToHash("0x65db870a93fccc07c15e181cc93ebdfefec0575072a07134a5f515db5781cb4f")

type priceState struct {
	methods                  abi.ABI
	protocol, oracle, signer common.Address
	seq                      int64
	ids                      []uint32
	locations                []uint16
	hash                     common.Hash
	send                     func(common.Hash) error
	receipt                  func(common.Hash) *types.Receipt
}

func newPriceState(methods abi.ABI, signer common.Address) *priceState {
	return &priceState{
		methods: methods, protocol: common.Address{1}, oracle: common.Address{2}, signer: signer,
		seq: 1, ids: []uint32{1}, locations: []uint16{1}, hash: onePairHash,
	}
}

func (m *priceState) Call(args struct{ Input hexutil.Bytes }, _ string) (hexutil.Bytes, error) {
	method, err := m.methods.MethodById(args.Input)
	if err != nil {
		return nil, err
	}
	switch method.Name {
	case "oracle":
		return method.Outputs.Pack(m.oracle)
	case "protocol":
		return method.Outputs.Pack(m.protocol)
	case "makerConfigs":
		return method.Outputs.Pack(uint32(10), true, false, true)
	case "frameSigner":
		return method.Outputs.Pack(m.signer)
	case "getPairMapHash":
		return method.Outputs.Pack(m.hash)
	case "getPairMap":
		return method.Outputs.Pack(m.ids, m.locations)
	case "seq":
		return method.Outputs.Pack(big.NewInt(m.seq))
	default:
		return nil, errors.New("unexpected call")
	}
}

func (m *priceState) SendRawTransaction(raw hexutil.Bytes) (common.Hash, error) {
	if m.send == nil {
		return common.Hash{}, errors.New("unexpected broadcast")
	}
	hash := crypto.Keccak256Hash(raw)
	return hash, m.send(hash)
}

func (m *priceState) GetTransactionReceipt(hash common.Hash) *types.Receipt {
	if m.receipt == nil {
		return nil
	}
	return m.receipt(hash)
}

func TestMapChangedAfterPlanning(t *testing.T) {
	for _, staleHash := range []bool{false, true} {
		// A concurrent writer added pair 3. The hash getter may still
		// return the old generation while seq and the map have advanced.
		c, _, _, state := newPriceClient(t)
		state.seq, state.ids, state.locations = 2, []uint32{1, 3}, []uint16{1, 2}
		if !staleHash {
			state.hash = common.HexToHash("0xd5326e5107f9025f81849ef94bfd5d9f7e9a190145f326f0605a7a06b7211b97")
		}
		_, err := c.VerifyMap(t.Context(), onePairHash, quote.Layout{0: {1, 2}}, &bind.TransactOpts{})
		if !errors.Is(err, errMapChanged) {
			t.Fatalf("staleHash=%v err=%v", staleHash, err)
		}
	}
}

func TestPairMapSnapshotRejectsMixedReads(t *testing.T) {
	c, _, _, state := newPriceClient(t)
	// The getter reports generation 1. Neither a newer sequence nor a
	// different location list belongs to this hash.
	state.seq = 2
	if _, err := c.PairMapSnapshot(t.Context()); !errors.Is(err, errMapChanged) {
		t.Fatal("accepted mixed sequences", err)
	}
	state.seq, state.locations = 1, []uint16{257}
	if _, err := c.PairMapSnapshot(t.Context()); !errors.Is(err, errMapChanged) {
		t.Fatal("accepted mixed locations", err)
	}
}

func TestVerifyMapPreservesStorageOrder(t *testing.T) {
	c, _, _, state := newPriceClient(t)
	state.ids, state.locations = []uint32{2, 1}, []uint16{2, 1}
	state.hash = common.HexToHash("0x8af5d449ee17e0a89a55c33ad32f4a61f34f9b6d29f0e0029b2ed22d862b5b09")
	snapshot, err := c.PairMapSnapshot(t.Context())
	if err != nil || snapshot.Hash != state.hash || snapshot.IDs[0] != 2 || snapshot.Locations[0] != 2 {
		t.Fatal(snapshot, err)
	}
	for _, payer := range []*bind.TransactOpts{nil, {}} {
		got, err := c.VerifyMap(t.Context(), state.hash, quote.Layout{0: {1, 2}}, payer)
		if err != nil || got != state.hash {
			t.Fatalf("unchanged map: %s, %v", got, err)
		}
	}
	if _, err := c.VerifyMap(t.Context(), state.hash, quote.Layout{0: {2, 1}}, nil); err == nil {
		t.Fatal("actual position change ignored")
	}
}

func TestSigningChecksLiveBindingAndLifecycle(t *testing.T) {
	methods, err := abi.JSON(strings.NewReader(oracleMethods))
	if err != nil {
		t.Fatal(err)
	}
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	signer := vectorSigner{key}
	protocol, target := common.Address{1}, common.Address{2}
	for _, link := range []string{"live", "oracle", "protocol", "frameSigner"} {
		t.Run(link, func(t *testing.T) {
			state := newPriceState(methods, signer.Address())
			switch link {
			case "oracle":
				state.oracle = common.Address{}
			case "frameSigner":
				state.signer = common.Address{27}
			case "protocol":
				state.protocol = common.Address{4}
			}
			srv := rpc.NewServer()
			defer srv.Stop()
			if err := srv.RegisterName("eth", state); err != nil {
				t.Fatal(err)
			}
			c := Client{chain: ethclient.NewClient(rpc.DialInProc(srv)), abi: methods, protocol: protocol, oracle: target, signer: signer, expectedSigner: signer.Address()}
			defer c.chain.Close()
			layout := quote.Layout{0: {1, 2}}
			for _, h := range []uint32{9, 10, 11} {
				word, err := layout.Pack(0, h, map[uint32]uint32{1: 100, 2: 200})
				if err != nil {
					t.Fatal(err)
				}
				prepared, err := c.PrepareUpdate(t.Context(), onePairHash, word)
				if want := link == "live" && h > 10; (err == nil) != want || (prepared != nil) != want {
					t.Errorf("binding=%s block=%d signed=%t error=%v", link, h, prepared != nil, err)
				}
			}
			if link != "live" {
				_, err := c.VerifyMap(t.Context(), onePairHash, layout, &bind.TransactOpts{NoSend: true})
				if err == nil || !strings.Contains(err.Error(), "oracle binding mismatch") {
					t.Errorf("prepared stale map: %v", err)
				}
			}
		})
	}
}

// A KMS can still report its configured address during key rotation.
type wrongRemoteKey struct{ vectorSigner }

func (wrongRemoteKey) Address() common.Address { return common.Address{27} }

func TestOracleRejectsWrongRemoteKey(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	signer := wrongRemoteKey{vectorSigner{key}}
	c := Client{signer: signer, expectedSigner: signer.Address(), chainID: 31337, maker: common.Address{1}, oracle: common.Address{2}}
	word, err := (quote.Layout{0: {1}}).Pack(0, 20, map[uint32]uint32{1: 100})
	if err != nil {
		t.Fatal(err)
	}
	if sig, err := c.signPrice(t.Context(), onePairHash, word); err == nil || sig != nil || err.Error() != "oracle: recovered signer does not match expected signer" {
		t.Fatal("unexpected result for a different key", err)
	}
}

func TestPreparedUpdateRequiresPayer(t *testing.T) {
	u := new(PreparedUpdate)
	if _, err := u.Sign(t.Context(), nil, 0); err == nil {
		t.Fatal("missing payer accepted")
	}
}

func TestUnconfiguredClient(t *testing.T) {
	if _, err := NewClient(t.Context(), nil, 31337, common.Address{1}, common.Address{2}, nil); err == nil {
		t.Fatal("missing chain and signer accepted")
	}
}

func (priceState) ChainId() hexutil.Uint64 { return 31337 }

func (priceState) GetTransactionCount(common.Address, string) hexutil.Uint64 { return 7 }

func newPriceClient(t *testing.T) (*Client, *vectorSigner, *big.Int, *priceState) {
	t.Helper()
	methods, err := abi.JSON(strings.NewReader(oracleMethods))
	if err != nil {
		t.Fatal(err)
	}
	initial, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	signer := &vectorSigner{initial}
	state := newPriceState(methods, signer.Address())
	srv := rpc.NewServer()
	t.Cleanup(srv.Stop)
	if err := srv.RegisterName("eth", state); err != nil {
		t.Fatal(err)
	}
	chain := ethclient.NewClient(rpc.DialInProc(srv))
	t.Cleanup(chain.Close)
	c, err := NewClient(t.Context(), chain, 31337, state.protocol, common.Address{3}, signer)
	if err != nil {
		t.Fatal(err)
	}
	word, err := (quote.Layout{0: {1}}).Pack(0, 20, map[uint32]uint32{1: 100})
	if err != nil {
		t.Fatal(err)
	}
	return c, signer, word, state
}

func TestSignUpdateUsesConfirmedNonceWithoutBroadcast(t *testing.T) {
	c, _, word, _ := newPriceClient(t)
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	id := big.NewInt(31337)
	payer := bind.NewKeyedTransactor(key, id)
	payer.GasLimit, payer.GasPrice = 150000, big.NewInt(2)
	if tx, err := c.SignUpdate(t.Context(), common.Hash{8}, word, payer); err == nil || tx != nil {
		t.Fatal("signed an update for an obsolete map")
	}
	// This RPC server rejects broadcasts. Both calls must succeed without
	// submitting, and replacement must reuse the confirmed payer nonce.
	method := c.abi.Methods["updatePrices"]
	replacement, err := (quote.Layout{0: {1}}).Pack(0, 20, map[uint32]uint32{1: 101})
	if err != nil {
		t.Fatal(err)
	}
	for _, word := range []*big.Int{word, replacement} {
		tx, err := c.SignUpdate(t.Context(), onePairHash, word, payer)
		if err != nil {
			t.Fatal(err)
		}
		from, err := types.Sender(types.LatestSignerForChainID(id), tx)
		if err != nil || from != payer.From || tx.Nonce() != 7 || tx.To() == nil || *tx.To() != c.Address() || !bytes.HasPrefix(tx.Data(), method.ID) {
			t.Fatalf("wrong signed transaction %s from %s nonce %d: %v", tx.Hash(), from, tx.Nonce(), err)
		}
		args, err := method.Inputs.Unpack(tx.Data()[4:])
		if err != nil {
			t.Fatal(err)
		}
		words := args[1].([]*big.Int)
		if args[0] != c.maker || len(words) != 1 || words[0].Cmp(word) != 0 || len(args[2].([]byte)) != 65 {
			t.Fatalf("unexpected updatePrices payload for word %s", word)
		}
	}
	if payer.NoSend || payer.Nonce != nil {
		t.Fatal("signing mutated caller's transaction options")
	}
}

func TestRemoteSignerChangesBetweenPreflightAndSignature(t *testing.T) {
	c, signer, word, _ := newPriceClient(t)
	next, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := c.PrepareLatestUpdate(t.Context(), onePairHash, func() *big.Int {
		// The service rotates both its reported address and its active key
		// after we have checked the authorized on-chain signer.
		signer.key = next
		return word
	})
	if err == nil || prepared != nil {
		t.Fatal("accepted a new key after validating the old signer")
	}
}

func TestOraclePayerGuards(t *testing.T) {
	c, _, word, state := newPriceClient(t)
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	payer := bind.NewKeyedTransactor(key, big.NewInt(31337))
	payer.GasLimit, payer.GasPrice = 150000, big.NewInt(2)
	state.send = func(common.Hash) error {
		t.Error("invalid payer transaction broadcast")
		return errors.New("unexpected broadcast")
	}
	other, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	wrong := bind.NewKeyedTransactor(other, big.NewInt(31337))
	for name, sign := range map[string]bind.SignerFn{
		"wrong sender": func(_ common.Address, tx *types.Transaction) (*types.Transaction, error) {
			return wrong.Signer(wrong.From, tx)
		},
		"wrong chain":     bind.NewKeyedTransactor(key, big.NewInt(56)).Signer,
		"nil transaction": func(common.Address, *types.Transaction) (*types.Transaction, error) { return nil, nil },
		"changed call": func(from common.Address, tx *types.Transaction) (*types.Transaction, error) {
			return payer.Signer(from, types.NewTx(&types.LegacyTx{To: &from, Nonce: tx.Nonce(), Gas: tx.Gas(), GasPrice: tx.GasPrice()}))
		},
	} {
		t.Run(name, func(t *testing.T) {
			bad := *payer
			calls := 0
			bad.Signer = func(from common.Address, tx *types.Transaction) (*types.Transaction, error) {
				calls++
				return sign(from, tx)
			}
			if tx, err := c.SignUpdate(t.Context(), onePairHash, word, &bad); err == nil || tx != nil {
				t.Fatalf("invalid price tx=%v err=%v", tx, err)
			}
			if _, err := c.VerifyMap(t.Context(), onePairHash, quote.Layout{0: {1, 2}}, &bad); err == nil {
				t.Fatal("accepted invalid map transaction")
			}
			if calls != 2 {
				t.Fatalf("expected both signer callbacks, got %d", calls)
			}
		})
	}
}

func TestMapTransactionOutcome(t *testing.T) {
	for _, stage := range []string{"broadcast", "wait", "reverted", "readback", "confirmed"} {
		t.Run(stage, func(t *testing.T) {
			c, _, _, state := newPriceClient(t)
			state.seq, state.ids, state.locations, state.hash = 0, nil, nil, common.Hash{}
			key, err := crypto.GenerateKey()
			if err != nil {
				t.Fatal(err)
			}
			payer := bind.NewKeyedTransactor(key, big.NewInt(31337))
			payer.GasLimit, payer.GasPrice = 150000, big.NewInt(2)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			sent := make(chan common.Hash, 2)
			state.send = func(hash common.Hash) error {
				sent <- hash
				if stage == "broadcast" {
					return errors.New("lost response")
				}
				return nil
			}
			state.receipt = func(hash common.Hash) *types.Receipt {
				if stage == "wait" {
					cancel()
					return nil
				}
				rc := &types.Receipt{TxHash: hash, Status: types.ReceiptStatusSuccessful, Logs: []*types.Log{}, BlockNumber: big.NewInt(21)}
				if stage == "reverted" {
					rc.Status = types.ReceiptStatusFailed
				}
				if stage == "confirmed" {
					state.hash = onePairHash
				}
				return rc
			}
			got, err := c.VerifyMap(ctx, common.Hash{}, quote.Layout{0: {1}}, payer)
			if len(sent) != 1 {
				t.Fatalf("expected one broadcast, got %d: %v", len(sent), err)
			}
			if stage == "confirmed" {
				if err != nil || got != onePairHash {
					t.Fatal(got, err)
				}
				return
			}
			var failure *MapTransactionError
			if got != (common.Hash{}) || !errors.As(err, &failure) || failure.TxHash != <-sent {
				t.Fatalf("missing transaction identity: hash=%s err=%v", got, err)
			}
			switch stage {
			case "wait":
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			case "readback":
				if !errors.Is(err, errMapChanged) {
					t.Fatal(err)
				}
			case "broadcast", "reverted":
				want := map[string]string{"broadcast": "lost response", "reverted": "setPairMap reverted"}
				if !strings.Contains(err.Error(), want[stage]) {
					t.Fatal(err)
				}
			}
		})
	}
}

// Hold all five live checks in flight while the first Slot is cancelled.
type delayedChecks struct {
	*priceState
	calls, pinned atomic.Int32
}

func (r *delayedChecks) Call(args struct{ Input hexutil.Bytes }, tag string) (hexutil.Bytes, error) {
	r.calls.Add(1)
	if tag == "0xd" {
		r.pinned.Add(1)
	}
	time.Sleep(35 * time.Millisecond)
	if tag == "0xe" {
		return nil, errors.New("pending index")
	}
	return r.priceState.Call(args, tag)
}

func TestConcurrentAuthorizationIsolation(t *testing.T) {
	methods, err := abi.JSON(strings.NewReader(oracleMethods))
	if err != nil {
		t.Fatal(err)
	}
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	signer := vectorSigner{key}
	synctest.Test(t, func(t *testing.T) {
		f := &delayedChecks{priceState: newPriceState(methods, signer.Address())}
		srv := rpc.NewServer()
		defer srv.Stop()
		if err := srv.RegisterName("eth", f); err != nil {
			t.Fatal(err)
		}
		c := &Client{chain: ethclient.NewClient(rpc.DialInProc(srv)), abi: methods, protocol: f.protocol, oracle: f.oracle, signer: signer, expectedSigner: f.signer, checks: new(singleflight.Group)}
		defer c.chain.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 450*time.Millisecond)
		defer cancel()
		leader, stop := context.WithCancel(ctx)
		defer stop()
		later, end := context.WithTimeout(t.Context(), 900*time.Millisecond)
		defer end()
		run := func(ctx context.Context, head uint64, slot uint8, hash common.Hash) <-chan error {
			done := make(chan error, 1)
			go func() {
				u, err := PrepareAtHead(ctx, c, hash, head, func() (*big.Int, error) {
					return (quote.Layout{slot: {1}}).Pack(slot, uint32(head), map[uint32]uint32{1: 100 + uint32(slot)})
				})
				if err == nil && u == nil {
					t.Error("missing signed update")
				}
				done <- err
			}()
			synctest.Wait()
			return done
		}
		one := run(leader, 11, 0, onePairHash)
		two := run(ctx, 11, 1, onePairHash)
		three := run(ctx, 11, 2, onePairHash)
		next := run(ctx, 12, 0, onePairHash)
		window := run(later, 11, 0, onePairHash)
		stale := run(ctx, 11, 0, common.Hash{})
		stop()
		if err := <-one; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		for _, r := range []<-chan error{two, three, next, window} {
			if err := <-r; err != nil {
				t.Fatal(err)
			}
		}
		if err := <-stale; !errors.Is(err, errMapChanged) {
			t.Fatalf("wrong map accepted: %v", err)
		}
		if n := f.calls.Load(); n != 20 {
			t.Fatalf("want four sets of five reads, got %d", n)
		}
		// A preview must request the exact next height, leave the signer idle
		// and share the five live calls with the confirmed slot.
		pre := context.WithValue(ctx, execution.PreviewHeight{}, uint64(13))
		previewDone := make(chan struct{})
		go func() {
			defer close(previewDone)
			update, err := PrepareAtHead(pre, c, onePairHash, 13, func() (*big.Int, error) { return nil, nil })
			if update != nil || err != nil {
				t.Errorf("preview generated a transaction or failed: %v", err)
			}
		}()
		synctest.Wait()
		if err := <-run(ctx, 13, 1, onePairHash); err != nil {
			t.Fatal(err)
		}
		<-previewDone
		if f.pinned.Load() != 5 || f.calls.Load() != 25 {
			t.Fatalf("pinned=%d total=%d", f.pinned.Load(), f.calls.Load())
		}
		// A live caller may join a failed speculative read, but must check the indexed state itself.
		pre = context.WithValue(ctx, execution.PreviewHeight{}, uint64(14))
		failed := make(chan error, 1)
		go func() {
			_, err := PrepareAtHead(pre, c, onePairHash, 14, func() (*big.Int, error) { return nil, nil })
			failed <- err
		}()
		synctest.Wait()
		live := run(ctx, 14, 0, onePairHash)
		other := run(ctx, 14, 1, onePairHash)
		if <-failed == nil {
			t.Fatal("expected speculative failure")
		}
		for _, v := range []<-chan error{live, other} {
			if e := <-v; e != nil {
				t.Fatal(e)
			}
		}
		if f.calls.Load() != 35 {
			t.Fatalf("expected one live refresh, total calls=%d", f.calls.Load())
		}
		// A completed check cannot authorize a subsequent sample, even at the same height.
		synctest.Wait()
		f.signer = common.Address{9}
		if err := <-run(ctx, 11, 1, onePairHash); err == nil {
			t.Fatal("stale signer reused")
		}
	})
}
