package maker_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/maker"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/accounts"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/protocol"
	pb "github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/types"
	"github.com/ethereum/go-ethereum/accounts/abi/bind/v2"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"
)

const (
	oracleChainID   = 56
	oracleHeadBlock = 500
	oracleNonce     = 5
)

var (
	oracleProxy    = common.HexToAddress("0x1111111111111111111111111111111111111111")
	oracleContract = common.HexToAddress("0x5555555555555555555555555555555555555555")
	oracleMaker    = common.HexToAddress("0x2222222222222222222222222222222222222222")
)

// oracleChain is the "eth" RPC service behind the account pool and the
// protocol client: a chain whose head the test moves, whose accounts all have
// nonce oracleNonce, and whose protocol points at oracleContract.
type oracleChain struct {
	mu     sync.Mutex
	number uint64
	mapSeq int64
	sent   []*types.Transaction
}

func (c *oracleChain) ChainId() *hexutil.Big { return (*hexutil.Big)(big.NewInt(oracleChainID)) }

func (c *oracleChain) GetBlockByNumber(string, bool) map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now().UnixMilli()
	return map[string]any{
		"number": hexutil.Uint64(c.number), "timestamp": hexutil.Uint64(now / 1000), "milliTimestamp": hexutil.Uint64(now),
	}
}

func (c *oracleChain) GetTransactionCount(common.Address, string) hexutil.Uint64 { return oracleNonce }

func (c *oracleChain) GetBalance(common.Address, string) *hexutil.Big {
	return (*hexutil.Big)(big.NewInt(1e18))
}

func (c *oracleChain) Call(args map[string]json.RawMessage, _ string) (hexutil.Bytes, error) {
	var data hexutil.Bytes
	raw := args["input"]
	if raw == nil {
		raw = args["data"]
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return nil, err
	}
	switch {
	case bytes.Equal(data[:4], crypto.Keccak256([]byte("oracle()"))[:4]):
		return common.LeftPadBytes(oracleContract[:], 32), nil
	case bytes.Equal(data[:4], crypto.Keccak256([]byte("seq(address)"))[:4]):
		c.mu.Lock()
		defer c.mu.Unlock()
		return common.LeftPadBytes(big.NewInt(c.mapSeq).Bytes(), 32), nil
	}
	return nil, errors.New("unexpected eth_call")
}

func (c *oracleChain) SendRawTransaction(raw hexutil.Bytes) (common.Hash, error) {
	tx := new(types.Transaction)
	if err := tx.UnmarshalBinary(raw); err != nil {
		return common.Hash{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sent = append(c.sent, tx)
	return tx.Hash(), nil
}

func (c *oracleChain) mine() {
	c.mu.Lock()
	c.number++
	c.mu.Unlock()
}

type oracleFixture struct {
	maker   *maker.Maker
	updates <-chan *pb.OracleUpdate
	pool    *accounts.Pool
	chain   *oracleChain
	rpc     *rpc.Client
	signer  *quoteSigner
	gasKeys []*ecdsa.PrivateKey
	head    uint64
}

// newOracleFixture connects a maker to a server that records oracle updates
// and answers each with an acknowledgement, and starts a pool of gasAccounts
// accounts whose synced head stays at the returned block.
func newOracleFixture(t *testing.T, gasAccounts int) *oracleFixture {
	t.Helper()
	updates := make(chan *pb.OracleUpdate, 16)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		send := func(e *pb.MakerEnvelope) bool {
			data, err := proto.Marshal(e)
			return err == nil && ws.WriteMessage(websocket.BinaryMessage, data) == nil
		}
		if !send(&pb.MakerEnvelope{
			Type:    pb.MakerMessageType_MAKER_MESSAGE_TYPE_CONNECTION_ACK,
			Payload: &pb.MakerEnvelope_ConnectionAck{ConnectionAck: &pb.ConnectionAck{Success: true, Identity: "maker"}},
		}) {
			return
		}
		for {
			_, data, err := ws.ReadMessage()
			if err != nil {
				return
			}
			var env pb.MakerEnvelope
			if err := proto.Unmarshal(data, &env); err != nil {
				t.Errorf("decode envelope: %v", err)
				return
			}
			if env.Type != pb.MakerMessageType_MAKER_MESSAGE_TYPE_ORACLE_UPDATE || env.Timestamp == 0 {
				t.Errorf("unexpected envelope: %v", &env)
				return
			}
			u := env.GetOracleUpdate()
			updates <- u
			ack := &pb.OracleAck{Uuid: u.Uuid, Seq: u.Seq, Timestamp: 1_700_000_000_123}
			if u.Force {
				ack.Error = "force inclusion is not enabled"
			}
			if !send(&pb.MakerEnvelope{
				Type:    pb.MakerMessageType_MAKER_MESSAGE_TYPE_ORACLE_ACK,
				Payload: &pb.MakerEnvelope_OracleAck{OracleAck: ack},
			}) {
				return
			}
		}
	}))
	t.Cleanup(server.Close)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	m, err := maker.Dial(ctx, maker.MakerConfig{Connection: maker.ConnectionConfig{
		URL: "ws" + strings.TrimPrefix(server.URL, "http"), APIKey: "test-key",
		Reconnect: maker.ReconnectConfig{Policy: maker.Disabled},
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })

	f := &oracleFixture{maker: m, updates: updates, chain: &oracleChain{number: oracleHeadBlock - 20}}
	rpcServer := rpc.NewServer()
	if err := rpcServer.RegisterName("eth", f.chain); err != nil {
		t.Fatal(err)
	}
	f.rpc = rpc.DialInProc(rpcServer)
	t.Cleanup(func() { f.rpc.Close(); rpcServer.Stop() })
	// An hour-long block interval keeps the head fresh and the cut-off away for
	// the whole test, so every update targets the block after the synced head.
	cfg := accounts.Config{ValidBlocks: 2, BlockInterval: time.Hour, PollInterval: time.Millisecond}
	for range gasAccounts {
		key, err := crypto.GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		f.gasKeys = append(f.gasKeys, key)
		cfg.Accounts = append(cfg.Accounts, bind.NewKeyedTransactor(key, big.NewInt(oracleChainID)))
	}
	if f.pool, err = accounts.New(cfg); err != nil {
		t.Fatal(err)
	}
	go func() { _ = f.pool.Run(ctx, f.rpc) }()
	deadline := time.Now().Add(10 * time.Second)
	for f.head = 0; f.head != oracleHeadBlock; f.head, _ = f.pool.Head() {
		if time.Now().After(deadline) {
			t.Fatalf("pool stopped at head %d", f.head)
		}
		f.chain.mu.Lock()
		if f.chain.number < oracleHeadBlock {
			f.chain.number++
		}
		f.chain.mu.Unlock()
		time.Sleep(3 * time.Millisecond)
	}
	<-f.pool.Ready()

	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	f.signer = &quoteSigner{key: key}
	return f
}

func (f *oracleFixture) pairMap(t *testing.T, groups ...[]uint8) oracle.PairMap {
	t.Helper()
	m, err := oracle.NewPairMap(oracleChainID, oracleContract, oracleMaker, 3, []oracle.PairLocation{
		{PairID: 7, Slot: 0, Position: 0}, {PairID: 9, Slot: 0, Position: 1}, {PairID: 12, Slot: 2, Position: 7},
	})
	if err != nil {
		t.Fatal(err)
	}
	if m, err = m.WithGroups(groups...); err != nil {
		t.Fatal(err)
	}
	return m
}

// params prices the pairs of slot 0. Pair 7 has 18 base and 6 quote decimals
// and a tick of 0.01, so "100.019" is tick 10001; pair 9 gets no Oracle price.
func (f *oracleFixture) params(t *testing.T) maker.UpdatePricesParams {
	t.Helper()
	pair := func(id uint32) maker.PairParams {
		return maker.PairParams{
			PairID:       id,
			BaseToken:    common.HexToAddress("0x3333333333333333333333333333333333333333"),
			QuoteToken:   common.HexToAddress("0x4444444444444444444444444444444444444444"),
			BaseDecimals: 18, QuoteDecimals: 6,
			PriceTickSize: big.NewInt(10000), LotSize: big.NewInt(1e15),
		}
	}
	return maker.UpdatePricesParams{
		PairMap: f.pairMap(t), Signer: f.signer, Accounts: f.pool,
		Prices:    map[uint32]string{7: "100.019", 9: "0"},
		Pairs:     map[uint32]maker.PairParams{7: pair(7), 9: pair(9), 12: pair(12)},
		GasFeeCap: big.NewInt(3e9), GasTipCap: big.NewInt(1e9),
	}
}

func (f *oracleFixture) next(t *testing.T) *pb.OracleUpdate {
	t.Helper()
	select {
	case u := <-f.updates:
		return u
	case <-time.After(5 * time.Second):
		t.Fatal("no oracle update reached the server")
		return nil
	}
}

// ack returns the next oracle acknowledgement, skipping connection events.
func (f *oracleFixture) ack(t *testing.T) *pb.OracleAck {
	t.Helper()
	for {
		event, err := f.maker.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if event.Kind == maker.OracleAcked {
			return event.OracleAck
		}
	}
}

func (f *oracleFixture) inFlight() int {
	n := 0
	for _, s := range f.pool.Status() {
		if s.InFlight {
			n++
		}
	}
	return n
}

// checkUpdate verifies the wire message of an update against what the SDK
// returned and decodes its transaction into slot words.
func (f *oracleFixture) checkUpdate(t *testing.T, got *pb.OracleUpdate, want maker.PriceUpdate, params maker.UpdatePricesParams, gas uint64) []*big.Int {
	t.Helper()
	if got.ChainId != oracleChainID || !bytes.Equal(got.Uuid, want.UUID[:]) || got.Seq != want.Seq ||
		got.MaxBlockNumber != want.MaxBlockNumber || got.Force != params.Force {
		t.Fatalf("wire update = %v, returned %+v", got, want)
	}
	tx := new(types.Transaction)
	if err := tx.UnmarshalBinary(got.Tx); err != nil {
		t.Fatal(err)
	}
	sender, err := types.Sender(types.LatestSignerForChainID(big.NewInt(oracleChainID)), tx)
	if err != nil {
		t.Fatal(err)
	}
	if tx.Type() != types.DynamicFeeTxType || *tx.To() != oracleContract || tx.Value().Sign() != 0 ||
		tx.Nonce() != want.Nonce || tx.Gas() != gas || tx.Hash() != want.TxHash || sender != want.Account ||
		tx.GasFeeCap().Cmp(params.GasFeeCap) != 0 || tx.GasTipCap().Cmp(params.GasTipCap) != 0 {
		t.Fatalf("transaction = %+v from %s, returned %+v", tx, sender, want)
	}
	method := oracle.ABI().Methods["updatePrices"]
	if !bytes.Equal(tx.Data()[:4], method.ID) {
		t.Fatalf("selector = %x", tx.Data()[:4])
	}
	values, err := method.Inputs.Unpack(tx.Data()[4:])
	if err != nil {
		t.Fatal(err)
	}
	words, signature := values[1].([]*big.Int), values[2].([]byte)
	if values[0].(common.Address) != oracleMaker || len(signature) != 65 {
		t.Fatalf("calldata = %v", values)
	}
	digest, err := params.PairMap.PriceBatchDigest(words)
	if err != nil {
		t.Fatal(err)
	}
	signature[64] -= 27
	pub, err := crypto.SigToPub(digest[:], signature)
	if err != nil || crypto.PubkeyToAddress(*pub) != f.signer.Address() {
		t.Fatalf("price signature does not recover to the frame signer: %v", err)
	}
	return words
}

func TestUpdatePricesSendsOneSignedTransactionPerGroup(t *testing.T) {
	f := newOracleFixture(t, 3)
	params := f.params(t)
	update, err := f.maker.UpdatePrices(t.Context(), params)
	if err != nil {
		t.Fatal(err)
	}
	account := crypto.PubkeyToAddress(f.gasKeys[0].PublicKey)
	if update.UUID != oracle.StreamUUID(oracleChainID, oracleMaker, 0) || len(update.Slots) != 1 || update.Slots[0] != 0 ||
		update.Account != account || update.Nonce != oracleNonce || update.TargetBlock != f.head+1 ||
		uint64(update.SignedBlock) != f.head || update.MaxBlockNumber != f.head+2 {
		t.Fatalf("update = %+v at head %d", update, f.head)
	}
	words := f.checkUpdate(t, f.next(t), update, params, 130_000)
	want, _ := oracle.PackSlot(0, uint32(f.head), [oracle.SlotPairs]uint32{10001, 0})
	if len(words) != 1 || words[0].Cmp(want) != 0 {
		t.Fatalf("slot words = %v, want %v", words, want)
	}

	// The relayer's answer arrives as an event with the update's uuid and seq.
	if ack := f.ack(t); !bytes.Equal(ack.Uuid, update.UUID[:]) || ack.Seq != update.Seq || ack.Error != "" || ack.Timestamp != 1_700_000_000_123 {
		t.Fatalf("acknowledgement = %v", ack)
	}

	// A second update for the same target block replaces the first: same
	// account and nonce, so only one of them can land, under a higher seq.
	params.Prices[7] = "100.02"
	again, err := f.maker.UpdatePrices(t.Context(), params)
	if err != nil {
		t.Fatal(err)
	}
	if again.Account != update.Account || again.Nonce != update.Nonce || again.Seq <= update.Seq || again.UUID != update.UUID || again.TxHash == update.TxHash {
		t.Fatalf("second update = %+v after %+v", again, update)
	}
	f.checkUpdate(t, f.next(t), again, params, 130_000)

	// Another group is another stream and pays with another account.
	other := f.params(t)
	other.Prices = map[uint32]string{12: "1.5"}
	other.Force, other.GasLimit = true, 99_000
	update, err = f.maker.UpdatePrices(t.Context(), other)
	if err != nil {
		t.Fatal(err)
	}
	if update.UUID != oracle.StreamUUID(oracleChainID, oracleMaker, 2) || update.Account == account || update.Slots[0] != 2 {
		t.Fatalf("second stream = %+v", update)
	}
	words = f.checkUpdate(t, f.next(t), update, other, 99_000)
	want, _ = oracle.PackSlot(2, uint32(f.head), [oracle.SlotPairs]uint32{7: 150})
	if words[0].Cmp(want) != 0 {
		t.Fatalf("slot word = %v, want %v", words[0], want)
	}
	if f.inFlight() != 2 {
		t.Fatalf("%d accounts in flight, want 2", f.inFlight())
	}
	// A rejection is reported the same way and frees nothing.
	f.ack(t)
	if ack := f.ack(t); ack.Seq != update.Seq || ack.Error == "" || f.inFlight() != 2 {
		t.Fatalf("rejection = %v with %d accounts in flight", ack, f.inFlight())
	}
}

func TestUpdatePricesWritesAGroupOfSlotsInOneTransaction(t *testing.T) {
	f := newOracleFixture(t, 1)
	params := f.params(t)
	params.PairMap = f.pairMap(t, []uint8{2, 0})
	params.Prices[12] = "1.5"
	update, err := f.maker.UpdatePrices(t.Context(), params)
	if err != nil {
		t.Fatal(err)
	}
	if update.UUID != oracle.StreamUUID(oracleChainID, oracleMaker, 0) || len(update.Slots) != 2 || update.Slots[0] != 0 || update.Slots[1] != 2 {
		t.Fatalf("update = %+v", update)
	}
	words := f.checkUpdate(t, f.next(t), update, params, 160_000)
	first, _ := oracle.PackSlot(0, uint32(f.head), [oracle.SlotPairs]uint32{10001, 0})
	second, _ := oracle.PackSlot(2, uint32(f.head), [oracle.SlotPairs]uint32{7: 150})
	if len(words) != 2 || words[0].Cmp(first) != 0 || words[1].Cmp(second) != 0 {
		t.Fatalf("slot words = %v", words)
	}
	// The group no longer accepts one of its slots alone.
	delete(params.Prices, 12)
	if _, err := f.maker.UpdatePrices(t.Context(), params); err == nil {
		t.Fatal("part of a group accepted")
	}
}

func TestUpdatePricesFailsBeforeSendingAndLeavesAccountsFree(t *testing.T) {
	f := newOracleFixture(t, 1)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	wrongChainPool, err := accounts.New(accounts.Config{
		Accounts:    []*bind.TransactOpts{bind.NewKeyedTransactor(f.gasKeys[0], big.NewInt(97))},
		ValidBlocks: 2, BlockInterval: time.Hour, PollInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = wrongChainPool.Run(t.Context(), f.rpc) }()
	for ready := false; !ready; {
		f.chain.mine()
		select {
		case <-wrongChainPool.Ready():
			ready = true
		case <-time.After(3 * time.Millisecond):
		}
	}
	ctx := t.Context()
	for name, edit := range map[string]func(*maker.UpdatePricesParams){
		"part of a slot":      func(p *maker.UpdatePricesParams) { delete(p.Prices, 9) },
		"two groups":          func(p *maker.UpdatePricesParams) { p.Prices[12] = "1.5" },
		"unknown pair":        func(p *maker.UpdatePricesParams) { p.Prices[99] = "1" },
		"no prices":           func(p *maker.UpdatePricesParams) { p.Prices = nil },
		"missing metadata":    func(p *maker.UpdatePricesParams) { delete(p.Pairs, 7) },
		"metadata of another": func(p *maker.UpdatePricesParams) { p.Pairs[7] = p.Pairs[9] },
		"negative price":      func(p *maker.UpdatePricesParams) { p.Prices[7] = "-1" },
		"zero spelled out":    func(p *maker.UpdatePricesParams) { p.Prices[7] = "0.0" },
		"below one tick":      func(p *maker.UpdatePricesParams) { p.Prices[7] = "0.009" },
		"above uint24 ticks":  func(p *maker.UpdatePricesParams) { p.Prices[7] = "167772.16" },
		"zero pair map":       func(p *maker.UpdatePricesParams) { p.PairMap = oracle.PairMap{} },
		"no pool":             func(p *maker.UpdatePricesParams) { p.Accounts = nil },
		"no fee cap":          func(p *maker.UpdatePricesParams) { p.GasFeeCap = nil },
		"no tip cap":          func(p *maker.UpdatePricesParams) { p.GasTipCap = nil },
		"tip above cap":       func(p *maker.UpdatePricesParams) { p.GasTipCap = big.NewInt(4e9) },
		"no signer":           func(p *maker.UpdatePricesParams) { p.Signer = nil },
		"signer fails": func(p *maker.UpdatePricesParams) {
			p.Signer = &quoteSigner{key: f.signer.key, err: errors.New("hsm offline")}
		},
		"account of another": func(p *maker.UpdatePricesParams) { p.Accounts = wrongChainPool },
		"canceled":           func(*maker.UpdatePricesParams) { ctx = canceled },
		"canceled while signing": func(p *maker.UpdatePricesParams) {
			var stop context.CancelFunc
			ctx, stop = context.WithCancel(t.Context())
			p.Signer = &quoteSigner{key: f.signer.key, cancel: stop}
		},
	} {
		ctx = t.Context()
		params := f.params(t)
		edit(&params)
		update, err := f.maker.UpdatePrices(ctx, params)
		var failure *maker.PublishError
		if !errors.As(err, &failure) || failure.Outcome != maker.NotSent || update.Seq != 0 {
			t.Errorf("%s: update=%+v err=%v", name, update, err)
		}
		if f.inFlight() != 0 {
			t.Fatalf("%s: account left reserved", name)
		}
		for _, s := range wrongChainPool.Status() {
			if s.InFlight {
				t.Fatalf("%s: account of the other pool left reserved", name)
			}
		}
	}
	select {
	case u := <-f.updates:
		t.Fatalf("an update reached the server: %v", u)
	case <-time.After(50 * time.Millisecond):
	}

	// The largest tick still fits; the pool's shortage is reported as such.
	params := f.params(t)
	params.Prices[7] = "167772.15"
	if _, err := f.maker.UpdatePrices(t.Context(), params); err != nil {
		t.Fatal(err)
	}
	other := f.params(t)
	other.Prices = map[uint32]string{12: "1.5"}
	if _, err := f.maker.UpdatePrices(t.Context(), other); !errors.Is(err, accounts.ErrNoAccount) {
		t.Fatalf("second stream with one account: %v", err)
	}
	var zero maker.Maker
	if _, err := zero.UpdatePrices(t.Context(), f.params(t)); err == nil {
		t.Fatal("unconnected maker accepted an update")
	}
}

func TestCancelPricesSendsAnEmptyTransaction(t *testing.T) {
	f := newOracleFixture(t, 1)
	uuid := oracle.StreamUUID(oracleChainID, oracleMaker, 2)
	seq, err := f.maker.CancelPrices(t.Context(), maker.CancelPricesParams{ChainID: oracleChainID, UUID: uuid})
	if err != nil {
		t.Fatal(err)
	}
	got := f.next(t)
	if got.ChainId != oracleChainID || !bytes.Equal(got.Uuid, uuid[:]) || got.Seq != seq || len(got.Tx) != 0 || got.MaxBlockNumber != 0 || got.Force {
		t.Fatalf("cancel = %v", got)
	}
	if ack := f.ack(t); !bytes.Equal(ack.Uuid, uuid[:]) || ack.Seq != seq {
		t.Fatalf("acknowledgement = %v", ack)
	}
	later, err := f.maker.CancelPrices(t.Context(), maker.CancelPricesParams{ChainID: oracleChainID, UUID: uuid})
	if err != nil || later <= seq {
		t.Fatalf("second cancel seq %d after %d: %v", later, seq, err)
	}
	var failure *maker.PublishError
	if _, err := f.maker.CancelPrices(t.Context(), maker.CancelPricesParams{UUID: uuid}); !errors.As(err, &failure) || failure.Outcome != maker.NotSent {
		t.Fatalf("cancel without a chain: %v", err)
	}
	if f.inFlight() != 0 {
		t.Fatal("cancel reserved an account")
	}
}

func TestSetPairMapSignsTheNextVersion(t *testing.T) {
	f := newOracleFixture(t, 1)
	f.chain.mapSeq = 4
	client, err := protocol.NewClient(t.Context(), ethclient.NewClient(f.rpc), protocol.Config{ChainID: oracleChainID, Proxy: oracleProxy})
	if err != nil {
		t.Fatal(err)
	}
	pairs := []oracle.PairLocation{{PairID: 7, Slot: 0, Position: 0}, {PairID: 12, Slot: 2, Position: 7}}
	opts := submitOpts(t, oracleChainID)
	var zero maker.Maker // SetPairMap needs no marketstream connection.
	tx, err := zero.SetPairMap(client, opts, maker.SetPairMapParams{Maker: oracleMaker, Signer: f.signer, Pairs: pairs})
	if err != nil {
		t.Fatal(err)
	}
	f.chain.mu.Lock()
	sent := len(f.chain.sent)
	f.chain.mu.Unlock()
	if sent != 1 || *tx.To() != oracleContract {
		t.Fatalf("sent %d transactions to %s", sent, tx.To())
	}
	values, err := oracle.ABI().Methods["setPairMap"].Inputs.Unpack(tx.Data()[4:])
	if err != nil {
		t.Fatal(err)
	}
	want, err := oracle.NewPairMap(oracleChainID, oracleContract, oracleMaker, 5, pairs)
	if err != nil {
		t.Fatal(err)
	}
	ids, locations := want.Encode()
	signature := values[4].([]byte)
	if values[0].(common.Address) != oracleMaker || values[1].(*big.Int).Uint64() != 5 ||
		len(values[2].([]uint32)) != len(ids) || values[3].([]uint16)[1] != locations[1] || len(signature) != 65 {
		t.Fatalf("setPairMap arguments = %v", values)
	}
	digest, err := want.Digest()
	if err != nil {
		t.Fatal(err)
	}
	signature[64] -= 27
	pub, err := crypto.SigToPub(digest[:], signature)
	if err != nil || crypto.PubkeyToAddress(*pub) != f.signer.Address() {
		t.Fatalf("map signature does not recover to the frame signer: %v", err)
	}

	for name, call := range map[string]func() error{
		"invalid map": func() error {
			_, err := zero.SetPairMap(client, opts, maker.SetPairMapParams{Maker: oracleMaker, Signer: f.signer, Pairs: append(pairs, pairs[0])})
			return err
		},
		"no signer": func() error {
			_, err := zero.SetPairMap(client, opts, maker.SetPairMapParams{Maker: oracleMaker, Pairs: pairs})
			return err
		},
		"no client": func() error {
			_, err := zero.SetPairMap(nil, opts, maker.SetPairMapParams{Maker: oracleMaker, Signer: f.signer, Pairs: pairs})
			return err
		},
		"no options": func() error {
			_, err := zero.SetPairMap(client, nil, maker.SetPairMapParams{Maker: oracleMaker, Signer: f.signer, Pairs: pairs})
			return err
		},
	} {
		if err := call(); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	f.chain.mu.Lock()
	defer f.chain.mu.Unlock()
	if len(f.chain.sent) != 1 {
		t.Fatalf("a rejected call sent a transaction: %d sent", len(f.chain.sent))
	}
}
