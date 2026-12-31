package oracle

import (
	"bytes"
	"context"
	"errors"
	"log"
	"math/big"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/types"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/crypto"

	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"
)

// Exercise the public API over local HTTP and WS, with no CLI, depth
// strategy or Frame seeding. A real signed transaction must reach the peer.
type publisherRPC struct {
	*latePayerRPC
	plan         *planRPC
	maps, hashes atomic.Int32
	rotated      atomic.Bool
}

func (r *publisherRPC) Call(ctx context.Context, args struct{ Input hexutil.Bytes }, at string) (hexutil.Bytes, error) {
	switch [4]byte(args.Input) {
	case [4]byte(crypto.Keccak256([]byte("getPairMap(address)"))):
		r.maps.Add(1)
	case [4]byte(crypto.Keccak256([]byte("getPairMapHash(address)"))):
		r.hashes.Add(1)
		if r.rotated.Load() {
			return make([]byte, 32), nil
		}
	case [4]byte(crypto.Keccak256([]byte("makerConfigs(address)"))):
		return r.recoveryOverlapRPC.Call(ctx, args, at)
	}
	return r.plan.Call(ctx, args, at)
}

// A standalone Oracle publisher needs a Maker session even without managed Frames.
func TestPublisherRequiresMakerSession(t *testing.T) {
	d := Publisher{cfg: Config{Schedule: Schedule{IntervalMS: 450, CutoffMS: 200, ValidBlocks: 2}}}
	if err := d.Start(t.Context()); err == nil || !strings.Contains(err.Error(), "ws_url") {
		t.Fatal(err)
	}
	d.cfg.WSURL = "wss://market.example.invalid/ws/maker"
	if err := d.Start(t.Context()); err == nil || !strings.Contains(err.Error(), "api_key") {
		t.Fatal(err)
	}
}

func TestPublisherIndependentUpdate(t *testing.T) {
	t.Run("positive", func(t *testing.T) { checkIndependentUpdate(t, map[uint32]uint32{1: 3000, 2: 4000}) })
	t.Run("withdraw all", func(t *testing.T) { checkIndependentUpdate(t, map[uint32]uint32{1: 0, 2: 0}) })
}

func checkIndependentUpdate(t *testing.T, ticks map[uint32]uint32) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	signer := signer{key}
	addr := signer.Address()
	base := &recoveryRPC{address: addr}
	h := &publisherRPC{latePayerRPC: &latePayerRPC{monitorRPC: &monitorRPC{}, recoveryOverlapRPC: recoveryOverlapRPC{base}}, plan: &planRPC{recoveryRPC: base, locations: []uint16{2, 1}, hash: common.HexToHash("0x8af5d449ee17e0a89a55c33ad32f4a61f34f9b6d29f0e0029b2ed22d862b5b09")}}
	h.head.Store(11)
	api := testRPC(t, h)
	chain := httptest.NewServer(api)
	defer chain.Close()
	payers, err := DerivePayers(strings.Repeat("abandon ", 11)+"about", 1, 31337)
	if err != nil {
		t.Fatal(err)
	}
	requests := make(chan Request, 4)
	results := make(chan Delivery, 4)
	cfg := Config{
		RPC: chain.URL, Signer: signer, Maker: addr, Protocol: addr, ChainID: 31337,
		Pairs: []PairPlan{{ID: 1}, {ID: 2}}, GasPool: GasPoolConfig{Payers: payers, MinBalance: big.NewInt(1)},
		Schedule:   Schedule{IntervalMS: 2000, CutoffMS: 1500, ValidBlocks: 2, EpochMS: time.Now().UnixMilli()},
		OnDelivery: func(d Delivery) { results <- d }, Logger: log.New(t.Output(), "", 0),
	}

	cfg.APIKey = "local"
	cfg.WSURL = makerTestURL(t, func(ws *websocket.Conn, env *pb.MakerEnvelope) {
		q := env.GetOracleUpdate()
		if q == nil {
			t.Error("unexpected Frame")
			return
		}
		requests <- Request{Seq: q.Seq, Deadline: q.MaxBlockNumber, Tx: q.Tx}
		ack := &pb.OracleAck{RequestId: q.RequestId, Outcome: pb.OracleAck_RELAYER_ACCEPTED, MaxBlockNumber: q.MaxBlockNumber, AcceptedBlockNumber: 11}
		buf, _ := proto.Marshal(&pb.MakerEnvelope{Type: pb.MakerMessageType_MAKER_MESSAGE_TYPE_ORACLE_ACK, Payload: &pb.MakerEnvelope_OracleAck{OracleAck: ack}})
		if err := ws.WriteMessage(websocket.BinaryMessage, buf); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	// Change the Pair Map while the initial payer state is loading.
	stale := cfg
	stale.OnGas = func(int, uint64, GasStatus) { h.rotated.Store(true) }
	probe, err := NewPublisher(ctx, stale)
	if err != nil {
		t.Fatal(err)
	}
	if err = probe.Start(ctx); err == nil || !strings.Contains(err.Error(), "pair map changed during startup") {
		probe.Close()
		t.Fatal("stale plan allowed", err)
	}
	probe.Close()
	h.rotated.Store(false)
	p, err := NewPublisher(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	// Mutating caller-owned settings after construction cannot change the live plan or payer.
	cfg.Pairs[0].ID = 99
	cfg.GasPool.MinBalance.SetUint64(1e18)
	cfg.GasPool.Payers[0].Signer = nil
	hash, l, err := p.Preview(ctx)
	if err != nil || hash != h.plan.hash {
		t.Fatal(hash, err)
	}
	if err := p.InitializeMap(ctx); err != nil || p.pool != nil {
		t.Fatal("unchanged map should not reserve a payer", err)
	}
	maps, hashes := h.maps.Load(), h.hashes.Load()
	if err := p.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if h.maps.Load()-maps != 1 || h.hashes.Load()-hashes != 2 {
		t.Fatal("want one map snapshot and one final hash read")
	}
	if err := p.InitializeMap(ctx); !errors.Is(err, errPublisherState) {
		t.Fatal("running writer allowed map replacement", err)
	}
	if err := p.Start(ctx); err == nil {
		t.Fatal("duplicate writers")
	}
	if err := p.Cancel(ctx, 7); !errors.Is(err, ErrUnknownSlot) {
		t.Fatal(err)
	}
	word, err := l.Pack(0, 11, ticks)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Update(ctx, SlotUpdate{SlotID: 0, Ticks: ticks}); err != nil {
		t.Fatal(err)
	}
	clear(ticks)
	var last uint64
	for _, isCancel := range []bool{false, true} {
		if isCancel {
			if err := p.Cancel(ctx, 0); err != nil {
				t.Fatal(err)
			}
		}
		select {
		case r := <-results:
			var q Request
			select {
			case q = <-requests:
			case <-ctx.Done():
				t.Fatal("no matching wire request", r)
			}
			if r.Err != nil || r.Unknown || r.Seq != q.Seq || r.Seq <= last || r.Cancel != isCancel || r.Deadline != 13 || q.Deadline != 13 {
				t.Fatalf("bad delivery %+v", r)
			}
			if isCancel {
				if len(q.Tx) != 0 || r.TxHash != (common.Hash{}) {
					t.Fatal("cancel with transaction")
				}
			} else if !bytes.Contains(q.Tx, common.BigToHash(word).Bytes()) || crypto.Keccak256Hash(q.Tx) != r.TxHash {
				t.Fatal("wrong price or hash")
			}
			last = r.Seq
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	// A slot can leave a shared probe behind. Even if nobody receives its
	// result, shutdown must cancel it and wait for the actual read to finish.
	entered, exited := make(chan struct{}), make(chan struct{})
	p.transition.DoChan("last", sessionRead(p, func(scope context.Context) (any, error) {
		close(entered)
		<-scope.Done()
		close(exited)
		return nil, scope.Err()
	}))
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var closeWG sync.WaitGroup
	for range 5 {
		closeWG.Go(func() {
			if err := p.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	closeWG.Wait()
	select {
	case <-exited:
	default:
		t.Fatal("RPC still running after close")
	}
	if p.Cancel(ctx, 0) == nil {
		t.Fatal("accepted after close")
	}
	select {
	case <-p.Done():
	default:
		t.Fatal("workers still running")
	}
}
