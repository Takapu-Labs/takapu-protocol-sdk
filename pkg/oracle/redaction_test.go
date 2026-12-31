package oracle

import (
	"bytes"
	"errors"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/transport"
	pb "github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/types"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"
)

func TestTraceFinalPriceAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, s, prepare := samplingStream(t)
		d.cfg.Trace = true
		first, latest := prepare(3000), prepare(3001)
		var out strings.Builder
		d.cfg.Logger = log.New(&out, "", 0)
		req := drainFinalPrice(t, d, s, first)
		if s.submissionTime <= 0 || s.submissionTime > maxPriceAge {
			t.Fatal("expected one timed submission", out.String())
		}
		if !bytes.Contains(req.Tx, common.BigToHash(latest.word).Bytes()) || strings.Contains(out.String(), req.Tx.String()) {
			t.Fatal("wrong signed price or exposed transaction")
		}
		for _, want := range []string{"packedPrices=[" + latest.word.String() + "]", "ticks=map[1:3001]", "signature=<redacted>", "txHash=" + crypto.Keccak256Hash(req.Tx).Hex()} {
			if !strings.Contains(out.String(), want) {
				t.Errorf("missing %q in %s", want, out.String())
			}
		}
		out.Reset()
		cancel, err := d.prepare(s, marketEvent{received: time.Now(), Cancel: true})
		if err != nil {
			t.Fatal(err)
		}
		req = drainFinalPrice(t, d, s, cancel)
		if len(req.Tx) != 0 || !strings.Contains(out.String(), "tx=0x)") || strings.Contains(out.String(), "txHash=") {
			t.Fatal("expected an empty cancellation", out.String())
		}
	})
}

func TestRPCFailureRedaction(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	server.Close() // Exercise net/http's actual connection error, including its URL.
	key, _ := crypto.GenerateKey()
	d := Publisher{}
	d.cfg.RPC = server.URL + "/v3/private-path?key=private-query"
	check := func(message string) {
		t.Helper()
		if strings.Contains(message, "private-") || !strings.Contains(message, "dial tcp") {
			t.Errorf("expected a connection error without endpoint credentials: %s", message)
		}
	}
	d.cfg.Signer = signer{key}
	_, err := NewPublisher(t.Context(), d.cfg)
	if err == nil {
		t.Fatal("expected startup failure")
	}
	check(err.Error())
	var requestErr *url.Error
	if !errors.As(err, &requestErr) || !errors.Is(err, requestErr.Err) {
		t.Fatal("redaction discarded the original transport error")
	}

	d.chain, err = ethclient.Dial(d.cfg.RPC)
	if err != nil {
		t.Fatal(err)
	}
	defer d.chain.Close()
	d.cfg.Schedule = Schedule{IntervalMS: 450, ValidBlocks: 2}
	d.head.Store(10)
	d.pool = &GasPool{}
	d.slots = map[uint8]*slotWorker{0: {}}
	var out strings.Builder
	d.cfg.Logger = log.New(&out, "", 0)
	market, _, _ := frameTestClient(t)
	d.startTest(t, t.Context(), market, nil)
	if err = d.Cancel(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	err = d.Close()
	if err == nil || !strings.Contains(out.String(), "cancellation pending deadline=12") {
		t.Fatal("expected failed cancellation at EOF", err, out.String())
	}
	check(out.String())
}

func TestMapErrorKeepsHashWithoutResponseBody(t *testing.T) {
	cfg := Config{RPC: "https://example.invalid/rpc?mode=1"}
	tx := &MapTransactionError{
		TxHash: common.Hash{0x11},
		Err:    rpc.HTTPError{StatusCode: 502, Body: []byte("signed bytes")},
	}
	got := cfg.redact(tx)
	if !strings.Contains(got, tx.TxHash.Hex()) || !strings.Contains(got, "502") || strings.Contains(got, "signed bytes") {
		t.Fatal(got)
	}
}

func TestEndpointCredentialsInErrors(t *testing.T) {
	c := Config{
		RPC:    "https://private-user:private-pass@example.invalid/v3/private-path?token=private%2Fquery",
		WSURL:  "wss://example.invalid/private-maker",
		APIKey: "private-key",
	}
	got := c.redact(errors.New("failed: " + c.RPC + " " + c.WSURL +
		" private-key private-user private-pass private/query private%2Fquery /v3/private-path"))
	if strings.Contains(got, "private") || !strings.HasPrefix(got, "failed: ") {
		t.Fatal(got)
	}
}

func TestRedactionMasksOverlappingValues(t *testing.T) {
	c := Config{RPC: "https://example.invalid/token%20path?key=token-secret", APIKey: "token"}
	got := c.redact(errors.New("failed: /token%20path /token path token-secret token"))
	if got != "failed: [redacted] [redacted] [redacted] [redacted]" {
		t.Fatal("partial credential left in message", got)
	}
}

func TestMarketstreamRejectionRedaction(t *testing.T) {
	for _, tc := range []struct {
		outcome      pb.OracleAck_Outcome
		reason, want string
	}{
		{pb.OracleAck_LOCAL_REJECTED, "invalid deadline\nsigned bytes", "marketstream rejected quote"},
		{pb.OracleAck_RELAYER_REJECTED, "stale seq\nsigned bytes", "relayer rejected quote"},
		{pb.OracleAck_LOCAL_REJECTED, "invalid deadline", "invalid deadline"},
		{pb.OracleAck_RELAYER_REJECTED, "stale seq", "stale seq"},
	} {
		m := makerTestClient(t, func(ws *websocket.Conn, msg *pb.MakerEnvelope) {
			ack := &pb.OracleAck{RequestId: msg.GetOracleUpdate().GetRequestId(), Outcome: tc.outcome, Reason: tc.reason}
			data, _ := proto.Marshal(&pb.MakerEnvelope{Type: pb.MakerMessageType_MAKER_MESSAGE_TYPE_ORACLE_ACK, Payload: &pb.MakerEnvelope_OracleAck{OracleAck: ack}})
			if err := ws.WriteMessage(websocket.BinaryMessage, data); err != nil {
				t.Error(err)
			}
		})
		d := Publisher{cfg: Config{ChainID: 1, Maker: common.Address{1}}}
		s := &slotWorker{stream: NewStream(1, d.cfg.Maker, 0)}
		j := quoteJob{marketEvent: marketEvent{Cancel: true}, window: Window{Deadline: 12}}
		_, err := d.publish(t.Context(), transport.ViaMarketstream(m), s, &j, payerResult{})
		if err == nil || err.Error() != tc.want {
			t.Fatalf("outcome=%s want %q got %v", tc.outcome, tc.want, err)
		}
	}
}
