// Package transport delivers ordered Oracle requests over a Maker session.
package transport

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/maker"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/quote"
	pb "github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/types"
	"github.com/ethereum/go-ethereum/common"
)

// Reply carries an untrusted remote reason and the acknowledged cancellation barrier.
type Reply struct {
	UUID         string
	Seq          uint64
	Error        string
	Deadline     uint64 `json:"maxBlockNumber"`
	AcceptedHead uint64 `json:"acceptedBlockNumber"`
}

// Rejection is a sanitized, definite refusal.
type Rejection string

func (e Rejection) Error() string { return string(e) }

// Reject filters remote reasons. Never echo an arbitrary error containing signed bytes or stream identifiers.
func Reject(reason, fallback string) error {
	switch reason {
	case "invalid deadline", "stale seq", "uuid belongs to another maker", "uuid has been canceled", "quote expired on arrival", "relayer busy, retry":
		fallback = reason
	}
	return Rejection(fallback)
}

// Message carries a request and optional Marketstream write constraints.
type Message struct {
	Request    quote.Request
	ChainID    uint64
	Maker      common.Address
	SlotID     uint8
	Generation uint64
	Cutoff     time.Time
	// Trace runs after Marketstream classification, before Send returns.
	Trace func(maker.OracleTiming, *pb.OracleAck, error)
}

// Route borrows the Maker session owned by the publisher.
type Route struct{ market *maker.Maker }

// ViaMarketstream borrows a connected Maker session for prices and cancels.
func ViaMarketstream(w *maker.Maker) *Route { return &Route{market: w} }

// Send reports an unknown result when delivery cannot be ruled out.
func (r *Route) Send(ctx context.Context, m Message) (ack Reply, unknown bool, err error) {
	if r.market == nil {
		return ack, false, errors.New("missing Maker session")
	}
	req := m.Request
	request := &pb.OracleUpdate{ChainId: m.ChainID, Maker: m.Maker.Bytes(), SlotId: uint32(m.SlotID), Uuid: common.FromHex(req.UUID), Seq: req.Seq, Tx: req.Tx, MaxBlockNumber: req.Deadline}
	a, timing, err := r.market.UpdateOracleBefore(ctx, request, m.Generation, m.Cutoff)
	if m.Trace != nil {
		defer m.Trace(timing, a, err) // Classify before exposing the mutable ACK.
	}
	if err != nil || a.Outcome == pb.OracleAck_RESULT_UNKNOWN {
		if failure, ok := errors.AsType[*maker.PublishError](err); ok && failure.Outcome == maker.NotSent {
			return ack, false, err
		}
		for _, cause := range []error{context.DeadlineExceeded, context.Canceled, maker.ErrDisconnected} {
			if errors.Is(err, cause) {
				return ack, true, fmt.Errorf("marketstream result unknown; check chain before resubmitting: %w", cause)
			}
		}
		return ack, true, errors.New("marketstream result unknown; check chain before resubmitting")
	}
	if a.Outcome == pb.OracleAck_LOCAL_REJECTED {
		return ack, false, Reject(a.Reason, "marketstream rejected quote")
	}
	ack.UUID, ack.Seq, ack.Deadline, ack.AcceptedHead = req.UUID, req.Seq, a.MaxBlockNumber, a.AcceptedBlockNumber
	if a.Outcome != pb.OracleAck_RELAYER_ACCEPTED {
		ack.Error = cmp.Or(a.Reason, "oracle rejected")
	}
	return ack, false, nil
}

// ValidSocket permits plaintext WebSockets only on loopback.
func ValidSocket(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" {
		return false
	}
	host := u.Hostname()
	return u.Scheme == "wss" || u.Scheme == "ws" && (host == "localhost" || net.ParseIP(host).IsLoopback())
}
