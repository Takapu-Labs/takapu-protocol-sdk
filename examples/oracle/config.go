package main

import (
	"context"
	"crypto/ecdsa"
	"errors"
	"log"
	"math/big"
	"os"
	"strings"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/frame"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
)

// config binds one Maker to a chain, a Pair Map and an exclusive gas pool.
// The Maker API key authenticates the WebSocket. Signing keys come from the environment.
type config struct {
	WSURL    string          `json:"ws_url"`
	APIKey   string          `json:"api_key"`
	RPC      string          `json:"oracle_rpc"`
	ChainID  uint64          `json:"chain_id"`
	Protocol common.Address  `json:"contract"`
	Maker    common.Address  `json:"maker_addr"`
	Major    uint32          `json:"start_major"`
	Qty      uint32          `json:"qty"`
	Schedule oracle.Schedule `json:"schedule"`
	// Size selects the first derived accounts. Minimum is a decimal wei
	// balance floor. Each signed price must also pass the cost check.
	// TrustDeadline assumes every delivery path enforces maxBlockNumber.
	GasPool struct {
		TrustDeadline bool   `json:"trust_relayer_deadline"`
		Size          int    `json:"size"`
		Minimum       string `json:"min_balance_wei"`
	} `json:"gas_pool"`
	Pairs []struct {
		Group         string         `json:"group"`
		BaseDecimals  uint8          `json:"base_decimals"`
		QuoteDecimals uint8          `json:"quote_decimals"`
		Tick          string         `json:"price_tick_size"`
		Lot           string         `json:"lot_size"`
		ID            uint32         `json:"pair_id"`
		Slot          *uint8         `json:"slot"`
		Position      *uint8         `json:"position"`
		Base          common.Address `json:"base_token"`
		Quote         common.Address `json:"quote_token"`
	} `json:"pairs"`
}

type signer struct{ key *ecdsa.PrivateKey }

// Address identifies the configured Frame signer, independent of the gas payer.
func (s signer) Address() common.Address { return crypto.PubkeyToAddress(s.key.PublicKey) }

// SignDigest signs an already hashed payload with the Maker's Frame key.
func (s signer) SignDigest(_ context.Context, h common.Hash) ([]byte, error) {
	return crypto.Sign(h[:], s.key)
}

// publisherConfig is the example's only JSON/environment adapter. Applications
// can construct oracle.Config directly using their own signers and settings.
func (c config) publisherConfig(trace bool, expected string, needPool bool) (oracle.Config, error) {
	k, err := crypto.HexToECDSA(strings.TrimPrefix(os.Getenv("MAKER_FRAME_KEY"), "0x"))
	if err != nil {
		return oracle.Config{}, errors.New("missing or invalid MAKER_FRAME_KEY")
	}
	cfg := oracle.Config{
		Logger: log.Default(),
		// Supersession can interrupt the ACK wait without a worker error.
		OnDelivery: func(r oracle.Delivery) {
			if r.Unknown {
				log.Printf("Oracle result unknown slot=%d seq=%d cancel=%t tx=%s", r.SlotID, r.Seq, r.Cancel, r.TxHash)
			}
		},
		RPC: c.RPC, ChainID: c.ChainID, Protocol: c.Protocol, Maker: c.Maker, Signer: signer{k},
		WSURL: c.WSURL, APIKey: c.APIKey,
		Schedule: c.Schedule, BaseHash: expected, Trace: trace,
		Major: c.Major, Qty: c.Qty, FramePairs: make(map[uint32]frame.Pair, len(c.Pairs)), Depth: depth,
		Pairs: make([]oracle.PairPlan, 0, len(c.Pairs)),
	}
	for _, p := range c.Pairs {
		cfg.Pairs = append(cfg.Pairs, oracle.PairPlan{ID: p.ID, Slot: p.Slot, Position: p.Position, Group: p.Group, Base: p.Base})
		tick, _ := new(big.Int).SetString(p.Tick, 10)
		lot, _ := new(big.Int).SetString(p.Lot, 10)
		cfg.FramePairs[p.ID] = frame.Pair{PairID: p.ID, BaseToken: p.Base, QuoteToken: p.Quote, BaseDecimals: p.BaseDecimals, QuoteDecimals: p.QuoteDecimals, PriceTickSize: tick, LotSize: lot}
	}
	if needPool {
		cfg.GasPool.TrustRelayerDeadline = c.GasPool.TrustDeadline
		if c.GasPool.Minimum != "" {
			minimum, ok := new(big.Int).SetString(c.GasPool.Minimum, 10)
			if !ok {
				return cfg, errors.New("invalid min_balance_wei")
			}
			cfg.GasPool.MinBalance = minimum
		}
		cfg.GasPool.Payers, err = oracle.DerivePayers(os.Getenv("MAKER_GAS_MNEMONIC"), c.GasPool.Size, c.ChainID)
		cfg.OnGas = gasReporter(log.Default(), trace, len(cfg.GasPool.Payers))
	}
	return cfg, err
}

// depth supplies the command's symmetric single-level book.
func depth(_, _, qty uint32) ([]frame.Level, []frame.Level) {
	levels := []frame.Level{{QtyLots: qty}}
	return levels, levels
}

// gasReporter prints every execution and correction, even when the account remains ready.
// Each account has a single reconciliation worker.
func gasReporter(logger *log.Logger, trace bool, size int) func(int, uint64, oracle.GasStatus) {
	states := make([]string, size)
	return func(i int, head uint64, status oracle.GasStatus) {
		for _, c := range status.Corrections {
			logger.Printf("gas reorg account=%d address=%s consumedNonce=%d oldTx=%s oldBlock=%d/%s oldResult=%s newTx=%s newBlock=%d/%s newResult=%s",
				i, status.Address, c.Nonce, c.Previous.TxHash, c.Previous.Height, c.Previous.BlockHash, c.Previous.Outcome, c.Canonical.TxHash, c.Canonical.Height, c.Canonical.BlockHash, c.Canonical.Outcome)
		}
		for _, tx := range status.Consumed {
			logger.Printf("gas execution account=%d address=%s consumedNonce=%d tx=%s block=%d/%s result=%s", i, status.Address, tx.Nonce, tx.TxHash, tx.Height, tx.BlockHash, tx.Outcome)
		}
		old := states[i]
		states[i] = status.State
		if trace || status.State != old || status.Outcome != "" {
			logger.Printf("gas account=%d address=%s balance=%v nonce=%d state=%s outcome=%s head=%d", i, status.Address, status.Balance, status.Nonce, status.State, status.Outcome, head)
		}
	}
}
