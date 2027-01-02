package main

import (
	"context"
	"crypto/ecdsa"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"os"
	"strings"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/maker"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/accounts"
	"github.com/ethereum/go-ethereum/accounts/abi/bind/v2"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
)

type config struct {
	ChainID uint64 `json:"chain_id"`
	// RPCURL should be a WebSocket endpoint, so the account pool hears of new
	// blocks at once; over HTTP it polls.
	RPCURL          string `json:"rpc_url"`
	APIKey          string `json:"api_key"`
	FramePrivateKey string `json:"frame_private_key"`
	Protocol        string `json:"protocol"`
	Maker           string `json:"maker"`
	// MapTxPrivateKey pays for -set-pair-map. Keep it out of GasPrivateKeys.
	MapTxPrivateKey string `json:"map_tx_private_key,omitempty"`
	// GasPrivateKeys are the accounts of the pool that pay for price updates.
	GasPrivateKeys []string `json:"gas_private_keys"`
	// ValidBlocks, the chain's block time and the relayer's snapshot timing
	// decide which block an update targets and how long its account is held.
	ValidBlocks     uint64 `json:"valid_blocks"`
	BlockIntervalMS int64  `json:"block_interval_ms"`
	CutoffLeadMS    int64  `json:"cutoff_lead_ms"`
	SendLatencyMS   int64  `json:"send_latency_ms"`
	GasFeeCapWei    string `json:"gas_fee_cap_wei"`
	GasTipCapWei    string `json:"gas_tip_cap_wei"`
	Force           bool   `json:"force"`
	Pairs           []struct {
		ID            uint32 `json:"pair_id"`
		Slot          uint8  `json:"slot"`
		Position      uint8  `json:"position"`
		BaseToken     string `json:"base_token"`
		QuoteToken    string `json:"quote_token"`
		BaseDecimals  uint8  `json:"base_decimals"`
		QuoteDecimals uint8  `json:"quote_decimals"`
		PriceTickSize string `json:"price_tick_size"`
		LotSize       string `json:"lot_size"`
		// Price is the Oracle price to send, in quote tokens per base token;
		// "0" leaves the pair without an Oracle price.
		Price string `json:"price"`
	} `json:"pairs"`
}

type localSigner struct{ key *ecdsa.PrivateKey }

func (s localSigner) Address() common.Address { return crypto.PubkeyToAddress(s.key.PublicKey) }

func (s localSigner) SignDigest(ctx context.Context, digest common.Hash) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return crypto.Sign(digest.Bytes(), s.key)
}

func readConfig(path string) (config, error) {
	var cfg config
	file, err := os.Open(path)
	if err != nil {
		return cfg, err
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cfg); err != nil {
		return cfg, fmt.Errorf("decode configuration: %w", err)
	}
	if cfg.ChainID == 0 || cfg.RPCURL == "" || len(cfg.Pairs) == 0 {
		return cfg, errors.New("chain_id, rpc_url and pairs are required")
	}
	for name, address := range map[string]string{"protocol": cfg.Protocol, "maker": cfg.Maker} {
		if !common.IsHexAddress(address) || common.HexToAddress(address) == (common.Address{}) {
			return cfg, fmt.Errorf("invalid %s address", name)
		}
	}
	return cfg, nil
}

func privateKey(name, value string) (*ecdsa.PrivateKey, error) {
	key, err := crypto.HexToECDSA(strings.TrimPrefix(value, "0x"))
	if err != nil {
		return nil, fmt.Errorf("invalid %s", name) // The cause may quote the key.
	}
	return key, nil
}

// locations returns the pair map described by the configuration.
func (c config) locations() []oracle.PairLocation {
	out := make([]oracle.PairLocation, len(c.Pairs))
	for i, p := range c.Pairs {
		out[i] = oracle.PairLocation{PairID: p.ID, Slot: p.Slot, Position: p.Position}
	}
	return out
}

// quotes returns each configured pair's on-chain metadata and price.
func (c config) quotes() (map[uint32]maker.PairParams, map[uint32]string, error) {
	pairs := make(map[uint32]maker.PairParams, len(c.Pairs))
	prices := make(map[uint32]string, len(c.Pairs))
	for _, p := range c.Pairs {
		tick, okTick := new(big.Int).SetString(p.PriceTickSize, 10)
		lot, okLot := new(big.Int).SetString(p.LotSize, 10)
		if !okTick || !okLot || !common.IsHexAddress(p.BaseToken) || !common.IsHexAddress(p.QuoteToken) {
			return nil, nil, fmt.Errorf("pair %d: invalid token addresses, price_tick_size or lot_size", p.ID)
		}
		pairs[p.ID] = maker.PairParams{
			PairID: p.ID, BaseToken: common.HexToAddress(p.BaseToken), QuoteToken: common.HexToAddress(p.QuoteToken),
			BaseDecimals: p.BaseDecimals, QuoteDecimals: p.QuoteDecimals, PriceTickSize: tick, LotSize: lot,
		}
		prices[p.ID] = p.Price
	}
	return pairs, prices, nil
}

// fees returns the EIP-1559 fee cap and tip cap of price updates.
func (c config) fees() (feeCap, tipCap *big.Int, err error) {
	feeCap, okCap := new(big.Int).SetString(c.GasFeeCapWei, 10)
	tipCap, okTip := new(big.Int).SetString(c.GasTipCapWei, 10)
	if !okCap || !okTip {
		return nil, nil, errors.New("gas_fee_cap_wei and gas_tip_cap_wei must be decimal integers")
	}
	return feeCap, tipCap, nil
}

// pool builds the account pool that pays for price updates. An account is
// skipped while it cannot pay for one update of a single slot at the fee cap.
func (c config) pool(feeCap *big.Int) (*accounts.Pool, error) {
	cfg := accounts.Config{
		ValidBlocks:   c.ValidBlocks,
		BlockInterval: time.Duration(c.BlockIntervalMS) * time.Millisecond,
		CutoffLead:    time.Duration(c.CutoffLeadMS) * time.Millisecond,
		SendLatency:   time.Duration(c.SendLatencyMS) * time.Millisecond,
		MinBalance:    new(big.Int).Mul(feeCap, big.NewInt(130_000)),
	}
	for i, value := range c.GasPrivateKeys {
		key, err := privateKey(fmt.Sprintf("gas_private_keys[%d]", i), value)
		if err != nil {
			return nil, err
		}
		cfg.Accounts = append(cfg.Accounts, bind.NewKeyedTransactor(key, new(big.Int).SetUint64(c.ChainID)))
	}
	return accounts.New(cfg)
}

// redact removes credentials from an error before it is printed.
func (c config) redact(err error) string {
	message := err.Error()
	secrets := append([]string{c.RPCURL, c.APIKey, c.FramePrivateKey, c.MapTxPrivateKey}, c.GasPrivateKeys...)
	for _, secret := range secrets {
		if secret = strings.TrimPrefix(secret, "0x"); secret != "" {
			message = strings.ReplaceAll(message, secret, "[redacted]")
		}
	}
	return message
}
