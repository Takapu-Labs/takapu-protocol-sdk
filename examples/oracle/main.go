// oracle moves a maker's prices through the Takapu Oracle with the SDK.
//
// Run it once with -set-pair-map to place the configured pairs into price
// slots on chain. After that it sends -count rounds of price updates: in every
// round each slot gets one update, carried by one transaction from an account
// of the pool, which marketstream's relayer includes when a taker transaction
// matches it. The relayer's answers are printed as they arrive, and at the end
// the prices stored by the Oracle are read back.
//
// The protocol operator must have enabled Oracle prices for the maker, and the
// maker needs a signed frame for a pair before an Oracle price can move it.
package main

import (
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"math/big"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/maker"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/accounts"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/protocol"
	"github.com/ethereum/go-ethereum/accounts/abi/bind/v2"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
)

func main() {
	configPath := flag.String("config", "config.local.json", "JSON configuration")
	setMap := flag.Bool("set-pair-map", false, "submit the configured pair map on chain and exit")
	count := flag.Int("count", 3, "rounds of price updates (1-100)")
	interval := flag.Duration("interval", 2*time.Second, "wait between rounds")
	flag.Parse()
	if *count < 1 || *count > 100 || *interval <= 0 {
		fmt.Fprintln(os.Stderr, "count must be 1-100 and interval positive")
		os.Exit(1)
	}
	cfg, err := readConfig(*configPath)
	if err == nil {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		err = run(ctx, cfg, *setMap, *count, *interval)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", cfg.redact(err))
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg config, setMap bool, count int, interval time.Duration) error {
	key, err := privateKey("frame_private_key", cfg.FramePrivateKey)
	if err != nil {
		return err
	}
	signer := localSigner{key: key}
	makerAddress := common.HexToAddress(cfg.Maker)

	eth, err := ethclient.DialContext(ctx, cfg.RPCURL)
	if err != nil {
		return err
	}
	defer eth.Close()
	client, err := protocol.NewClient(ctx, eth, protocol.Config{ChainID: cfg.ChainID, Proxy: common.HexToAddress(cfg.Protocol)})
	if err != nil {
		return err
	}
	enabled, err := client.OracleEnabled(ctx, makerAddress, nil)
	if err != nil {
		return err
	}
	if !enabled {
		fmt.Println("note: the protocol operator has not enabled Oracle prices for this maker; updates are stored but not applied to swaps")
	}
	if setMap {
		return setPairMap(ctx, client, cfg, signer)
	}

	// The map on chain decides which pairs share a slot. Each slot is its own
	// group here; PairMap.WithGroups would put several slots into one transaction.
	pairMap, err := client.OraclePairMap(ctx, makerAddress, nil)
	if errors.Is(err, protocol.ErrNoOraclePairMap) {
		return errors.New("the maker has no pair map yet; run with -set-pair-map first")
	}
	if err != nil {
		return err
	}
	prices := cfg.prices()
	ids := make([]uint32, len(pairMap.Pairs))
	for i, p := range pairMap.Pairs {
		if _, ok := prices[p.PairID]; !ok {
			return fmt.Errorf("pair %d of the on-chain map has no price in the configuration", p.PairID)
		}
		ids[i] = p.PairID
	}
	// Prices become ticks with the pairs' on-chain parameters.
	pairs, err := pairParams(ctx, eth, client, ids)
	if err != nil {
		return err
	}
	feeCap, tipCap, err := cfg.fees()
	if err != nil {
		return err
	}

	// The pool follows the chain in the background, so sending an update needs
	// no RPC call. It is ready once it has watched about fifteen blocks.
	pool, err := cfg.pool(feeCap)
	if err != nil {
		return err
	}
	go func() { _ = pool.Run(ctx, eth.Client()) }()
	fmt.Println("waiting for the account pool to follow the chain...")
	if err := waitReady(ctx, pool, cfg); err != nil {
		return err
	}

	mk, err := maker.Dial(ctx, maker.MakerConfig{Connection: maker.ConnectionConfig{APIKey: cfg.APIKey}})
	if err != nil {
		return err
	}
	defer mk.Close()
	go printAnswers(ctx, mk)

	for round := 1; round <= count; round++ {
		for _, group := range pairMap.Streams() {
			// An update always carries every pair of its slot group.
			groupPrices := make(map[uint32]string)
			for _, slot := range group.Slots {
				for _, id := range pairMap.SlotPairs(slot) {
					if id != 0 {
						groupPrices[id] = prices[id]
					}
				}
			}
			update, err := mk.UpdatePrices(ctx, maker.UpdatePricesParams{
				PairMap: pairMap, Signer: signer, Accounts: pool,
				Prices: groupPrices, Pairs: pairs, Force: cfg.Force,
				GasFeeCap: feeCap, GasTipCap: tipCap,
			})
			if err != nil {
				// For example accounts.ErrNoAccount while earlier updates are pending.
				fmt.Printf("round %d slots %v: not sent: %s\n", round, group.Slots, cfg.redact(err))
				continue
			}
			fmt.Printf("round %d slots %v: sent seq=%d tx=%s account=%s nonce=%d signedBlock=%d deadline=%d\n",
				round, update.Slots, update.Seq, update.TxHash, update.Account, update.Nonce, update.SignedBlock, update.MaxBlockNumber)
		}
		select {
		case <-time.After(interval):
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	for _, p := range pairMap.Pairs {
		price, err := client.OraclePrice(ctx, makerAddress, p.PairID, nil)
		if err != nil {
			return err
		}
		fmt.Printf("pair %d: stored base tick %d, signed at block %d by %s\n", p.PairID, price.BaseTick, price.SignedBlock, price.Signer)
	}
	return nil
}

// waitReady waits until the pool has finished its warm-up. The pool tries
// again with every block, so a failed read of the chain is printed, not
// returned.
func waitReady(ctx context.Context, pool *accounts.Pool, cfg config) error {
	check := time.NewTicker(5 * time.Second)
	defer check.Stop()
	for {
		select {
		case <-pool.Ready():
			return nil
		case <-check.C:
			if err := pool.Err(); err != nil {
				fmt.Println("the account pool cannot read the chain:", cfg.redact(err))
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// setPairMap submits the configured pair map and waits for it to be included.
func setPairMap(ctx context.Context, client *protocol.Client, cfg config, signer localSigner) error {
	key, err := privateKey("map_tx_private_key", cfg.MapTxPrivateKey)
	if err != nil {
		return err
	}
	opts := bind.NewKeyedTransactor(key, new(big.Int).SetUint64(cfg.ChainID))
	opts.Context = ctx
	// SetPairMap needs no marketstream connection.
	tx, err := new(maker.Maker).SetPairMap(client, opts, maker.SetPairMapParams{
		Maker: common.HexToAddress(cfg.Maker), Signer: signer, Pairs: cfg.locations(),
	})
	if err != nil {
		return err
	}
	fmt.Printf("pair map submitted: tx=%s\n", tx.Hash())
	receipt, err := client.WaitReceipt(ctx, tx.Hash())
	if err != nil {
		return err
	}
	if receipt.Status != types.ReceiptStatusSuccessful {
		return fmt.Errorf("pair map transaction %s reverted", tx.Hash())
	}
	pairMap, err := client.OraclePairMap(ctx, common.HexToAddress(cfg.Maker), receipt.BlockNumber)
	if err != nil {
		return err
	}
	fmt.Printf("pair map version %d is live: %d pairs in slots %v\n", pairMap.Seq, len(pairMap.Pairs), pairMap.Slots())
	return nil
}

// printAnswers prints the relayer's answer to every update. An accepted update
// is not yet a landed one: it lands when the relayer's conditions are met.
func printAnswers(ctx context.Context, mk *maker.Maker) {
	for {
		event, err := mk.Next(ctx)
		if err != nil {
			return
		}
		if event.Kind != maker.OracleAcked {
			continue
		}
		ack := event.OracleAck
		// The last four bytes of a stream's uuid are the group's lowest slot.
		slot := binary.BigEndian.Uint32(ack.Uuid[12:])
		if ack.Error != "" {
			fmt.Printf("relayer rejected seq=%d of the group at slot %d: %s\n", ack.Seq, slot, ack.Error)
			continue
		}
		fmt.Printf("relayer accepted seq=%d of the group at slot %d at %s\n", ack.Seq, slot, time.UnixMilli(ack.Timestamp).Format(time.RFC3339Nano))
	}
}
