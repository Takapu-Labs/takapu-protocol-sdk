// Command oracle publishes Maker depth and whole-slot Oracle price updates.
// Frames, prices and cancellations share one Marketstream Maker session.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle"
)

// main exits unsuccessfully if setup, streaming or the final drain failed.
func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

// run handles address derivation before opening a connection. The remaining
// modes take precedence in order of inspection, planning, initialization and
// continuous publishing.
func run() (result error) {
	path := flag.String("config", "", "path to config JSON")
	accounts := flag.Bool("gas-accounts", false, "print derived payer addresses without connecting to the chain, then exit")
	expected := flag.String("base-hash", "", "require the Pair Map hash from -plan before initialization or publishing")
	preview := flag.Bool("plan", false, "preview Pair Map changes and the base hash without sending transactions")
	initMap := flag.Bool("oracle-init-map", false, "replace the complete Pair Map if different, verify it, then exit")
	inspect := flag.Bool("inspect", false, "read Oracle enablement and per-pair prices, then exit")
	major := flag.Uint("start-major", 0, "override the first Frame major version (zero keeps start_major)")
	showCalls := flag.Bool("show-calls", false, "log Oracle candidates, request identifiers, timings and payer status")
	flag.Parse()
	raw, err := os.ReadFile(*path)
	if err != nil {
		return err
	}
	var c config
	if *showCalls {
		log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	}
	if err = json.Unmarshal(raw, &c); err != nil {
		return err
	}
	if *major > math.MaxUint32 {
		return errors.New("start-major exceeds uint32")
	}
	if *major != 0 {
		c.Major = uint32(*major)
	}
	if *accounts {
		payers, err := oracle.DerivePayers(os.Getenv("MAKER_GAS_MNEMONIC"), c.GasPool.Size, c.ChainID)
		if err != nil {
			return err
		}
		for i, payer := range payers {
			fmt.Printf("%d %s\n", i, payer.From)
		}
		return nil
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	cfg, err := c.publisherConfig(*showCalls, *expected, !*inspect && !*preview && (!*initMap || os.Getenv("MAKER_GAS_MNEMONIC") != ""))
	if err != nil {
		return err
	}
	setup, stop := context.WithTimeout(ctx, time.Minute)
	defer stop()
	pub, err := oracle.NewPublisher(setup, cfg)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, pub.Close()) }()
	switch {
	case *inspect:
		if err := inspectPrices(setup, pub.Client(), cfg.Pairs); err != nil {
			return errors.New("oracle inspection failed; check the RPC and Maker configuration")
		}
		return nil
	case *preview:
		return previewMap(setup, pub.Client(), cfg.Pairs)
	case *initMap:
		return pub.InitializeMap(setup)
	}
	stop()
	if err = pub.Start(ctx); err != nil {
		return err
	}
	// A fatal session error must also interrupt an idle pipe or terminal.
	go func() { <-pub.Done(); cancel() }()
	log.Print("Oracle ready")
	return consume(ctx, commandInput(ctx, os.Stdin), pub)
}

// inspect reads permissions and per-pair prices without creating a gas pool.
func inspectPrices(setup context.Context, client *oracle.Client, pairs []oracle.PairPlan) error {
	enabled, err := client.Enabled(setup)
	if err != nil {
		return err
	}
	log.Printf("Oracle %s enabled=%t", client.Address(), enabled)
	for _, p := range pairs {
		price, err := client.Price(setup, p.ID)
		if err != nil {
			return err
		}
		log.Printf("pair=%d tick=%s block=%d signer=%s", p.ID, price.BaseTick, price.SignedBlock, price.Signer)
	}
	return nil
}

// consume translates stdin records into typed SDK calls. Invalid prices
// invalidate prior work for the slot, but do not stop subsequent updates.
func consume(ctx context.Context, input io.Reader, pub *oracle.Publisher) error {
	dec := json.NewDecoder(input)
	dec.DisallowUnknownFields()
	var failed bool
	for {
		var e struct {
			Slot          *uint8
			Ticks         map[uint32]*uint32
			Frame, Cancel bool
			Qty           uint32
		}
		err := dec.Decode(&e)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == io.EOF {
			if failed {
				return errors.New("one or more Oracle requests failed")
			}
			return nil
		}
		if err != nil {
			return err
		}
		if e.Slot == nil {
			return errors.New("missing or unknown slot")
		}
		if e.Cancel {
			if e.Frame || e.Qty != 0 || len(e.Ticks) > 0 {
				return errors.New("cancel must be a separate event")
			}
			err = pub.Cancel(ctx, *e.Slot)
		} else {
			// JSON null must not turn into an explicit instruction to clear a price.
			ticks := make(map[uint32]uint32, len(e.Ticks))
			for id, v := range e.Ticks {
				if v == nil {
					return fmt.Errorf("null tick for pair %d", id)
				}
				ticks[id] = *v
			}
			err = pub.Update(ctx, oracle.SlotUpdate{SlotID: *e.Slot, Ticks: ticks, Frame: e.Frame, Qty: e.Qty})
		}
		if err != nil {
			if errors.Is(err, oracle.ErrUnknownSlot) {
				return err
			}
			failed = true
			log.Printf("Oracle slot=%d: %v", *e.Slot, err)
		}
	}
}
