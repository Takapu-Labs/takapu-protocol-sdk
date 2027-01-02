package protocol

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"testing"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
)

var oracleAddress = common.HexToAddress("0x5234567890123456789012345678901234567890")

// oracleChain answers eth_call for a protocol with an Oracle whose maker map
// is version seq with pairs 7 and 9 in slot 0 and pair 12 in slot 2.
type oracleChain struct {
	t          *testing.T
	configured common.Address
	seq        int64
	hash       common.Hash
	revert     error
}

func (o *oracleChain) call(args map[string]json.RawMessage, _ string) (hexutil.Bytes, error) {
	_, to, data := decodeCall(o.t, args)
	definition := oracleABI
	if to == proxy {
		definition = oracleExtensionABI
	} else if to != oracleAddress {
		return nil, fmt.Errorf("call to unexpected contract %s", to)
	}
	method, err := definition.MethodById(data[:4])
	if err != nil {
		return nil, err
	}
	pack := func(values ...any) (hexutil.Bytes, error) { return method.Outputs.Pack(values...) }
	switch method.Name {
	case "oracle":
		return pack(o.configured)
	case "makerConfigs":
		return pack(uint32(100), true, false, true)
	case "seq":
		return pack(big.NewInt(o.seq))
	case "getPairMap":
		return pack([]uint32{7, 9, 12}, []uint16{1, 2, 2<<8 | 8})
	case "getPairMapHash":
		return pack(o.hash)
	case "getPrice":
		if o.revert != nil {
			return nil, o.revert
		}
		return pack(struct {
			BaseTick    *big.Int
			SignedBlock uint32
			Signer      common.Address
		}{big.NewInt(0xabcdef), 4321, recipient})
	}
	return nil, fmt.Errorf("unexpected call %s", method.Name)
}

func TestOracleReads(t *testing.T) {
	want, err := oracle.NewPairMap(56, oracleAddress, maker, 3, []oracle.PairLocation{
		{PairID: 7, Slot: 0, Position: 0}, {PairID: 9, Slot: 0, Position: 1}, {PairID: 12, Slot: 2, Position: 7},
	})
	if err != nil {
		t.Fatal(err)
	}
	chain := &oracleChain{t: t, configured: oracleAddress, seq: 3, hash: want.Hash}
	c := newClient(t, &rpcTestAPI{call: chain.call})
	ctx := context.Background()

	if got, err := c.Oracle(ctx, nil); err != nil || got != oracleAddress {
		t.Fatalf("oracle = %s, %v", got, err)
	}
	if enabled, err := c.OracleEnabled(ctx, maker, nil); err != nil || !enabled {
		t.Fatalf("enabled = %v, %v", enabled, err)
	}
	if seq, err := c.OraclePairMapSeq(ctx, maker, big.NewInt(9)); err != nil || seq != 3 {
		t.Fatalf("seq = %d, %v", seq, err)
	}
	m, err := c.OraclePairMap(ctx, maker, nil)
	if err != nil {
		t.Fatal(err)
	}
	if m.Hash != want.Hash || m.Seq != 3 || m.ChainID != 56 || m.Oracle != oracleAddress || m.Maker != maker || len(m.Pairs) != 3 {
		t.Fatalf("pair map = %+v", m)
	}
	if location, ok := m.Location(12); !ok || location.Slot != 2 || location.Position != 7 {
		t.Fatalf("pair 12 at %+v", location)
	}
	price, err := c.OraclePrice(ctx, maker, 7, nil)
	if err != nil || price != (oracle.Price{BaseTick: 0xabcdef, SignedBlock: 4321, Signer: recipient}) {
		t.Fatalf("price = %+v, %v", price, err)
	}

	// The map changed between the reads: the stored hash no longer matches.
	chain.hash = common.HexToHash("0x01")
	if _, err := c.OraclePairMap(ctx, maker, nil); err == nil {
		t.Fatal("stale pair map accepted")
	}
	chain.seq = 0
	if _, err := c.OraclePairMap(ctx, maker, nil); !errors.Is(err, ErrNoOraclePairMap) {
		t.Fatalf("maker without a map: %v", err)
	}
	chain.configured = common.Address{}
	for name, read := range map[string]func() error{
		"seq":   func() error { _, err := c.OraclePairMapSeq(ctx, maker, nil); return err },
		"map":   func() error { _, err := c.OraclePairMap(ctx, maker, nil); return err },
		"price": func() error { _, err := c.OraclePrice(ctx, maker, 7, nil); return err },
	} {
		if err := read(); !errors.Is(err, ErrOracleNotConfigured) {
			t.Errorf("%s without an Oracle: %v", name, err)
		}
	}
}

func TestOracleRevertsAreNamed(t *testing.T) {
	for name, definition := range map[string]abi.ABI{
		"InvalidSeq":             oracleABI,
		"NoFreshPriceSlot":       oracleABI,
		"OraclePriceOutOfBounds": oracleExtensionABI,
	} {
		custom := definition.Errors[name]
		values := make([]any, len(custom.Inputs))
		for i := range values {
			values[i] = big.NewInt(int64(i + 2))
		}
		arguments, err := custom.Inputs.Pack(values...)
		if err != nil {
			t.Fatal(err)
		}
		data := hexutil.Encode(append(custom.ID[:4], arguments...))
		var revert *RevertError
		if err := ParseRevert(rpcFailure{"execution reverted", data}); !errors.As(err, &revert) || revert.Name != name || len(revert.Arguments) != len(values) {
			t.Errorf("%s parsed as %v", name, err)
		}
	}
	chain := &oracleChain{t: t, configured: oracleAddress, seq: 3}
	custom := oracleABI.Errors["InvalidFrameSigner"]
	chain.revert = rpcFailure{"execution reverted", hexutil.Encode(custom.ID[:4])}
	_, err := newClient(t, &rpcTestAPI{call: chain.call}).OraclePrice(context.Background(), maker, 7, nil)
	var revert *RevertError
	if !errors.As(err, &revert) || revert.Name != "InvalidFrameSigner" {
		t.Fatalf("Oracle read revert = %v", err)
	}
}

func TestSetOraclePairMapSendsTheSignedMapToTheOracle(t *testing.T) {
	m, err := oracle.NewPairMap(56, oracleAddress, maker, 1, []oracle.PairLocation{{PairID: 7}})
	if err != nil {
		t.Fatal(err)
	}
	signature := make([]byte, 65)
	signature[64] = 27
	api := &rpcTestAPI{}
	c := newClient(t, api)
	tx, err := c.SetOraclePairMap(testOpts(t), m, signature)
	if err != nil {
		t.Fatal(err)
	}
	want, err := oracle.SetPairMapCalldata(m, signature)
	if err != nil {
		t.Fatal(err)
	}
	if api.sendCount() != 1 || *tx.To() != oracleAddress || string(tx.Data()) != string(want) {
		t.Fatalf("sent %d transactions; to=%s", api.sendCount(), tx.To())
	}
	other, err := oracle.NewPairMap(97, oracleAddress, maker, 1, []oracle.PairLocation{{PairID: 7}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.SetOraclePairMap(testOpts(t), other, signature); err == nil {
		t.Fatal("map of another chain accepted")
	}
	if _, err := c.SetOraclePairMap(testOpts(t), oracle.PairMap{ChainID: 56}, signature); err == nil {
		t.Fatal("zero map accepted")
	}
	if _, err := c.SetOraclePairMap(testOpts(t), m, signature[:64]); err == nil {
		t.Fatal("short signature accepted")
	}
}
