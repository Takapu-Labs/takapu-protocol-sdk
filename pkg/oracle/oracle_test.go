package oracle

import (
	"context"
	"crypto/ecdsa"
	"encoding/hex"
	"math/big"
	"slices"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
)

var (
	testOracle = common.HexToAddress("0x1111111111111111111111111111111111111111")
	testMaker  = common.HexToAddress("0x2222222222222222222222222222222222222222")
	testPairs  = []PairLocation{{PairID: 7, Slot: 0, Position: 0}, {PairID: 9, Slot: 0, Position: 1}, {PairID: 12, Slot: 2, Position: 7}}
)

type keySigner struct{ key *ecdsa.PrivateKey }

func (s keySigner) Address() common.Address { return crypto.PubkeyToAddress(s.key.PublicKey) }

func (s keySigner) SignDigest(_ context.Context, d common.Hash) ([]byte, error) {
	return crypto.Sign(d[:], s.key)
}

func testMap(t *testing.T) PairMap {
	t.Helper()
	m, err := NewPairMap(56, testOracle, testMaker, 3, testPairs)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// The expected values were computed with `cast abi-encode` and `cast keccak`,
// independently of this package.
func TestHashesMatchIndependentVectors(t *testing.T) {
	m := testMap(t)
	if got, want := m.Hash.Hex(), "0x18f3717987abe12d0e2cf46c0b5af15e377e3380565666d2cd502239127bfbdf"; got != want {
		t.Fatalf("pair map hash = %s, want %s", got, want)
	}
	d, err := m.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if got, want := d.Hex(), "0x301cf311696f18d3bbbf85ae2c0b10aa49c483bb85e306954bff06ccb2e620fd"; got != want {
		t.Fatalf("pair map digest = %s, want %s", got, want)
	}
	w0, err := PackSlot(0, 1000, [SlotPairs]uint32{100, 200})
	if err != nil {
		t.Fatal(err)
	}
	w2, err := PackSlot(2, 1000, [SlotPairs]uint32{7: MaxTick})
	if err != nil {
		t.Fatal(err)
	}
	if w0.String() != "61897003808943425410878668800" ||
		w2.String() != "115792082335569848633007197573932045576244532214531591869071028849683873136642" {
		t.Fatalf("slot words = %s, %s", w0, w2)
	}
	d, err = m.PriceBatchDigest([]*big.Int{w0, w2})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := d.Hex(), "0xfe4a2c4c4b7fa5fcb3d5ea72a85ace32d6a4fbc543d83e41d47affe22a0a248a"; got != want {
		t.Fatalf("price batch digest = %s, want %s", got, want)
	}
	uuid := StreamUUID(56, testMaker, 2)
	if got, want := hex.EncodeToString(uuid[:]), "dc6c58c569725eb735808e6a"+"00000002"; got != want {
		t.Fatalf("stream uuid = %s, want %s", got, want)
	}
}

func TestPackSlotLayoutAndRoundTrip(t *testing.T) {
	ticks := [SlotPairs]uint32{0xaabbcc, 1, 2, 3, 4, 5, 6, 0x112233}
	w, err := PackSlot(3, 0x01020304, ticks)
	if err != nil {
		t.Fatal(err)
	}
	var buf [32]byte
	w.FillBytes(buf[:])
	if got, want := hex.EncodeToString(buf[:]), "112233"+"000006"+"000005"+"000004"+"000003"+"000002"+"000001"+"aabbcc"+"01020304"+"000000"+"03"; got != want {
		t.Fatalf("slot word = %s, want %s", got, want)
	}
	slot, signedBlock, got, err := UnpackSlot(w)
	if err != nil || slot != 3 || signedBlock != 0x01020304 || got != ticks {
		t.Fatalf("unpack = %d %d %v %v", slot, signedBlock, got, err)
	}
	if _, err := PackSlot(0, 0, ticks); err == nil {
		t.Fatal("zero signed block accepted")
	}
	if _, err := PackSlot(0, 1, [SlotPairs]uint32{MaxTick + 1}); err == nil {
		t.Fatal("tick above uint24 accepted")
	}
	if _, _, _, err := UnpackSlot(new(big.Int).Or(w, big.NewInt(1<<8))); err == nil {
		t.Fatal("reserved bits accepted")
	}
	if _, _, _, err := UnpackSlot(new(big.Int).Lsh(big.NewInt(1), 256)); err == nil {
		t.Fatal("257-bit word accepted")
	}
}

func TestNewPairMapValidatesLikeTheContract(t *testing.T) {
	m := testMap(t)
	ids, locations := m.Encode()
	if !slices.Equal(ids, []uint32{7, 9, 12}) || !slices.Equal(locations, []uint16{1, 2, 2<<8 | 8}) {
		t.Fatalf("encode = %v %v", ids, locations)
	}
	if got := m.SlotPairs(2); got != [SlotPairs]uint32{7: 12} {
		t.Fatalf("slot 2 = %v", got)
	}
	if !slices.Equal(m.Slots(), []uint8{0, 2}) {
		t.Fatalf("slots = %v", m.Slots())
	}
	tooMany := make([]PairLocation, MaxPairs+1)
	for i := range tooMany {
		tooMany[i] = PairLocation{PairID: uint32(i + 1), Slot: uint8(i / SlotPairs), Position: uint8(i % SlotPairs)}
	}
	cases := map[string]struct {
		chain  uint64
		oracle common.Address
		seq    uint64
		pairs  []PairLocation
	}{
		"chain":     {0, testOracle, 1, testPairs},
		"oracle":    {56, common.Address{}, 1, testPairs},
		"seq":       {56, testOracle, 0, testPairs},
		"empty":     {56, testOracle, 1, nil},
		"too many":  {56, testOracle, 1, tooMany},
		"pair zero": {56, testOracle, 1, []PairLocation{{PairID: 0}}},
		"position":  {56, testOracle, 1, []PairLocation{{PairID: 1, Position: SlotPairs}}},
		"dup pair":  {56, testOracle, 1, []PairLocation{{PairID: 1}, {PairID: 1, Position: 1}}},
		"dup place": {56, testOracle, 1, []PairLocation{{PairID: 1, Slot: 4, Position: 2}, {PairID: 2, Slot: 4, Position: 2}}},
	}
	for name, c := range cases {
		if _, err := NewPairMap(c.chain, c.oracle, testMaker, c.seq, c.pairs); err == nil {
			t.Errorf("%s: invalid map accepted", name)
		}
	}
	if _, err := NewPairMap(56, testOracle, testMaker, 1, tooMany[:MaxPairs]); err != nil {
		t.Fatalf("%d pairs rejected: %v", MaxPairs, err)
	}
}

func TestGroupsDecideWhichPairsGoTogether(t *testing.T) {
	m, err := NewPairMap(56, testOracle, testMaker, 1, []PairLocation{
		{PairID: 1, Slot: 0, Position: 0},
		{PairID: 2, Slot: 0, Position: 1},
		{PairID: 3, Slot: 1, Position: 0},
		{PairID: 4, Slot: 5, Position: 3},
		{PairID: 5, Slot: 9, Position: 0},
	})
	if err != nil {
		t.Fatal(err)
	}
	// By default every slot is its own stream.
	s, err := m.StreamOf([]uint32{2, 1})
	if err != nil || s.ID != 0 || !slices.Equal(s.Slots, []uint8{0}) {
		t.Fatalf("default stream = %+v, %v", s, err)
	}
	for name, ids := range map[string][]uint32{
		"missing pair": {1}, "two groups": {1, 2, 3}, "unknown pair": {1, 2, 99}, "duplicate": {1, 2, 2}, "none": nil,
	} {
		if _, err := m.StreamOf(ids); err == nil {
			t.Errorf("%s accepted", name)
		}
	}

	grouped, err := m.WithGroups([]uint8{5, 1})
	if err != nil {
		t.Fatal(err)
	}
	if grouped.Hash != m.Hash {
		t.Fatal("grouping changed the on-chain hash")
	}
	s, err = grouped.StreamOf([]uint32{4, 3})
	if err != nil || s.ID != 1 || !slices.Equal(s.Slots, []uint8{1, 5}) {
		t.Fatalf("grouped stream = %+v, %v", s, err)
	}
	if _, err := grouped.StreamOf([]uint32{3}); err == nil || !strings.Contains(err.Error(), "as a whole") {
		t.Fatalf("partial group: %v", err)
	}
	if got := grouped.Streams(); len(got) != 3 || got[0].ID != 0 || got[1].ID != 1 || got[2].ID != 9 {
		t.Fatalf("streams = %+v", got)
	}
	// The original map is unchanged.
	if s, err := m.StreamOf([]uint32{3}); err != nil || s.ID != 1 || len(s.Slots) != 1 {
		t.Fatalf("original map changed: %+v, %v", s, err)
	}
	for name, groups := range map[string][][]uint8{
		"empty group": {{}}, "unused slot": {{0, 7}}, "slot twice": {{0, 1}, {1, 5}}, "slot repeated": {{0, 0}},
	} {
		if _, err := m.WithGroups(groups...); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	if _, err := (PairMap{}).WithGroups(); err == nil {
		t.Fatal("zero map accepted")
	}
}

func TestSigningRecoversToTheSigner(t *testing.T) {
	key, err := crypto.HexToECDSA("4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318")
	if err != nil {
		t.Fatal(err)
	}
	signer := keySigner{key}
	m := testMap(t)
	w, err := PackSlot(0, 1000, [SlotPairs]uint32{100, 200})
	if err != nil {
		t.Fatal(err)
	}
	for name, run := range map[string]func() ([]byte, common.Hash){
		"pair map": func() ([]byte, common.Hash) {
			sig, err := SignPairMap(t.Context(), m, signer)
			if err != nil {
				t.Fatal(err)
			}
			d, _ := m.Digest()
			return sig, d
		},
		"prices": func() ([]byte, common.Hash) {
			sig, err := SignPrices(t.Context(), m, []*big.Int{w}, signer)
			if err != nil {
				t.Fatal(err)
			}
			d, _ := m.PriceBatchDigest([]*big.Int{w})
			return sig, d
		},
	} {
		sig, d := run()
		if len(sig) != 65 || (sig[64] != 27 && sig[64] != 28) {
			t.Fatalf("%s: signature form %x", name, sig)
		}
		raw := slices.Clone(sig)
		raw[64] -= 27
		pub, err := crypto.SigToPub(d[:], raw)
		if err != nil || crypto.PubkeyToAddress(*pub) != signer.Address() {
			t.Fatalf("%s: recovered wrong signer: %v", name, err)
		}
	}
	if _, err := SignPrices(t.Context(), m, nil, signer); err == nil {
		t.Fatal("empty batch signed")
	}
	if _, err := SignPrices(t.Context(), PairMap{}, []*big.Int{w}, signer); err == nil {
		t.Fatal("zero map signed")
	}
	if _, err := SignPairMap(t.Context(), m, nil); err == nil {
		t.Fatal("nil signer accepted")
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := SignPairMap(canceled, m, signer); err == nil {
		t.Fatal("canceled context accepted")
	}
}

func TestCalldataSelectsTheOracleEntryPoints(t *testing.T) {
	m := testMap(t)
	sig := make([]byte, 65)
	w, _ := PackSlot(0, 1000, [SlotPairs]uint32{100, 200})
	data, err := UpdatePricesCalldata(testMaker, []*big.Int{w}, sig)
	if err != nil {
		t.Fatal(err)
	}
	// cast sig "updatePrices(address,uint256[],bytes)"
	if got := hex.EncodeToString(data[:4]); got != hex.EncodeToString(crypto.Keccak256([]byte("updatePrices(address,uint256[],bytes)"))[:4]) {
		t.Fatalf("updatePrices selector = %s", got)
	}
	values, err := ABI().Methods["updatePrices"].Inputs.Unpack(data[4:])
	if err != nil || values[0].(common.Address) != testMaker || values[1].([]*big.Int)[0].Cmp(w) != 0 {
		t.Fatalf("updatePrices arguments = %v, %v", values, err)
	}
	data, err = SetPairMapCalldata(m, sig)
	if err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(data[:4]); got != hex.EncodeToString(crypto.Keccak256([]byte("setPairMap(address,uint256,uint32[],uint16[],bytes)"))[:4]) {
		t.Fatalf("setPairMap selector = %s", got)
	}
	if _, err := UpdatePricesCalldata(testMaker, []*big.Int{w}, sig[:64]); err == nil {
		t.Fatal("short signature accepted")
	}
	if _, err := UpdatePricesCalldata(testMaker, nil, sig); err == nil {
		t.Fatal("empty batch accepted")
	}
}
