package quote

import (
	"math/big"
	"slices"
	"testing"

	"github.com/ethereum/go-ethereum/common"
)

func TestWholeSlot(t *testing.T) {
	const maxTick = 0xffffff
	s := Layout{255: {1, 2, 3, 4, 5, 6, 7, 8}}
	ticks := map[uint32]uint32{}
	for i := range 8 {
		id := uint32(i + 1)

		ticks[id] = maxTick
	}
	word, err := s.Pack(255, 123, ticks)
	if err != nil || word.BitLen() != 256 || word.Uint64() != 123<<32|255 {
		t.Fatalf("incorrect slot: %v %v", word, err)
	}
	slot, block, prices, err := Unpack(word)
	if err != nil || slot != 255 || block != 123 {
		t.Fatal(slot, block, err)
	}
	for pos := range 8 {
		if prices[pos] != maxTick {
			t.Fatal(pos)
		}
		if v := new(big.Int).Rsh(word, uint(64+24*pos)).Uint64() & maxTick; v != maxTick {
			t.Fatal(pos)
		}
	}
	ticks[9] = 100
	if _, err = s.Pack(255, 123, ticks); err == nil {
		t.Fatal("accepted mixed slots")
	}
	delete(ticks, 9)
	delete(ticks, 3)
	if _, err = s.Pack(255, 123, ticks); err == nil {
		t.Fatal("accepted partial slot")
	}
}

func TestIndependentQuoteSeq(t *testing.T) {
	a, b := NewStream(31337, common.Address{}, 0), NewStream(31337, common.Address{}, 1)
	a.lastIssued = 1 << 62
	first := a.Next([]byte{1}, 100)
	second := b.Next([]byte{2}, 100)
	cancel := a.Next(nil, 100)
	if first.Seq != 1<<62+1 || second.Seq == 0 || second.Seq >= first.Seq || first.UUID == second.UUID || cancel.UUID != first.UUID || cancel.Seq != first.Seq+1 {
		t.Fatal("stream isolation or sequence failure")
	}
}

func TestLocations(t *testing.T) {
	l := Layout{255: {7: 1}, 0: {2, 3}}
	ids, loc, err := l.Encode()
	if err != nil || !slices.Equal(ids, []uint32{1, 2, 3}) || !slices.Equal(loc, []uint16{0xff08, 1, 2}) {
		t.Fatal(ids, loc, err)
	}
	l[1] = [8]uint32{2}
	if _, _, err = l.Encode(); err == nil {
		t.Fatal("accepted duplicate pair")
	}
}

// Compare a stalled provider with one estimate timing out while the
// independent nonce probe still completes normally.

// Compare with a fixed ABI word so matching encoder/decoder mistakes fail.
func TestSparseSlotABIWord(t *testing.T) {
	layout := Layout{0x42: {1, 0, 3, 0, 0, 0, 0, 8}}
	want, _ := new(big.Int).SetString("fedcba000000000000000000000000010203000000abcdef1234567800000042", 16)
	got, err := layout.Pack(0x42, 0x12345678, map[uint32]uint32{1: 0xabcdef, 3: 0x010203, 8: 0xfedcba})
	if err != nil || got.Cmp(want) != 0 {
		t.Fatal(got, err)
	}
	slot, head, prices, err := Unpack(want)
	if err != nil || slot != 0x42 || head != 0x12345678 || prices != [8]uint32{0xabcdef, 0, 0x010203, 0, 0, 0, 0, 0xfedcba} {
		t.Fatal(slot, head, prices, err)
	}
}

func TestExplicitZeroTicks(t *testing.T) {
	layout := Layout{3: {1, 2, 3}}
	for _, tc := range []struct {
		name  string
		ticks map[uint32]uint32
		want  [8]uint32
		valid bool
	}{
		{"one", map[uint32]uint32{1: 1, 2: 0, 3: 2}, [8]uint32{1, 0, 2}, true},
		{"multiple", map[uint32]uint32{1: 0, 2: 3, 3: 0}, [8]uint32{0, 3}, true},
		{"all", map[uint32]uint32{1: 0, 2: 0, 3: 0}, [8]uint32{}, true},
		{"max", map[uint32]uint32{1: 0xffffff, 2: 0, 3: 0xffffff}, [8]uint32{0xffffff, 0, 0xffffff}, true},
		{"missing", map[uint32]uint32{1: 0, 3: 0}, [8]uint32{}, false},
		{"extra zero", map[uint32]uint32{1: 0, 2: 0, 3: 0, 4: 0}, [8]uint32{}, false},
		{"wrong pair", map[uint32]uint32{1: 0, 2: 0, 4: 0}, [8]uint32{}, false},
		{"overflow", map[uint32]uint32{1: 0, 2: 0, 3: 1 << 24}, [8]uint32{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			word, err := layout.Pack(3, 42, tc.ticks)
			if (err == nil) != tc.valid {
				t.Fatal(word, err)
			}
			if err != nil {
				return
			}
			id, h, ticks, err := Unpack(word)
			if err != nil || id != 3 || h != 42 || ticks != tc.want {
				t.Fatal(id, h, ticks, err)
			}
		})
	}
}
