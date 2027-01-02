package oracle

import (
	"errors"
	"fmt"
	"math/big"
	"slices"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
)

const (
	// SlotPairs is the number of pair positions in one price slot.
	SlotPairs = 8
	// MaxPairs is the largest pair map the Oracle accepts.
	MaxPairs = 255
	// MaxSignedBlockAge is the number of blocks a price's signed block may trail
	// the block it lands in. Older prices are skipped by the Oracle.
	MaxSignedBlockAge = 7
)

// PairLocation places one pair at a position of a price slot.
type PairLocation struct {
	PairID   uint32
	Slot     uint8
	Position uint8 // 0 to SlotPairs-1.
}

// Stream identifies one group of slots and the quote stream that carries its
// updates. ID is the group's lowest slot; Slots is sorted ascending.
type Stream struct {
	ID    uint32
	Slots []uint8
}

// PairMap is one version of a maker's pair map together with the signing
// context of its Oracle. Construct it with NewPairMap, or read the current
// version with protocol.Client.OraclePairMap; the zero value is not usable.
// A PairMap is immutable and safe for concurrent use.
type PairMap struct {
	ChainID uint64
	Oracle  common.Address // Oracle proxy; the EIP-712 verifying contract.
	Maker   common.Address // Maker contract.
	Seq     uint64         // Version of this map; the first map has seq 1.
	Hash    common.Hash    // On-chain pairMapHash, bound into price signatures.
	Pairs   []PairLocation // In on-chain order.

	byPair map[uint32]PairLocation
	slots  map[uint8][SlotPairs]uint32
	groups map[uint8][]uint8 // slot -> sorted slots of its group
}

// NewPairMap validates a complete pair map with the Oracle's rules and computes
// its hash: 1 to MaxPairs pairs, nonzero unique pair IDs, positions below
// SlotPairs, and no two pairs at the same position of a slot. Every slot starts
// as its own group.
func NewPairMap(chainID uint64, oracle, maker common.Address, seq uint64, pairs []PairLocation) (PairMap, error) {
	if chainID == 0 {
		return PairMap{}, errors.New("oracle: chain ID must be positive")
	}
	if oracle == (common.Address{}) || maker == (common.Address{}) {
		return PairMap{}, errors.New("oracle: oracle and maker must be nonzero addresses")
	}
	if seq == 0 {
		return PairMap{}, errors.New("oracle: pair map seq must be positive")
	}
	if len(pairs) == 0 || len(pairs) > MaxPairs {
		return PairMap{}, fmt.Errorf("oracle: pair map must hold 1 to %d pairs", MaxPairs)
	}
	m := PairMap{
		ChainID: chainID, Oracle: oracle, Maker: maker, Seq: seq,
		Pairs:  slices.Clone(pairs),
		byPair: make(map[uint32]PairLocation, len(pairs)),
		slots:  make(map[uint8][SlotPairs]uint32),
		groups: make(map[uint8][]uint8),
	}
	for _, p := range m.Pairs {
		if p.PairID == 0 {
			return PairMap{}, errors.New("oracle: pair ID must be positive")
		}
		if p.Position >= SlotPairs {
			return PairMap{}, fmt.Errorf("oracle: pair %d position %d is outside the slot", p.PairID, p.Position)
		}
		if _, dup := m.byPair[p.PairID]; dup {
			return PairMap{}, fmt.Errorf("oracle: pair %d appears twice", p.PairID)
		}
		slot := m.slots[p.Slot]
		if other := slot[p.Position]; other != 0 {
			return PairMap{}, fmt.Errorf("oracle: pairs %d and %d share slot %d position %d", other, p.PairID, p.Slot, p.Position)
		}
		slot[p.Position] = p.PairID
		m.slots[p.Slot] = slot
		m.byPair[p.PairID] = p
		m.groups[p.Slot] = []uint8{p.Slot}
	}
	ids, locations := m.Encode()
	m.Hash = pairMapHash(seq, ids, locations)
	return m, nil
}

// DecodePairMap rebuilds a map from the parallel arrays returned by the
// Oracle's getPairMap and validates it like NewPairMap.
func DecodePairMap(chainID uint64, oracle, maker common.Address, seq uint64, pairIDs []uint32, locations []uint16) (PairMap, error) {
	if len(pairIDs) != len(locations) {
		return PairMap{}, errors.New("oracle: pair IDs and locations differ in length")
	}
	pairs := make([]PairLocation, len(pairIDs))
	for i, location := range locations {
		position := uint8(location)
		if position == 0 {
			return PairMap{}, fmt.Errorf("oracle: pair %d has no position", pairIDs[i])
		}
		pairs[i] = PairLocation{PairID: pairIDs[i], Slot: uint8(location >> 8), Position: position - 1}
	}
	return NewPairMap(chainID, oracle, maker, seq, pairs)
}

// WithGroups returns a copy in which each listed group of slots is updated
// together in one transaction. Slots that are not listed stay on their own.
// Every listed slot must be used by the map and may appear in one group only.
// Groups are local: they are not stored on-chain and do not change the hash.
func (m PairMap) WithGroups(groups ...[]uint8) (PairMap, error) {
	if m.byPair == nil {
		return PairMap{}, errors.New("oracle: pair map is not initialized")
	}
	next := make(map[uint8][]uint8, len(m.slots))
	for slot := range m.slots {
		next[slot] = []uint8{slot}
	}
	taken := make(map[uint8]bool)
	for _, group := range groups {
		if len(group) == 0 {
			return PairMap{}, errors.New("oracle: a slot group must not be empty")
		}
		sorted := slices.Clone(group)
		slices.Sort(sorted)
		for _, slot := range sorted {
			if _, used := m.slots[slot]; !used {
				return PairMap{}, fmt.Errorf("oracle: slot %d holds no pair", slot)
			}
			if taken[slot] {
				return PairMap{}, fmt.Errorf("oracle: slot %d is listed in more than one group", slot)
			}
			taken[slot] = true
		}
		for _, slot := range sorted {
			next[slot] = sorted
		}
	}
	m.groups = next
	return m, nil
}

// Encode returns the map as the parallel arrays used by the Oracle, in on-chain
// order. A location is slot<<8 | position+1.
func (m PairMap) Encode() (pairIDs []uint32, locations []uint16) {
	pairIDs = make([]uint32, len(m.Pairs))
	locations = make([]uint16, len(m.Pairs))
	for i, p := range m.Pairs {
		pairIDs[i] = p.PairID
		locations[i] = uint16(p.Slot)<<8 | uint16(p.Position) + 1
	}
	return pairIDs, locations
}

// Location reports where a pair is stored.
func (m PairMap) Location(pairID uint32) (PairLocation, bool) {
	p, ok := m.byPair[pairID]
	return p, ok
}

// Slots returns the slots that hold at least one pair, in ascending order.
func (m PairMap) Slots() []uint8 {
	out := make([]uint8, 0, len(m.slots))
	for slot := range m.slots {
		out = append(out, slot)
	}
	slices.Sort(out)
	return out
}

// SlotPairs returns the pair ID at each position of a slot; zero marks an
// empty position.
func (m PairMap) SlotPairs(slot uint8) [SlotPairs]uint32 {
	return m.slots[slot]
}

// Streams returns every group of the map, ordered by stream ID.
func (m PairMap) Streams() []Stream {
	var out []Stream
	for _, slot := range m.Slots() {
		if group := m.groups[slot]; group[0] == slot {
			out = append(out, Stream{ID: uint32(slot), Slots: slices.Clone(group)})
		}
	}
	return out
}

// StreamOf resolves the group that pairIDs make up. The pairs must be exactly
// the pairs of every slot in one group: a missing pair, an unknown pair, or
// pairs from two groups are errors.
func (m PairMap) StreamOf(pairIDs []uint32) (Stream, error) {
	if m.byPair == nil {
		return Stream{}, errors.New("oracle: pair map is not initialized")
	}
	if len(pairIDs) == 0 {
		return Stream{}, errors.New("oracle: no pairs given")
	}
	first, ok := m.byPair[pairIDs[0]]
	if !ok {
		return Stream{}, fmt.Errorf("oracle: pair %d is not in the pair map", pairIDs[0])
	}
	group := m.groups[first.Slot]
	given := make(map[uint32]bool, len(pairIDs))
	for _, id := range pairIDs {
		p, ok := m.byPair[id]
		if !ok {
			return Stream{}, fmt.Errorf("oracle: pair %d is not in the pair map", id)
		}
		if !slices.Contains(group, p.Slot) {
			return Stream{}, fmt.Errorf("oracle: pairs %d and %d belong to different slot groups; update each group separately or declare them together with WithGroups", pairIDs[0], id)
		}
		if given[id] {
			return Stream{}, fmt.Errorf("oracle: pair %d is given twice", id)
		}
		given[id] = true
	}
	for _, slot := range group {
		for _, id := range m.slots[slot] {
			if id != 0 && !given[id] {
				return Stream{}, fmt.Errorf("oracle: pair %d of slot %d is missing; a group is updated as a whole", id, slot)
			}
		}
	}
	return Stream{ID: uint32(group[0]), Slots: slices.Clone(group)}, nil
}

// word left-pads a number to one ABI word.
func word(n uint64) []byte {
	return new(big.Int).SetUint64(n).FillBytes(make([]byte, 32))
}

// pairMapHash is keccak256(abi.encode(uint256 seq, uint32[] pairIds, uint16[] locations)).
func pairMapHash(seq uint64, pairIDs []uint32, locations []uint16) common.Hash {
	n := uint64(len(pairIDs))
	buf := make([]byte, 0, 32*(5+2*n))
	buf = append(buf, word(seq)...)
	buf = append(buf, word(0x60)...)      // offset of pairIds
	buf = append(buf, word(0x80+32*n)...) // offset of locations
	buf = append(buf, word(n)...)
	for _, id := range pairIDs {
		buf = append(buf, word(uint64(id))...)
	}
	buf = append(buf, word(n)...)
	for _, location := range locations {
		buf = append(buf, word(uint64(location))...)
	}
	return crypto.Keccak256Hash(buf)
}
