// Package quote defines offline pair placement, slot encoding, stream identity and signing windows.
package quote

import (
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"slices"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/crypto"
)

// Layout maps slot IDs to eight pair IDs. Zero means unused.
type Layout map[uint8][8]uint32

// Encode sorts 1..255 unique IDs and encodes locations as (slot << 8) | (position + 1).
func (l Layout) Encode() ([]uint32, []uint16, error) {
	locations, err := l.locations()
	if err != nil {
		return nil, nil, err
	}
	ids := slices.Sorted(maps.Keys(locations))
	loc := make([]uint16, len(ids))
	for i, id := range ids {
		loc[i] = locations[id]
	}
	return ids, loc, nil
}

// Matches compares pair locations regardless of the contract's array order.
func (l Layout) Matches(ids []uint32, positions []uint16) bool {
	locations, err := l.locations()
	if err != nil || len(ids) != len(positions) || len(ids) != len(locations) {
		return false
	}
	for i, id := range ids {
		if positions[i] == 0 || locations[id] != positions[i] {
			return false
		}
		delete(locations, id)
	}
	return true
}

func (l Layout) locations() (map[uint32]uint16, error) {
	locations := map[uint32]uint16{}
	for slot, pairs := range l {
		for i, id := range pairs {
			if id == 0 {
				continue
			}
			if locations[id] != 0 {
				return nil, fmt.Errorf("duplicate pair %d", id)
			}
			locations[id] = uint16(slot)<<8 | uint16(i+1)
		}
	}
	if len(locations) == 0 || len(locations) > 255 {
		return nil, errors.New("expected 1..255 pairs")
	}
	return locations, nil
}

// Pack requires an explicit tick for every mapped pair. Zero removes that
// Oracle override only when the signed word is written on chain. A missing
// key must never silently clear an existing price.
func (l Layout) Pack(slot uint8, head uint32, ticks map[uint32]uint32) (*big.Int, error) {
	if head == 0 || len(ticks) == 0 {
		return nil, errors.New("missing block or ticks")
	}
	var word [32]byte // Low eight bytes hold height and slot.
	binary.BigEndian.PutUint32(word[24:], head)
	word[31] = slot
	n := 0
	for pos, id := range l[slot] {
		if id == 0 {
			continue
		}
		tick, present := ticks[id]
		if !present || tick > 0xffffff {
			return nil, fmt.Errorf("missing or out-of-range tick for pair %d", id)
		}
		i := 21 - 3*pos
		word[i], word[i+1], word[i+2] = byte(tick>>16), byte(tick>>8), byte(tick)
		n++
	}
	if n != len(ticks) {
		return nil, errors.New("unexpected pair outside slot")
	}
	return new(big.Int).SetBytes(word[:]), nil
}

// Unpack decodes the contract's low byte, block and eight uint24 prices.
func Unpack(word *big.Int) (slot uint8, head uint32, ticks [8]uint32, err error) {
	if word == nil || word.Sign() < 0 || word.BitLen() > 256 || word.Uint64()&0xffffff00 != 0 {
		return 0, 0, ticks, errors.New("invalid slot word")
	}
	var buf [32]byte
	word.FillBytes(buf[:])
	for pos := range ticks {
		ticks[pos] = binary.BigEndian.Uint32(buf[21-3*pos:]) >> 8
	}
	return uint8(word.Uint64()), uint32(word.Uint64() >> 32), ticks, nil
}

// PairPlan pins both coordinates or preserves an existing location before grouping.
type PairPlan struct {
	ID             uint32
	Base           common.Address
	Group          string
	Slot, Position *uint8
}

// GroupName is the effective grouping key used for new placements.
func (p PairPlan) GroupName() string {
	if p.Group != "" {
		return "group:" + p.Group
	}
	return "base:" + p.Base.Hex()
}

// PlanSlots replaces the full map. Omitted pairs disappear. Pin moves explicitly. New pairs fill matching holes first.
func PlanSlots(ids []uint32, locations []uint16, desired []PairPlan) (Layout, error) {
	if len(ids) != len(locations) || len(desired) == 0 || len(desired) > 255 {
		return nil, errors.New("invalid pair map size")
	}
	old := make(map[uint32]uint16, len(ids))
	for i, id := range ids {
		loc := locations[i]
		if uint8(loc) < 1 || uint8(loc) > 8 {
			return nil, fmt.Errorf("invalid location for pair %d", id)
		}
		old[id] = loc
	}
	layout, groups := Layout{}, make(map[uint32]string, len(desired))
	var added []uint32
	for _, p := range desired {
		if p.ID == 0 || groups[p.ID] != "" {
			return nil, fmt.Errorf("invalid or duplicate pair %d", p.ID)
		}
		groups[p.ID] = p.GroupName()
		if (p.Slot == nil) != (p.Position == nil) {
			return nil, fmt.Errorf("pair %d requires both slot and position", p.ID)
		}
		loc := old[p.ID]
		slot, pos := uint8(loc>>8), uint8(loc)-1
		if p.Slot != nil {
			slot, pos = *p.Slot, *p.Position
		} else if loc == 0 {
			if p.Group == "" && p.Base == (common.Address{}) {
				return nil, fmt.Errorf("missing group or base for pair %d", p.ID)
			}
			added = append(added, p.ID)
			continue
		}
		if err := layout.place(p.ID, slot, pos); err != nil {
			return nil, err
		}
	}
	slices.Sort(added)
	for _, id := range added {
		slot, pos := layout.openPosition(groups[id], groups)
		if err := layout.place(id, slot, pos); err != nil {
			return nil, err
		}
	}
	return layout, nil
}

// place assigns a zero-based position without displacing an existing pair.
func (layout Layout) place(id uint32, slot, pos uint8) error {
	row := layout[slot]
	if pos >= 8 || row[pos] != 0 {
		return fmt.Errorf("invalid or occupied slot %d position %d for pair %d", slot, pos, id)
	}
	row[pos] = id
	layout[slot] = row
	return nil
}

// The 255-pair limit guarantees a free slot if no matching hole exists.
func (layout Layout) openPosition(group string, groups map[uint32]string) (uint8, uint8) {
	free := 256
	for i := range 256 {
		row, ok := layout[uint8(i)]
		if !ok {
			free = min(free, i)
			continue
		}
		pos := slices.Index(row[:], uint32(0))
		if pos >= 0 && !slices.ContainsFunc(row[:], func(v uint32) bool { return v != 0 && groups[v] != group }) {
			return uint8(i), uint8(pos)
		}
	}
	return uint8(free), 0
}

// StreamUUID takes the first 16 bytes of keccak256(abi.encode(uint256(chainID),address(maker),uint8(slot))).
func StreamUUID(chainID uint64, maker common.Address, slot uint8) string {
	var encoded [96]byte
	binary.BigEndian.PutUint64(encoded[24:32], chainID)
	copy(encoded[44:64], maker[:])
	encoded[95] = slot
	return hexutil.Encode(crypto.Keccak256(encoded[:])[:16])
}

// Stream serializes one chain, Maker and slot across reconnects, map changes and payer rotation.
type Stream struct {
	uuid       string
	lastIssued uint64
}

// NewStream starts an in-memory sequence for one chain, Maker and slot.
func NewStream(chainID uint64, maker common.Address, slot uint8) *Stream {
	return &Stream{uuid: StreamUUID(chainID, maker, slot)}
}

// Request carries a signed transaction or an empty cancellation with an inclusive block deadline.
type Request struct {
	UUID     string        `json:"uuid"`
	Seq      uint64        `json:"seq"`
	Tx       hexutil.Bytes `json:"tx"`
	Deadline uint64        `json:"maxBlockNumber"`
}

// Next borrows tx and issues max(UnixMicro, last+1). Serialize calls and pass nil for cancellation.
func (s *Stream) Next(tx []byte, deadline uint64) Request {
	s.lastIssued = max(uint64(time.Now().UnixMicro()), s.lastIssued+1)
	return Request{s.uuid, s.lastIssued, tx, deadline}
}

// MaxSignedBlockAge is the final block offset accepted by Oracle v1.
const MaxSignedBlockAge = 7

// Schedule aligns signing with Relayer snapshots. Epoch zero uses Unix time.
type Schedule struct {
	BufferMS    int64  `json:"buffer_ms,omitempty"` // Signing margin before the Relayer cutoff in milliseconds.
	EpochMS     int64  `json:"epoch_ms"`            // Unix milliseconds at a known interval boundary.
	IntervalMS  int64  `json:"interval_ms"`         // Milliseconds between snapshots.
	CutoffMS    int64  `json:"cutoff_ms"`           // Relayer cutoff offset within each interval, in milliseconds.
	ValidBlocks uint64 `json:"valid_blocks"`        // Number of eligible blocks after the signed head, from 1 to 7.
}

// Window separates the buffered signing cutoff from the inclusive block deadline.
type Window struct {
	CutoffMS uint64 // Exclusive Unix millisecond cutoff and window ID for GasPool.Acquire.
	Deadline uint64 // Inclusive maxBlockNumber for Stream.Next and Lease.Finish.
}

// Validate checks offsets, signing margin and validity of one to seven blocks before Next.
func (s Schedule) Validate() error {
	if s.BufferMS < 0 || s.BufferMS >= s.IntervalMS {
		return errors.New("invalid buffer_ms")
	}
	if s.IntervalMS > time.Hour.Milliseconds() || s.CutoffMS < 0 || s.CutoffMS >= s.IntervalMS || s.ValidBlocks < 1 || s.ValidBlocks > MaxSignedBlockAge {
		return errors.New("invalid snapshot schedule: require 0 <= cutoff_ms < interval_ms and valid_blocks in 1..7")
	}
	return nil
}

// Next returns the first buffered cutoff strictly after now and an inclusive head + ValidBlocks deadline.
func (s Schedule) Next(now time.Time, head uint64) Window {
	ms := now.UnixMilli()
	phase := (ms - s.EpochMS - s.CutoffMS + s.BufferMS) % s.IntervalMS
	if phase < 0 {
		phase += s.IntervalMS
	}
	return Window{CutoffMS: uint64(ms + s.IntervalMS - phase), Deadline: head + s.ValidBlocks}
}

// Closed checks only the signing cutoff. Verify block expiry separately.
func (w Window) Closed(now time.Time) bool { return uint64(now.UnixMilli()) >= w.CutoffMS }
