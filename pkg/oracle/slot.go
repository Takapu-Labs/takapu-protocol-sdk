package oracle

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/frame"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
)

// MaxTick is the largest base tick a price slot can hold.
const MaxTick = frame.MaxTick

// Price is one pair's stored Oracle price. A zero BaseTick means the pair has
// no Oracle price and the protocol uses the maker's signed frame as is.
type Price struct {
	BaseTick    uint32
	SignedBlock uint32
	Signer      common.Address
}

// PackSlot builds the 256-bit word that rewrites one price slot:
//
//	bits   0..7    slot
//	bits   8..31   reserved, zero
//	bits  32..63   signedBlock
//	bits  64+24p.. base tick of position p, 24 bits each
//
// All eight positions are written together and share signedBlock. A zero tick
// leaves that pair without an Oracle price.
func PackSlot(slot uint8, signedBlock uint32, ticks [SlotPairs]uint32) (*big.Int, error) {
	if signedBlock == 0 {
		return nil, errors.New("oracle: signed block must be positive")
	}
	var buf [32]byte
	buf[31] = slot
	binary.BigEndian.PutUint32(buf[24:28], signedBlock)
	for position, tick := range ticks {
		if tick > MaxTick {
			return nil, fmt.Errorf("oracle: tick %d at position %d exceeds uint24", tick, position)
		}
		i := 21 - 3*position
		buf[i], buf[i+1], buf[i+2] = byte(tick>>16), byte(tick>>8), byte(tick)
	}
	return new(big.Int).SetBytes(buf[:]), nil
}

// UnpackSlot reverses PackSlot and rejects words with reserved bits set.
func UnpackSlot(value *big.Int) (slot uint8, signedBlock uint32, ticks [SlotPairs]uint32, err error) {
	if value == nil || value.Sign() < 0 || value.BitLen() > 256 {
		return 0, 0, ticks, errors.New("oracle: slot word must be a uint256")
	}
	var buf [32]byte
	value.FillBytes(buf[:])
	if buf[28] != 0 || buf[29] != 0 || buf[30] != 0 {
		return 0, 0, ticks, errors.New("oracle: slot word has reserved bits set")
	}
	for position := range ticks {
		i := 21 - 3*position
		ticks[position] = uint32(buf[i])<<16 | uint32(buf[i+1])<<8 | uint32(buf[i+2])
	}
	return buf[31], binary.BigEndian.Uint32(buf[24:28]), ticks, nil
}

// StreamUUID returns the quote stream identifier of a maker's slot group: the
// first 12 bytes of keccak256(abi.encode(uint256 chainID, address maker))
// followed by the big-endian stream number. Marketstream accepts an identifier
// only from the maker its prefix belongs to.
func StreamUUID(chainID uint64, maker common.Address, stream uint32) [16]byte {
	var out [16]byte
	prefix := crypto.Keccak256(word(chainID), common.LeftPadBytes(maker[:], 32))
	copy(out[:12], prefix)
	binary.BigEndian.PutUint32(out[12:], stream)
	return out
}
