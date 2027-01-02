package oracle

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"slices"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/frame"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
)

var (
	domainTypeHash     = crypto.Keccak256([]byte("EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)"))
	domainNameHash     = crypto.Keccak256([]byte("Takapu Oracle"))
	domainVersionHash  = crypto.Keccak256([]byte("1"))
	pairMapTypeHash    = crypto.Keccak256([]byte("PairMap(address maker,uint256 seq,uint32[] pairIds,uint16[] locations)"))
	priceBatchTypeHash = crypto.Keccak256([]byte("PriceBatch(address maker,bytes32 pairMapHash,uint256[] packedPrices)"))
)

// digest wraps a struct hash in the Oracle's EIP-712 domain.
func (m PairMap) digest(structHash []byte) common.Hash {
	separator := crypto.Keccak256(
		domainTypeHash, domainNameHash, domainVersionHash,
		word(m.ChainID), common.LeftPadBytes(m.Oracle[:], 32),
	)
	return crypto.Keccak256Hash([]byte{0x19, 0x01}, separator, structHash)
}

// Digest returns the EIP-712 digest that authorizes setting this map as
// version Seq. It matches the Oracle's pairMapDigest view.
func (m PairMap) Digest() (common.Hash, error) {
	if m.byPair == nil {
		return common.Hash{}, errors.New("oracle: pair map is not initialized")
	}
	ids, locations := m.Encode()
	idWords := make([]byte, 0, 32*len(ids))
	locationWords := make([]byte, 0, 32*len(ids))
	for i := range ids {
		idWords = append(idWords, word(uint64(ids[i]))...)
		locationWords = append(locationWords, word(uint64(locations[i]))...)
	}
	return m.digest(crypto.Keccak256(
		pairMapTypeHash, common.LeftPadBytes(m.Maker[:], 32), word(m.Seq),
		crypto.Keccak256(idWords), crypto.Keccak256(locationWords),
	)), nil
}

// PriceBatchDigest returns the EIP-712 digest that authorizes writing words
// under this map. It matches the Oracle's priceBatchDigest view while this map
// is the current one; any later setPairMap invalidates the signature.
func (m PairMap) PriceBatchDigest(words []*big.Int) (common.Hash, error) {
	if m.byPair == nil {
		return common.Hash{}, errors.New("oracle: pair map is not initialized")
	}
	if len(words) == 0 {
		return common.Hash{}, errors.New("oracle: price batch must hold at least one slot word")
	}
	packed := make([]byte, 0, 32*len(words))
	for _, w := range words {
		if w == nil || w.Sign() < 0 || w.BitLen() > 256 {
			return common.Hash{}, errors.New("oracle: slot word must be a uint256")
		}
		packed = append(packed, w.FillBytes(make([]byte, 32))...)
	}
	return m.digest(crypto.Keccak256(
		priceBatchTypeHash, common.LeftPadBytes(m.Maker[:], 32), m.Hash[:],
		crypto.Keccak256(packed),
	)), nil
}

// SignPairMap signs this map with the maker's frame signer and returns a
// 65-byte signature with v=27/28 after checking that it recovers to the signer.
func SignPairMap(ctx context.Context, m PairMap, signer frame.Signer) ([]byte, error) {
	d, err := m.Digest()
	if err != nil {
		return nil, err
	}
	return sign(ctx, d, signer)
}

// SignPrices signs slot words under m with the maker's frame signer and returns
// a 65-byte signature with v=27/28 after checking that it recovers to the signer.
func SignPrices(ctx context.Context, m PairMap, words []*big.Int, signer frame.Signer) ([]byte, error) {
	d, err := m.PriceBatchDigest(words)
	if err != nil {
		return nil, err
	}
	return sign(ctx, d, signer)
}

func sign(ctx context.Context, d common.Hash, signer frame.Signer) ([]byte, error) {
	if ctx == nil {
		return nil, errors.New("oracle: context is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if signer == nil {
		return nil, errors.New("oracle: signer is nil")
	}
	expected := signer.Address()
	if expected == (common.Address{}) {
		return nil, errors.New("oracle: signer address is zero")
	}
	raw, err := signer.SignDigest(ctx, d)
	if err != nil {
		return nil, fmt.Errorf("oracle: sign digest: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sig, err := frame.NormalizeSignature(raw)
	if err != nil {
		return nil, err
	}
	recoverable := slices.Clone(sig)
	recoverable[64] -= 27
	pub, err := crypto.SigToPub(d[:], recoverable)
	if err != nil {
		return nil, fmt.Errorf("oracle: recover signer: %w", err)
	}
	if crypto.PubkeyToAddress(*pub) != expected {
		return nil, errors.New("oracle: recovered signer does not match the signer's address")
	}
	return sig, nil
}
