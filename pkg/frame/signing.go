package frame

import (
	"context"
	"errors"
	"fmt"
	"math/big"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/internal/signature"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
)

// SignedFrame carries a compact quote, maker and EIP-712 signature.
// Constructing it does not verify signer identity; use VerifySignature for that.
// Signature contains r||s||v and may be modified by the caller. Signing helpers
// produce v=27/28; NormalizeSignature also accepts and converts v=0/1.
type SignedFrame struct {
	Frame     CompactFrame
	Maker     common.Address
	Signature []byte
}

// SigningDomain identifies the chain and Protocol proxy for EIP-712.
// Protocol must be the proxy address, not an implementation address.
type SigningDomain struct {
	ChainID  uint64
	Protocol common.Address
}

// Signer signs a raw EIP-712 digest without a personal_sign prefix. The signer
// owns private-key storage and must honor context cancellation. Address returns
// the expected recovery address; SignDigest returns a 65-byte low-s signature
// with v=0/1 or v=27/28.
type Signer interface {
	Address() common.Address
	SignDigest(ctx context.Context, digest common.Hash) ([]byte, error)
}

var (
	domainTypeHash    = crypto.Keccak256Hash([]byte("EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)"))
	frameTypeHash     = crypto.Keccak256Hash([]byte("UpdateFrame(bytes32 header,bytes32 bidLevels,bytes32 askLevels,address maker)"))
	domainNameHash    = crypto.Keccak256Hash([]byte("Takapu Protocol"))
	domainVersionHash = crypto.Keccak256Hash([]byte("1"))
)

func validateDomain(d SigningDomain) error {
	if d.ChainID == 0 {
		return errors.New("frame: chain ID must be positive")
	}
	if d.Protocol == (common.Address{}) {
		return errors.New("frame: protocol must be a nonzero proxy address")
	}
	return nil
}

func digest(d SigningDomain, maker common.Address, f CompactFrame) common.Hash {
	separator := crypto.Keccak256(
		domainTypeHash[:],
		domainNameHash[:],
		domainVersionHash[:],
		common.LeftPadBytes(new(big.Int).SetUint64(d.ChainID).Bytes(), 32),
		common.LeftPadBytes(d.Protocol[:], 32),
	)
	payload := crypto.Keccak256(
		frameTypeHash[:],
		f.Header[:],
		f.BidLevels[:],
		f.AskLevels[:],
		common.LeftPadBytes(maker[:], 32),
	)
	return crypto.Keccak256Hash([]byte{0x19, 0x01}, separator, payload)
}

// SigningDigest validates a compact frame and returns its maker-bound
// EIP-712 digest. No personal-message prefix is applied.
func SigningDigest(domain SigningDomain, maker common.Address, value CompactFrame) (common.Hash, error) {
	if err := validateDomain(domain); err != nil {
		return common.Hash{}, err
	}
	if maker == (common.Address{}) {
		return common.Hash{}, errors.New("frame: maker is zero")
	}
	if err := ValidateCompactFrame(value); err != nil {
		return common.Hash{}, err
	}
	return digest(domain, maker, value), nil
}

// NormalizeSignature copies a canonical low-s 65-byte r||s||v signature and
// normalizes v=0/1 or 27/28 to 27/28. It does not establish signer identity.
func NormalizeSignature(sig []byte) ([]byte, error) {
	return signature.Frame.Normalize(sig)
}

// VerifySignature verifies a canonical quote and its offline signer identity.
// It does not establish that expectedSigner is currently authorized on-chain.
func VerifySignature(domain SigningDomain, value SignedFrame, expectedSigner common.Address) error {
	d, err := SigningDigest(domain, value.Maker, value.Frame)
	if err != nil {
		return err
	}
	_, err = signature.Frame.Verify(d, value.Signature, expectedSigner)
	return err
}

// SignFrame signs a validated calldata frame, validates the recovered signer,
// and returns a signature with v=27/28. Storage frames with filled counters or
// landedBlock set are rejected. The signer owns any private-key handling.
func SignFrame(ctx context.Context, domain SigningDomain, maker common.Address, value CompactFrame, signer Signer) (SignedFrame, error) {
	expected, err := signingAddress(ctx, signer)
	if err != nil {
		return SignedFrame{}, err
	}
	d, err := SigningDigest(domain, maker, value)
	if err != nil {
		return SignedFrame{}, err
	}
	sig, err := signDigest(ctx, signer, expected, d)
	if err != nil {
		return SignedFrame{}, err
	}
	return SignedFrame{Frame: value, Maker: maker, Signature: sig}, nil
}

func signingAddress(ctx context.Context, signer Signer) (common.Address, error) {
	if ctx == nil {
		return common.Address{}, errors.New("frame: context is nil")
	}
	if err := ctx.Err(); err != nil {
		return common.Address{}, err
	}
	return signature.Frame.Address(signer)
}

func signDigest(ctx context.Context, signer Signer, expected common.Address, d common.Hash) ([]byte, error) {
	sig, err := signer.SignDigest(ctx, d)
	if err != nil {
		return nil, fmt.Errorf("frame: sign digest: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return signature.Frame.Verify(d, sig, expected)
}
