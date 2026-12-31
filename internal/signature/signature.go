// Package signature checks SDK signer identity and the shared EIP-712 wire format.
package signature

import (
	"errors"
	"fmt"
	"math/big"
	"reflect"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
)

// Scope labels errors at the calling API boundary. Both domains enforce the same wire rules.
type Scope string

const (
	Frame  Scope = "frame"
	Oracle Scope = "oracle"
)

// Address validates an external signer, including a typed nil inside an
// interface, before calling its Address method.
func (scope Scope) Address(signer interface{ Address() common.Address }) (common.Address, error) {
	if signer == nil {
		return common.Address{}, errors.New(string(scope) + ": signer is nil")
	}
	rv := reflect.ValueOf(signer)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		if rv.IsNil() {
			return common.Address{}, errors.New(string(scope) + ": signer is nil")
		}
	}
	expected := signer.Address()
	if expected == (common.Address{}) {
		return common.Address{}, errors.New(string(scope) + ": signer address is zero")
	}
	return expected, nil
}

// recoverySignature validates a canonical Ethereum signature and copies it with a
// 0/1 recovery ID for ECDSA address recovery.
func (scope Scope) recoverySignature(sig []byte) ([]byte, error) {
	if len(sig) != 65 {
		return nil, errors.New(string(scope) + ": signature must contain exactly 65 bytes")
	}
	out := append([]byte(nil), sig...)
	switch out[64] {
	case 27, 28:
		out[64] -= 27
	case 0, 1:
	default:
		return nil, errors.New(string(scope) + ": signature recovery ID must be 0/1 or 27/28")
	}
	r := new(big.Int).SetBytes(out[:32])
	s := new(big.Int).SetBytes(out[32:64])
	if !crypto.ValidateSignatureValues(out[64], r, s, true) {
		return nil, errors.New(string(scope) + ": signature r/s are out of range or s is not low")
	}
	return out, nil
}

// Normalize returns an independent wire signature with a 27/28 recovery ID.
func (scope Scope) Normalize(sig []byte) ([]byte, error) {
	out, err := scope.recoverySignature(sig)
	if err != nil {
		return nil, err
	}
	out[64] += 27
	return out, nil
}

// Verify returns a fresh signature with v=27/28 only after matching
// the caller's expected address. The signed digest is never recomputed.
func (scope Scope) Verify(d common.Hash, raw []byte, expectedSigner common.Address) ([]byte, error) {
	if expectedSigner == (common.Address{}) {
		return nil, errors.New(string(scope) + ": expected signer is zero")
	}
	sig, err := scope.recoverySignature(raw)
	if err != nil {
		return nil, err
	}
	pub, err := crypto.SigToPub(d[:], sig)
	if err != nil {
		return nil, fmt.Errorf("%s: recover signer: %w", scope, err)
	}
	if crypto.PubkeyToAddress(*pub) != expectedSigner {
		return nil, errors.New(string(scope) + ": recovered signer does not match expected signer")
	}
	sig[64] += 27
	return sig, nil
}
