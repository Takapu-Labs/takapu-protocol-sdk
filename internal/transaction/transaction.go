// Package transaction builds and verifies payer-signed contract calls.
package transaction

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/big"
	"slices"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/accounts/abi/bind/v2"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
)

// Transact separates construction from broadcast: bind's default broadcast path
// discards the signed transaction when SendTransaction errors, which would hide
// the hash needed to resolve an ambiguous broadcast.
func Transact(client *ethclient.Client, chainID uint64, opts *bind.TransactOpts, to common.Address, data []byte) (*types.Transaction, error) {
	local, err := copyOpts(opts)
	if err != nil {
		return nil, err
	}
	if err := local.Context.Err(); err != nil {
		return nil, err
	}
	noSend := local.NoSend
	local.NoSend = true
	originalSigner := local.Signer
	chain := new(big.Int).SetUint64(chainID)
	signer := types.LatestSignerForChainID(chain)
	local.Signer = func(address common.Address, unsigned *types.Transaction) (*types.Transaction, error) {
		// Capture this before the callback, which can mutate unsigned in place.
		expectedHash := signer.Hash(unsigned)
		signed, err := originalSigner(address, unsigned)
		if err != nil {
			return nil, err
		}
		if signed == nil {
			return nil, errors.New("protocol: signer returned nil transaction")
		}
		if signed.ChainId().Cmp(chain) != 0 {
			return nil, errors.New("protocol: signed transaction chain ID mismatch")
		}
		sender, err := types.Sender(signer, signed)
		if err != nil {
			return nil, fmt.Errorf("protocol: recover transaction sender: %w", err)
		}
		if sender != local.From {
			return nil, errors.New("protocol: signed transaction sender mismatch")
		}
		// A signing callback may only add a signature, not redirect or change a call.
		if expectedHash != signer.Hash(signed) ||
			signed.To() == nil || *signed.To() != to ||
			signed.Value().Sign() != 0 || !bytes.Equal(signed.Data(), data) {
			return nil, errors.New("protocol: signer changed transaction contents")
		}
		return signed, nil
	}
	bound := bind.NewBoundContract(to, abi.ABI{}, client, client, client)
	tx, err := bound.RawTransact(local, data)
	if err != nil || noSend {
		return tx, err
	}
	return tx, client.SendTransaction(local.Context, tx)
}

// copyOpts validates transaction inputs and isolates mutable options from bind.
// Signer and Context remain caller-owned; numeric fields and access lists do not.
func copyOpts(opts *bind.TransactOpts) (*bind.TransactOpts, error) {
	if opts == nil || opts.Signer == nil || opts.From == (common.Address{}) {
		return nil, errors.New("protocol: transaction options require sender and signer")
	}
	if opts.Value != nil && opts.Value.Sign() != 0 {
		return nil, errors.New("protocol: native currency value must be zero")
	}
	if opts.Nonce != nil && !opts.Nonce.IsUint64() {
		return nil, errors.New("protocol: nonce must fit uint64")
	}
	for name, value := range map[string]*big.Int{"gas price": opts.GasPrice, "gas fee cap": opts.GasFeeCap, "gas tip cap": opts.GasTipCap} {
		if value != nil && (value.Sign() < 0 || value.BitLen() > 256) {
			return nil, fmt.Errorf("protocol: %s must be a nonnegative uint256", name)
		}
	}
	copy := CloneOpts(opts)
	copy.Context = cmp.Or(opts.Context, context.Background())
	return copy, nil
}

// CloneOpts snapshots mutable values. Callbacks and contexts retain their identity.
func CloneOpts(opts *bind.TransactOpts) *bind.TransactOpts {
	copy := *opts
	for _, field := range []**big.Int{&copy.Nonce, &copy.Value, &copy.GasPrice, &copy.GasFeeCap, &copy.GasTipCap} {
		if *field != nil {
			*field = new(big.Int).Set(*field)
		}
	}
	copy.AccessList = slices.Clone(opts.AccessList)
	for i, t := range copy.AccessList {
		copy.AccessList[i].StorageKeys = slices.Clone(t.StorageKeys)
	}
	return &copy
}
