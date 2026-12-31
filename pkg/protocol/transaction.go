package protocol

import (
	"errors"
	"math/big"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/internal/transaction"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/frame"
	"github.com/ethereum/go-ethereum/accounts/abi/bind/v2"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// UpdateFrameBySig submits a signed frame to the protocol proxy without changing
// its bytes. Signatures must use v=27/28. When estimating gas at block H, a
// target of H+1 passes the future-block check. A later target can cause
// SignedBlockInFuture. Transaction options and broadcast errors follow the rules of Swap.
func (c *Client) UpdateFrameBySig(opts *bind.TransactOpts, value frame.SignedFrame) (*types.Transaction, error) {
	if err := validateSigned(value); err != nil {
		return nil, err
	}
	data, err := contractABI.Pack("updateFrameBySig", value.Frame, value.Maker, value.Signature)
	if err != nil {
		return nil, err
	}
	return c.transact(opts, c.cfg.Proxy, data)
}

// ApproveToken submits an approval for the explicit amount, including zero.
// Tokens that require clearing existing allowance need separate confirmed
// transactions. Check Allowance after inclusion: a token may return false without
// reverting, leaving the allowance unchanged despite a successful receipt.
// The spender is always this client's proxy. Transaction options and broadcast
// errors follow the same rules as Swap.
func (c *Client) ApproveToken(opts *bind.TransactOpts, token common.Address, amount *big.Int) (*types.Transaction, error) {
	if token == (common.Address{}) {
		return nil, errors.New("protocol: token must be nonzero")
	}
	if err := uint256("approval amount", amount, false); err != nil {
		return nil, err
	}
	data, err := tokenABI.Pack("approve", c.cfg.Proxy, amount)
	if err != nil {
		return nil, err
	}
	return c.transact(opts, token, data)
}

func (c *Client) transact(opts *bind.TransactOpts, to common.Address, data []byte) (*types.Transaction, error) {
	tx, err := transaction.Transact(c.rpc, c.cfg.ChainID, opts, to, data)
	return tx, ParseRevert(err)
}
