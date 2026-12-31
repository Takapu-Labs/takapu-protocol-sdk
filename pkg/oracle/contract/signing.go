package contract

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/internal/execution"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/internal/signature"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/internal/transaction"
	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/accounts/abi/bind/v2"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/rpc"
	"golang.org/x/sync/errgroup"
)

var (
	domainTypeHash      = crypto.Keccak256Hash([]byte("EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)"))
	hashedDomainVersion = crypto.Keccak256Hash([]byte("1"))
)

// uintWord left-pads a number to one ABI word for hashing.
func uintWord(n uint64) []byte { return new(big.Int).SetUint64(n).FillBytes(make([]byte, 32)) }

// arrayHash uses consecutive EIP-712 words without a length prefix.
func arrayHash[T ~uint16 | ~uint32](values []T) []byte {
	buf := make([]byte, 0, 32*len(values))
	for _, v := range values {
		buf = append(buf, uintWord(uint64(v))...)
	}
	return crypto.Keccak256(buf)
}

// sign binds the chain, Oracle and Maker before verifying the returned signature.
func (d *Client) sign(ctx context.Context, schema string, fields ...[]byte) ([]byte, error) {
	domain := crypto.Keccak256(domainTypeHash[:], crypto.Keccak256([]byte("Takapu Oracle")), hashedDomainVersion[:], uintWord(d.chainID), common.LeftPadBytes(d.oracle[:], 32))
	words := [][]byte{crypto.Keccak256([]byte(schema)), common.LeftPadBytes(d.maker[:], 32)}
	hash := crypto.Keccak256Hash([]byte{0x19, 1}, domain, crypto.Keccak256(append(words, fields...)...))
	sig, err := d.signer.SignDigest(ctx, hash)
	if err = cmp.Or(err, ctx.Err()); err != nil {
		return nil, err
	}
	return signature.Oracle.Verify(hash, sig, d.expectedSigner)
}

// Sign checks the confirmed nonce, estimates missing gas and signs without sending.
// Positive payerTimeout bounds only those RPCs. Before sending, verify cost, head and cutoff.
func (u *PreparedUpdate) Sign(ctx context.Context, payer *bind.TransactOpts, payerTimeout time.Duration) (*types.Transaction, error) {
	tx, _, err := u.SignWithTiming(ctx, payer, payerTimeout)
	return tx, err
}

// SignTiming records overlapping nonce and estimate reads. Sign includes construction and fees.
type SignTiming struct{ Nonce, Estimate, Sign time.Duration }

// SignWithTiming reports stage durations even when [PreparedUpdate.Sign] fails.
func (u *PreparedUpdate) SignWithTiming(ctx context.Context, payer *bind.TransactOpts, payerTimeout time.Duration) (*types.Transaction, SignTiming, error) {
	var timing SignTiming
	if u == nil || u.chain == nil || payer == nil {
		return nil, timing, errors.New("oracle: missing prepared update or payer")
	}
	opts := *payer
	opts.Context, opts.NoSend = ctx, true
	budget := ctx
	if payerTimeout > 0 {
		var stop context.CancelFunc
		budget, stop = context.WithTimeout(ctx, payerTimeout)
		defer stop()
	}
	reads, poll := errgroup.WithContext(budget)
	var nonce *big.Int
	reads.Go(func() error {
		started := time.Now()
		n, err := u.chain.NonceAt(poll, opts.From, nil)
		timing.Nonce = time.Since(started)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrPayerRPC, err)
		}
		nonce = new(big.Int).SetUint64(n)
		if opts.Nonce != nil && opts.Nonce.Cmp(nonce) != 0 {
			return fmt.Errorf("%w: %w", ErrPayerRPC, execution.ErrNonceChanged)
		}
		return nil
	})
	if opts.GasLimit == 0 {
		reads.Go(func() error {
			started := time.Now()
			gas, err := u.chain.EstimateGas(poll, ethereum.CallMsg{From: opts.From, To: &u.oracle, Data: u.data, Value: opts.Value, AccessList: opts.AccessList})
			timing.Estimate = time.Since(started)
			if err != nil {
				if rpcErr, ok := errors.AsType[rpc.Error](err); (ok && rpcErr.ErrorCode() == 3) || strings.Contains(err.Error(), "execution reverted") {
					return err
				}
				return fmt.Errorf("%w: %w", ErrPayerRPC, err)
			}
			opts.GasLimit = gas
			return nil
		})
	}
	if err := reads.Wait(); err != nil {
		if opts.GasLimit == 0 && nonce == nil && errors.Is(err, context.DeadlineExceeded) { // Shared outages carry no payer penalty.
			return nil, timing, fmt.Errorf("signing RPC unavailable: %w", context.DeadlineExceeded)
		}
		return nil, timing, err
	}
	// Sign once, after both reads agree. The caller's explicit limit bypasses estimation.
	opts.Nonce = nonce
	start := time.Now()
	tx, err := transaction.Transact(u.chain, u.chainID, &opts, u.oracle, u.data)
	timing.Sign = time.Since(start)
	return tx, timing, err
}
