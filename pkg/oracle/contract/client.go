// Package contract verifies Oracle bindings and signs prices for external submission.
package contract

import (
	"cmp"
	"context"
	_ "embed"
	"errors"
	"fmt"
	"math/big"
	"strings"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/internal/execution"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/internal/signature"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/internal/transaction"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/frame"
	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle/quote"
	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/accounts/abi/bind/v2"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"
)

//go:embed oracle.abi.json
var oracleMethods string

// Client binds one Maker and signer. Recreate on rotation. The caller owns the RPC client.
type Client struct {
	chain                   *ethclient.Client
	abi                     abi.ABI
	chainID                 uint64
	protocol, oracle, maker common.Address
	signer                  frame.Signer
	expectedSigner          common.Address
	checks                  *singleflight.Group
}

// NewClient verifies chain, mutual Oracle binding and signer. Keep the signer concurrency-safe.
func NewClient(ctx context.Context, chain *ethclient.Client, chainID uint64, protocol, maker common.Address, signer frame.Signer) (*Client, error) {
	if chain == nil {
		return nil, errors.New("oracle: missing RPC client")
	}
	expected, err := signature.Oracle.Address(signer)
	if err != nil {
		return nil, err
	}
	d := &Client{checks: new(singleflight.Group), chain: chain, chainID: chainID, protocol: protocol, maker: maker, signer: signer, expectedSigner: expected}
	d.abi, err = abi.JSON(strings.NewReader(oracleMethods))
	if err != nil {
		return nil, err
	}
	actual, err := chain.ChainID(ctx)
	if err != nil || !actual.IsUint64() || actual.Uint64() != chainID {
		return nil, cmp.Or(err, errors.New("wrong Oracle RPC chain"))
	}
	a, err := d.read(ctx, protocol, "oracle")
	if err != nil {
		return nil, err
	}
	d.oracle = a[0].(common.Address)
	if err = d.checkLink(ctx, d.oracle, "protocol", protocol); err == nil {
		err = d.checkLink(ctx, d.maker, "frameSigner", d.expectedSigner)
	}
	if err != nil {
		return nil, err
	}
	return d, nil
}

// Address returns the resolved Oracle. Recreate the client when it changes.
func (d *Client) Address() common.Address { return d.oracle }

// Enabled checks Maker activity and on-chain Oracle permission only.
func (d *Client) Enabled(ctx context.Context) (bool, error) {
	enabled, _, err := d.makerState(ctx)
	return enabled, err
}

// makerState also reads the block of the last permission change.
func (d *Client) makerState(ctx context.Context) (bool, uint32, error) {
	cfg, err := d.read(ctx, d.protocol, "makerConfigs", d.maker)
	if err != nil {
		return false, 0, err
	}
	return cfg[1].(bool) && cfg[3].(bool), cfg[0].(uint32), nil
}

// checkLink compares a live address getter with the expected binding.
func (d *Client) checkLink(ctx context.Context, target common.Address, method string, expected common.Address) error {
	a, err := d.read(ctx, target, method)
	if err == nil && a[0] != expected {
		return fmt.Errorf("oracle binding mismatch: %s", method)
	}
	return err
}

// A detached Oracle can still accept valid signatures. Check both links and the signer.
func (d *Client) checkLinks(checks *errgroup.Group, poll context.Context) {
	checks.Go(func() error { return d.checkLink(poll, d.protocol, "oracle", d.oracle) })
	checks.Go(func() error { return d.checkLink(poll, d.oracle, "protocol", d.protocol) })
	checks.Go(func() error { return d.checkLink(poll, d.maker, "frameSigner", d.expectedSigner) })
}

func (d *Client) read(ctx context.Context, to common.Address, name string, args ...any) ([]any, error) {
	data, err := d.abi.Pack(name, args...)
	if err != nil {
		return nil, err
	}
	var height *big.Int
	if h, _ := ctx.Value(execution.PreviewHeight{}).(uint64); h > 0 {
		height = new(big.Int).SetUint64(h)
	}
	raw, err := d.chain.CallContract(ctx, ethereum.CallMsg{To: &to, Data: data}, height)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	return d.abi.Unpack(name, raw)
}

// Price holds a pair's tick and Maker-signed height, independent of inclusion height.
type Price struct {
	BaseTick    *big.Int
	SignedBlock uint32
	Signer      common.Address
}

// Price reads getPrice for this Maker. Verify swap execution separately.
func (d *Client) Price(ctx context.Context, pair uint32) (Price, error) {
	v, err := d.read(ctx, d.oracle, "getPrice", d.maker, pair)
	if err != nil {
		return Price{}, err
	}
	return *abi.ConvertType(v[0], new(Price)).(*Price), nil
}

// PriceSlot restores the slot byte of a written word under the active map and signer. Unwritten slots return zero.
func (d *Client) PriceSlot(ctx context.Context, slot uint8) (*big.Int, error) {
	v, err := d.read(ctx, d.oracle, "getPriceSlot", d.maker, d.expectedSigner, slot)
	if err != nil {
		return nil, err
	}
	word := v[0].(*big.Int)
	if word.Sign() != 0 {
		word.Or(word, new(big.Int).SetUint64(uint64(slot)))
	}
	return word, nil
}

// signPrice signs the one-element price batch required by a single-slot request.
func (d *Client) signPrice(ctx context.Context, hash common.Hash, word *big.Int) ([]byte, error) {
	return d.sign(ctx, "PriceBatch(address maker,bytes32 pairMapHash,uint256[] packedPrices)", hash[:], crypto.Keccak256(common.LeftPadBytes(word.Bytes(), 32)))
}

// ErrPayerRPC marks nonce or estimate failures other than shared timeouts and known reverts.
var ErrPayerRPC = errors.New("payer RPC failed")

// SignUpdate signs once with the supplied payer nonce and does not broadcast. See [Client.PrepareUpdate] for retries.
func (d *Client) SignUpdate(ctx context.Context, hash common.Hash, word *big.Int, payer *bind.TransactOpts) (*types.Transaction, error) {
	update, err := d.PrepareUpdate(ctx, hash, word)
	if err != nil {
		return nil, err
	}
	return update.Sign(ctx, payer, 0)
}

// PreparedUpdate shares Maker calldata across payers until ticks, block or map change.
type PreparedUpdate struct {
	chain   *ethclient.Client
	chainID uint64
	oracle  common.Address
	data    []byte
}

// PrepareUpdate checks the independent contract reads before signing the word.
func (d *Client) PrepareUpdate(ctx context.Context, hash common.Hash, word *big.Int) (*PreparedUpdate, error) {
	return d.PrepareLatestUpdate(ctx, hash, func() *big.Int { return word })
}

// PrepareLatestUpdate samples one whole word after live binding checks.
func (d *Client) PrepareLatestUpdate(ctx context.Context, hash common.Hash, latest func() *big.Int) (*PreparedUpdate, error) {
	if latest == nil {
		return nil, errors.New("oracle: missing price source")
	}
	return PrepareAtHead(ctx, d, hash, 0, func() (*big.Int, error) { return latest(), nil })
}

// PrepareAtHead shares only simultaneous binding checks for one client, map,
// height and deadline. Height zero disables sharing. Otherwise a caller may
// return (nil, nil) to skip its sample without signing or consuming a nonce.
func PrepareAtHead(ctx context.Context, d *Client, hash common.Hash, head uint64, latest func() (*big.Int, error)) (*PreparedUpdate, error) {
	if latest == nil {
		return nil, errors.New("oracle: missing price source")
	}
	changed, err := d.authorization(ctx, hash, head)
	if err != nil {
		return nil, err
	}
	word, err := latest()
	if err != nil || (head != 0 && word == nil) {
		return nil, err
	}
	_, block, _, err := quote.Unpack(word)
	if err != nil || block == 0 {
		return nil, errors.New("invalid price word")
	}
	if head != 0 && uint64(block) != head {
		return nil, errors.New("price word height changed")
	}
	if block <= changed {
		return nil, errors.New("signed block must follow latest maker state change")
	}
	sig, err := d.signPrice(ctx, hash, word)
	if err != nil {
		return nil, err
	}
	data, err := d.abi.Pack("updatePrices", d.maker, []*big.Int{word}, sig)
	if err != nil {
		return nil, err
	}
	return &PreparedUpdate{d.chain, d.chainID, d.oracle, data}, nil
}

func (d *Client) authorization(ctx context.Context, hash common.Hash, head uint64) (uint32, error) {
	until, ok := ctx.Deadline()
	if head == 0 || !ok || d.checks == nil {
		return d.checkUpdate(ctx, hash)
	}
	key := fmt.Sprintf("%s/%d/%d", hash, head, until.UnixNano())
	return execution.JoinRead(ctx, d.checks, key, func() (uint32, error) {
		poll, stop := context.WithDeadline(context.WithoutCancel(ctx), until) // Bound orphaned reads.
		defer stop()
		return d.checkUpdate(poll, hash)
	})
}

func (d *Client) checkUpdate(ctx context.Context, hash common.Hash) (uint32, error) {
	checks, poll := errgroup.WithContext(ctx)
	var changed uint32
	checks.Go(func() error {
		enabled, cutoff, err := d.makerState(poll)
		changed = cutoff
		if err == nil && !enabled {
			return errors.New("oracle disabled or maker inactive")
		}
		return err
	})
	checks.Go(func() error { return d.checkMap(poll, hash) })
	d.checkLinks(checks, poll)
	err := checks.Wait()
	return changed, err
}

// PairMap reads IDs and locations in storage order. Plan writes with [Client.PairMapSnapshot].
func (d *Client) PairMap(ctx context.Context) ([]uint32, []uint16, error) {
	v, err := d.read(ctx, d.oracle, "getPairMap", d.maker)
	if err != nil {
		return nil, nil, err
	}
	return v[0].([]uint32), v[1].([]uint16), nil
}

// PairMapSnapshot binds a base hash to IDs and locations encoded as (slot << 8) | (position + 1).
type PairMapSnapshot struct {
	IDs       []uint32
	Locations []uint16
	Hash      common.Hash
	seq       *big.Int
}

// PairMapSnapshot verifies the hash over the sequence and both ordered arrays to detect mixed RPC views.
func (d *Client) PairMapSnapshot(ctx context.Context) (PairMapSnapshot, error) {
	v, err := d.read(ctx, d.oracle, "seq", d.maker)
	if err != nil {
		return PairMapSnapshot{}, err
	}
	ids, loc, err := d.PairMap(ctx)
	if err != nil {
		return PairMapSnapshot{}, err
	}
	seq := v[0].(*big.Int)
	hash, err := d.mapHash(seq, ids, loc)
	if err == nil {
		err = d.checkMap(ctx, hash)
	}
	if err != nil {
		return PairMapSnapshot{}, err
	}
	return PairMapSnapshot{IDs: ids, Locations: loc, Hash: hash, seq: seq}, nil
}

func (d *Client) mapHash(seq *big.Int, ids []uint32, locations []uint16) (common.Hash, error) {
	if seq.Sign() == 0 && len(ids) == 0 && len(locations) == 0 { // Uninitialized storage.
		return common.Hash{}, nil
	}
	encoded, err := d.abi.Methods["setPairMap"].Inputs[1:4].Pack(seq, ids, locations)
	if err != nil {
		return common.Hash{}, err
	}
	return crypto.Keccak256Hash(encoded), nil
}

// MapTransactionError preserves the attempted write's hash. Check its receipt and the map before retrying.
type MapTransactionError struct {
	TxHash common.Hash
	Err    error
}

func (e *MapTransactionError) Error() string {
	return fmt.Sprintf("setPairMap tx=%s: %v", e.TxHash, e.Err)
}

func (e *MapTransactionError) Unwrap() error { return e.Err }

// VerifyMap checks the reviewed base and writes changed locations only with a payer.
// Use the resulting hash only on success. See [MapTransactionError] after a broadcast attempt.
func (d *Client) VerifyMap(ctx context.Context, base common.Hash, layout quote.Layout, payer *bind.TransactOpts) (common.Hash, error) {
	current, err := d.PairMapSnapshot(ctx)
	if err != nil {
		return common.Hash{}, err
	}
	if current.Hash != base {
		return common.Hash{}, errMapChanged
	}
	if layout.Matches(current.IDs, current.Locations) {
		return base, nil
	}
	ids, loc, err := layout.Encode()
	if err != nil {
		return common.Hash{}, err
	}
	if payer == nil {
		return common.Hash{}, fmt.Errorf("pair map mismatch: chain=%v/%v expected=%v/%v", current.IDs, current.Locations, ids, loc)
	}
	checks, poll := errgroup.WithContext(ctx)
	d.checkLinks(checks, poll)
	if err := checks.Wait(); err != nil {
		return common.Hash{}, err
	}
	if payer.NoSend {
		return common.Hash{}, errors.New("map replacement requires submission")
	}
	seq := new(big.Int).Add(current.seq, big.NewInt(1))
	hash, err := d.mapHash(seq, ids, loc)
	if err != nil {
		return common.Hash{}, err
	}
	sig, err := d.sign(ctx, "PairMap(address maker,uint256 seq,uint32[] pairIds,uint16[] locations)", common.LeftPadBytes(seq.Bytes(), 32), arrayHash(ids), arrayHash(loc))
	if err != nil {
		return common.Hash{}, err
	}
	data, err := d.abi.Pack("setPairMap", d.maker, seq, ids, loc, sig)
	if err != nil {
		return common.Hash{}, err
	}
	opts := *payer
	opts.Context = ctx
	tx, err := transaction.Transact(d.chain, d.chainID, &opts, d.oracle, data)
	if tx == nil {
		return common.Hash{}, err
	}
	if err == nil {
		var receipt *types.Receipt
		receipt, err = bind.WaitMined(ctx, d.chain, tx.Hash())
		if err == nil && receipt.Status != types.ReceiptStatusSuccessful {
			err = errors.New("setPairMap reverted")
		}
	}
	if err == nil {
		err = d.checkMap(ctx, hash)
	}
	if err != nil {
		return common.Hash{}, &MapTransactionError{TxHash: tx.Hash(), Err: err}
	}
	return hash, nil
}

var errMapChanged = errors.New("pair map changed; reload configuration")

// MapHash identifies the complete current mapping, including its generation.
func (d *Client) MapHash(ctx context.Context) (common.Hash, error) {
	h, err := d.read(ctx, d.oracle, "getPairMapHash", d.maker)
	if err != nil {
		return common.Hash{}, err
	}
	return common.Hash(h[0].([32]byte)), nil
}

func (d *Client) checkMap(ctx context.Context, hash common.Hash) error {
	current, err := d.MapHash(ctx)
	if err == nil && current != hash {
		return errMapChanged
	}
	return err
}
