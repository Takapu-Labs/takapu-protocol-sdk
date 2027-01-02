package accounts

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/rpc"
)

// rpcTimeout bounds one background read so a stuck call cannot stall the
// heads that follow it.
const rpcTimeout = 2 * time.Second

// head is the part of a block header the pool needs.
type head struct {
	Number hexutil.Uint64 `json:"number"`
	Time   hexutil.Uint64 `json:"timestamp"`
	// MilliTime is the block time in milliseconds, where the node reports it.
	MilliTime *hexutil.Uint64 `json:"milliTimestamp"`
	// MixDigest carries the millisecond part of the block time on chains with
	// sub-second blocks (BEP-520) and a random value elsewhere.
	MixDigest common.Hash `json:"mixHash"`
}

// millis returns the block time in Unix milliseconds.
func (h *head) millis() int64 {
	if h.MilliTime != nil {
		return int64(*h.MilliTime)
	}
	ms := int64(h.Time) * 1000
	if part := new(big.Int).SetBytes(h.MixDigest[:]); part.IsUint64() && part.Uint64() < 1000 {
		ms += int64(part.Uint64())
	}
	return ms
}

// Run follows the chain until ctx ends and returns ctx's error. It is the only
// part of the pool that uses the network: it tracks new heads, by subscription
// where the connection supports it and by polling otherwise, and after every
// new head reads the nonces and balances of the leased accounts in one batch
// request. client is the RPC connection of the chain the accounts live on, for
// example ethclient.Client.Client().
func (p *Pool) Run(ctx context.Context, client *rpc.Client) error {
	if ctx == nil || client == nil {
		return errors.New("accounts: context and RPC client are required")
	}
	for ctx.Err() == nil {
		heads := make(chan *head, 16)
		sub, err := client.EthSubscribe(ctx, heads, "newHeads")
		if err != nil {
			return p.poll(ctx, client)
		}
		p.follow(ctx, client, heads, sub)
		sub.Unsubscribe()
		// The subscription ended; give the connection a moment before retrying.
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}
	return ctx.Err()
}

func (p *Pool) follow(ctx context.Context, client *rpc.Client, heads <-chan *head, sub *rpc.ClientSubscription) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-sub.Err():
			return
		case h := <-heads:
			// Skip to the newest head when several are waiting.
			for len(heads) > 0 {
				h = <-heads
			}
			p.advance(ctx, client, h)
		}
	}
}

func (p *Pool) poll(ctx context.Context, client *rpc.Client) error {
	ticker := time.NewTicker(p.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			var h *head
			call, cancel := context.WithTimeout(ctx, rpcTimeout)
			err := client.CallContext(call, &h, "eth_getBlockByNumber", "latest", false)
			cancel()
			if err != nil {
				p.mu.Lock()
				p.lastErr = fmt.Errorf("accounts: read the latest block: %w", err)
				p.mu.Unlock()
				continue
			}
			p.advance(ctx, client, h)
		}
	}
}

// advance adopts a newer head and then settles the leased accounts against
// the chain at that block. A failed read leaves them leased until a later head
// and is reported by Err.
func (p *Pool) advance(ctx context.Context, client *rpc.Client, h *head) {
	if h == nil {
		return
	}
	number := uint64(h.Number)
	p.mu.Lock()
	if number <= p.head {
		p.mu.Unlock()
		return
	}
	p.head, p.headMS = number, h.millis()
	if p.started == 0 {
		p.started = number
	}
	warm := number >= p.started+warmupBlocks
	// Before the warm-up has passed nothing is leased and nothing is read. Every
	// account is read when it ends and every reconcileBlocks after that; in
	// between only the leased ones.
	full := warm && (!p.isReady || number-p.lastFull >= reconcileBlocks)
	var query []*account
	var leased []*Lease
	for _, a := range p.accounts {
		if full || a.lease != nil {
			query = append(query, a)
			leased = append(leased, a.lease)
		}
	}
	if len(query) == 0 {
		p.lastErr = nil
		p.mu.Unlock()
		return
	}
	p.mu.Unlock()
	nonces, balances, err := read(ctx, client, query, number)
	p.mu.Lock()
	defer p.mu.Unlock()
	if err != nil {
		p.lastErr = fmt.Errorf("accounts: read accounts at block %d: %w", number, err)
		return
	}
	p.lastErr = nil
	for i, a := range query {
		a.balance = balances[i]
		switch l := a.lease; {
		case l != leased[i]:
			// Leased or released while the read was in flight; settle it later.
		case l == nil:
			a.nonce = nonces[i]
		case nonces[i] != l.Nonce || number >= l.MaxBlockNumber:
			// The nonce moved, so the update landed, or its deadline has passed
			// with the nonce unchanged, so it can no longer land.
			if nonces[i] != l.Nonce && l.TargetBlock > number {
				// It landed before its target block, so its slots may hold this
				// block as signed block. The stream's next update has to be
				// signed for a later one: its target lies beyond the next block.
				p.landed[l.Stream] = number + 1
			}
			p.free(a, nonces[i])
		}
	}
	if full {
		p.lastFull = number
		if !p.isReady {
			p.isReady = true
			close(p.ready)
		}
	}
}

// read fetches the nonce and balance of every account at block number in one
// batch request.
func read(ctx context.Context, client *rpc.Client, accounts []*account, number uint64) ([]uint64, []*big.Int, error) {
	block := hexutil.EncodeUint64(number)
	nonces := make([]hexutil.Uint64, len(accounts))
	balances := make([]hexutil.Big, len(accounts))
	batch := make([]rpc.BatchElem, 0, 2*len(accounts))
	for i, a := range accounts {
		batch = append(batch,
			rpc.BatchElem{Method: "eth_getTransactionCount", Args: []any{a.opts.From, block}, Result: &nonces[i]},
			rpc.BatchElem{Method: "eth_getBalance", Args: []any{a.opts.From, block}, Result: &balances[i]},
		)
	}
	call, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	if err := client.BatchCallContext(call, batch); err != nil {
		return nil, nil, err
	}
	outNonces := make([]uint64, len(accounts))
	outBalances := make([]*big.Int, len(accounts))
	for i := range accounts {
		if err := errors.Join(batch[2*i].Error, batch[2*i+1].Error); err != nil {
			return nil, nil, err
		}
		outNonces[i] = uint64(nonces[i])
		outBalances[i] = balances[i].ToInt()
	}
	return outNonces, outBalances, nil
}
