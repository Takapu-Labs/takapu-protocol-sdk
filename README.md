# Takapu Protocol SDK

Publish signed liquidity, update Oracle prices, subscribe to market data and interact with Takapu Protocol contracts. See the [Go SDK documentation](https://docs.takapu.org/build/go-sdk/go-sdk) for the integration reference.

## Installation

Use Go 1.26.12 or later. The module path includes the major version.

```sh
go get github.com/Takapu-Labs/takapu-protocol-sdk/v2
```

## Packages

| Package | Use it to | Required inputs |
|---|---|---|
| [Listing](pkg/listing/doc.go) | Discover supported chains and trading pairs | API key and a chain ID for pair queries |
| [Frame](pkg/frame/frame.go) | Encode integer order books and prepare EIP-712 signing payloads | Pair metadata, chain ID, Protocol proxy, Maker, book, block and version |
| [Maker](pkg/maker/doc.go) | Sign and publish Frames or forward Oracle updates | Maker API key for streaming and a Frame signer for quotes |
| [Oracle](pkg/oracle/publisher.go) | Publish, replace and cancel whole-slot prices with automatic gas account rotation | Chain RPC, Protocol proxy, Maker, Maker API key and authorized Frame signer. Transactions also require a gas payer |
| [Router](pkg/router/router.go) | Subscribe to Frames, calculate quotes and build swap calldata | Router API key, subscription filters and current pair data for quotes |
| [Protocol](pkg/protocol/doc.go) | Read contract state, check swaps, submit transactions and decode receipts | Chain RPC, chain ID and Protocol proxy. Writes require a transaction signer |

## Service endpoints

| Service | SDK default |
|---|---|
| Listing HTTP API | `https://api.takapu.org/listing` |
| Maker WebSocket | `wss://api.takapu.org/marketstream/maker` |
| Router WebSocket | `wss://api.takapu.org/marketstream/router` |

Supply the RPC endpoint and deployed contract addresses for your chain. Oracle publishing requires a Marketstream Maker WebSocket URL and API key, including when another process publishes Frames. Pair Map operations use the chain RPC.

## Configuration

The commands below use the programs under [examples](examples). Set each configuration variable to the path of a protected JSON file prepared from the linked template. The shell expands the path. The programs read JSON values literally.

The examples use BNB Smart Chain mainnet (chain ID 56). Replace all placeholders and verify the example values against your deployment. Keep private keys and API credentials out of source control. Confirm the chain, proxy, Maker, token addresses and units before signing.

### Listing

Set `api_key` and `chain_id` in the [Listing configuration](examples/listing/config.example.json). Use the returned pair ID, status and token metadata to select a market. Verify tick size, lot size and token decimals against the deployed contracts before publishing.

```sh
go run ./examples/listing -config "${LISTING_CONFIG:?set the Listing configuration path}"
```

### Maker

Prepare the [Maker configuration](examples/maker/config.example.json) with the registered Frame signer, signing key, Maker API key and deployment details. The publisher checks the format of both token addresses and rejects zero addresses. It reads pair metadata and decimals from the chain. Compare the addresses printed by `-load-only` with your configuration before publishing. Supply at least one level on each side of `quote`. Each level has decimal strings `price` in quote tokens per base token and `amount` in base tokens. Choose both from your pricing and inventory policy.

Use a writable configuration path with a single version owner. Set `next_version` above all attempted versions for this book. The program reserves each version on disk before signing, including failed attempts. A minor update preserves filled-lot counters within the same Maker lifecycle. A new major version resets both sides. After minor version 255, choose the next major explicitly.

```sh
go run ./examples/maker -config "${MAKER_CONFIG:?set the Maker configuration path}" -load-only
```

Remove `-load-only` to **publish signed quotes** over the Maker WebSocket. A completed write confirms transmission to the socket. Continue consuming Maker events for asynchronous rejections. The separate `-onchain` mode submits a transaction through the Protocol proxy and uses `tx_private_key` when supplied, otherwise the Frame key.

### Oracle

Use the [Go Publisher API](examples/oracle/README.md#go-publisher-api) with a typed `oracle.Config`. The [Oracle command](examples/oracle) reads deployment settings from JSON and accepts whole-slot updates on standard input. Follow the [Oracle integration guide](examples/oracle/README.md) for [configuration](examples/oracle/README.md#configuration), [gas account management](examples/oracle/README.md#gas-account-pool) and [transaction recovery](examples/oracle/README.md#transaction-confirmation-and-recovery). Each update signs one complete slot. Supply zero explicitly to withdraw a mapped price on inclusion. Use `Cancel` to stop pending relay selection. Begin by reviewing the complete desired Pair Map. This command reads chain state without submitting a transaction.

```sh
go run ./examples/oracle -config "${ORACLE_CONFIG:?set the Oracle configuration path}" -plan
```

### Router

Set the Router API key in the [Router configuration](examples/router/config.example.json). Omit `swap` for a subscription only. To request quotes, set the chain, pair, input and output tokens, recipient and Protocol proxy. Set `amount_in` to a positive integer string in the input token's native units and `slippage_bps` to an integer from 0 to 9,999. Review the zero-slippage setting before use.

```sh
go run ./examples/router -config "${ROUTER_CONFIG:?set the Router configuration path}"
```

The program subscribes to all visible pairs by default. SDK callers pass one empty `PairFilter` for that selection. With `swap` configured, the program reads Listing metadata at startup and quotes from cached Frames every two seconds by default. Use `-quote-every` to change that interval.

Drain both updates and events. Invalidate cached Frames on disconnect, generation changes and subscription replacement. Refresh pair metadata and fees as they change.

### Protocol

Set the payer, recipient, Maker, pair and deployment addresses in the [Protocol configuration](examples/protocol/config.example.json). Set `is_buy` to `true` to spend quote tokens for base tokens or `false` to spend base tokens for quote tokens. Set `input_token` to the token the payer spends. Supply `amount_in` and `min_amount_out` as positive integer strings in the respective tokens' native units. Select `swap` or `swapExactIn` as the `method`.

The command reads the latest block and uses that height for both the decay parameters and `eth_call`. It uses prices already stored on chain and supplies no Router Frames. It reads allowance separately at `latest`, which can refer to a later block. The command does not broadcast a transaction.

```sh
go run ./examples/protocol -config "${PROTOCOL_CONFIG:?set the Protocol configuration path}"
```

A Router quote uses a received Frame and pair metadata. The contract call accounts for chain state, fees and decay at the chosen block. For a submitted swap, verify receipt status, decoded events and actual token transfers to establish execution and fills.

## Development

Run `make fmt` to format Go code and `make check` to run the race detector, vet, build, lint and dependency checks. The module supports Go 1.26.12 and specifies Go 1.27.5 for repository work.

Edit [marketstream.proto](proto/marketstream.proto) and run `make generate` to regenerate the Go bindings. Run `make generate-check` to verify the checked-in output. See the [generation script](proto/generate.sh) for the required compiler and plugin versions.
