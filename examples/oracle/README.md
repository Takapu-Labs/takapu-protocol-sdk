# Oracle integration guide

Use [Takapu Oracle](../../pkg/oracle/publisher.go) to update prices for a Maker while managing depth through signed Frames. A Frame defines the order book for one pair. A price update supplies the signed block and every active base tick in one slot. Each slot holds up to eight pairs.

If you already publish Frames, leave `Depth` unset. The Maker chooses the ticks, maintains depth and enforces its own price limits. Marketstream observes price deviation, jumps and depth warnings. A positive tick still requires a usable independent reference.

**Before publishing**, verify the deployed Protocol and Oracle, the registered Frame signer, the complete Pair Map and Marketstream permissions. Reserve a dedicated set of funded gas accounts. Assign one writer to each chain, Maker and slot.

- **Go applications** — [Publisher API](#go-publisher-api) and [architecture](#architecture)
- **Oracle command** — [Configuration](#configuration), [Pair Map](#pair-map-management) and [input](#publishing-frames-and-prices)
- **Custom writers** — [Scheduling](#snapshot-scheduling), [gas accounts](#gas-account-pool), [signing](#whole-slot-signing) and [delivery](#delivery-and-cancellation)
- **Operators** — [Confirmation and recovery](#transaction-confirmation-and-recovery) and [monitoring and restart](#monitoring-and-restart)

## Go Publisher API

Pass [oracle.Config](../../pkg/oracle/config.go) to [NewPublisher](../../pkg/oracle/publisher.go). Supply the registered signer, dedicated payers, complete Pair Map and agreed schedule. Only the [command](config.go) reads JSON and environment variables.

```go
package feed

import (
    "context"
    "errors"

    "github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle"
)

func Run(ctx context.Context, cfg oracle.Config, prices <-chan oracle.SlotUpdate) (err error) {
    pub, err := oracle.NewPublisher(ctx, cfg)
    if err != nil {
        return err
    }
    defer func() { err = errors.Join(err, pub.Close()) }()
    if err := pub.Start(ctx); err != nil {
        return err
    }
    for {
        select {
        case <-pub.Done():
            return nil // Close returns the terminal error.
        case <-ctx.Done():
            return ctx.Err()
        case u, ok := <-prices:
            if !ok {
                return nil // Drain the last eligible updates.
            }
            if err := pub.Update(ctx, u); err != nil {
                return err
            }
        }
    }
}
```

| Business input | Publisher responsibility |
|---|---|
| `RPC`, `ChainID`, `Protocol`, `Maker`, `Signer`, `Pairs` | Verify the chain, registered signer and active map. Use `Preview(ctx)` to inspect the base hash and layout. Only `InitializeMap(ctx)` can submit a replacement. Pin the reviewed `BaseHash` before applying. |
| `GasPool.Payers`, optional `MinBalance` in wei | Rotate accounts, isolate slow payers, reconcile nonces and report execution corrections. Keep `TrustRelayerDeadline` false unless the upstream Relayer enforces the deadline. |
| `WSURL`, `APIKey` | Use the Maker WebSocket for both updates and cancellations. |
| `Depth` unset | Send the first eligible Oracle update independently. Maintain depth separately. A fill still needs a valid Frame. |
| `Depth`, `FramePairs`, `Major`, `Qty` | Build signed Frame batches using your callback. The first input seeds depth. Use `Frame: true` to renew depth. |

Use `Update` with a complete snapshot such as `oracle.SlotUpdate{SlotID: 3, Ticks: map[uint32]uint32{7: 3000, 9: 3100}}`. Call `pub.Cancel(ctx, 3)` separately. The call context limits queue admission. Cancel the `Start` context to abort the session.

`NewPublisher` copies the Pair Map, Frame metadata, payer options and balance floor. The publisher retains references to the logger, signers and callbacks. Keep these available until `Close` returns.

Each slot holds 64 queued inputs plus the batch in progress. The publisher copies ticks and preserves the first Frame seed and ordered depth changes. A new input can replace a trailing price. If the queue is full and ends in ordered work, `Update` returns before tick validation and leaves pending work intact. Retry with fresh data. Cancellations bypass the limit and supersede queued prices.

`OnDelivery` reports each sequenced dispatch attempt, including failures. There is no delivery callback for a Frame seed, a price skipped before dispatch or a cancellation covered without dispatch. Use `OnError` for worker errors and `OnGas` for [execution changes](#processing-gasstatus). Callbacks run inline on concurrent workers. Return promptly and never reenter the publisher.

## Architecture

The publisher sends prices, cancellations and any managed Frames over one authenticated Marketstream Maker WebSocket. Marketstream manages the upstream Relayer connection. A slot's writer serializes requests while its Frame publisher and the gas account monitor continue independently.

```mermaid
flowchart TD
    A[Read slot input] -->|Price or depth| B[Require every mapped tick and validate session]
    B --> C{Frame batch required?}
    C -->|Yes| N{All ticks positive?}
    N -->|No| X[Reject before any Frame write]
    N -->|Yes| D[Publish all pairs within one second on one session]
    D -->|First batch, expiry or incomplete write| E[Wait for fresh input]
    D -->|Refresh complete| F[Check window and cancellation barrier]
    C -->|No, including zero ticks| F
    F -->|Eligible| G[Prepare and sign the latest eligible price]
    G --> H[Verify branch, nonce, session and deadline]
    A -->|Cancel| I[Interrupt prices and keep the longest barrier]
    H -->|Still eligible| K[Assign sequence and send once]
    I -->|Send required| K
    I -->|Already covered| J[Keep the confirmed barrier]
    K -->|Price| L[Settle the lease by delivery outcome]
    K -->|Cancel| M[Check earlier deadlines against admission]
```

## Configuration

The following settings apply to the Oracle command. From the SDK root, set `ORACLE_CONFIG` to the path of a protected copy of [config.example.json](config.example.json). The template uses chain 56. Verify the network and replace all placeholders before connecting.

| Setting | Source and meaning |
|---|---|
| `chain_id`, `oracle_rpc` | Positive chain ID and an HTTPS RPC endpoint for that chain. The client checks the chain ID on connection. |
| `contract`, `maker_addr` | Protocol proxy and Maker contract addresses. The client resolves the Oracle through the proxy and verifies the reverse binding and Maker signer. |
| `ws_url`, `api_key` | Explicit Maker WSS endpoint and Maker API key. The template uses the [SDK Maker endpoint](../../pkg/maker/constants.go). |
| `pairs` | Complete desired list. Set every `pair_id`, `base_token`, `quote_token`, `base_decimals`, `quote_decimals`, `price_tick_size` and `lot_size` from the deployment. Tick and lot sizes are positive integer strings in protocol units. |
| `qty`, `start_major` | Choose a depth of 1–16,777,215 lots from available inventory. The publisher rejects defaults above that range before opening the Maker WebSocket. If `qty` is zero, supply a positive quantity on the first Frame input for each slot. Set the first major version above all previous attempts. |
| `schedule` | Agreed snapshot phase, signing buffer and block validity. See [Snapshot scheduling](#snapshot-scheduling). |
| `gas_pool` | Dedicated payer count, balance floor and deadline policy. See [Gas account pool](#gas-account-pool). |

Confirm Oracle permissions, the snapshot schedule, cancellation support and the upstream account assignment with the service operator. Close the previous session and reconcile outstanding work before handing off a stream.

The command reads `MAKER_FRAME_KEY` for the registered Frame signer and `MAKER_GAS_MNEMONIC` for transaction payers. The Frame signer authorizes Frames, Pair Maps and price updates. The payer signs the outer transaction and pays gas. Supply these values through your deployment's secret manager. Keep signing material out of command arguments and logs.

### Commands and permissions

Use one operating mode per invocation. Every mode reads `-config`. The program handles modes in the order below if flags overlap.

| Mode | Additional inputs | Effect |
|---|---|---|
| `-gas-accounts` | Chain ID, pool size and gas mnemonic | Prints account indices and public addresses without opening a connection. |
| `-inspect` | RPC, deployment, Frame key and pair IDs | Reads enablement, stored ticks, signed blocks and signers. |
| `-plan` | RPC, deployment, Frame key and desired pair list | Reads the current Pair Map and reports changes. It does not validate the full publishing configuration or enforce `-base-hash`. |
| `-oracle-init-map` | Same deployment and signer, full pair metadata, gas accounts for a changed map | Verifies the map and submits a complete replacement only if locations differ. Exits after verification. |
| No mode flag | Full configuration, Frame key, gas accounts and the Maker API key | Starts account monitoring and publishes signed requests from standard input. |

`-base-hash` checks the reviewed on-chain generation during initialization or normal startup. A nonzero `-start-major` overrides `start_major`. Use `-show-calls` to enable [request diagnostics](#monitoring-and-restart).

## Pair Map management

The Pair Map assigns each pair a slot and a position within that slot. Group pairs with compatible update rates and data availability. Every price update must provide the complete set of active ticks for its slot.

1. Define **all** desired pairs, up to 255 distinct positive IDs. Omitting an existing ID removes it. Supply both `slot` (0–255) and `position` (0–7) to pin a pair. A move cannot silently displace another pair.
2. Leave both coordinates out to retain an existing placement. For new pairs, [PlanSlots](../../pkg/oracle/quote/layout.go) groups by `group` or the base token address. It processes new IDs in order, filling compatible holes before allocating an empty slot. Changing a group alone does not move existing pairs.
3. Review the base hash, additions, moves, removals, unchanged locations and mixed-group warnings.

```sh
go run ./examples/oracle -config "${ORACLE_CONFIG:?set the Oracle configuration path}" -plan
```

**A map change replaces the entire mapping and invalidates previous slot prices.** Stop competing writers and resolve outstanding submissions before changing it. Set `BASE_HASH` to the exact `base=` value from the reviewed plan, without the prefix `base=`. Keep the configuration unchanged. The hash identifies the chain generation and does not cover the proposed configuration.

```sh
go run ./examples/oracle -config "${ORACLE_CONFIG:?set the Oracle configuration path}" -oracle-init-map -base-hash "${BASE_HASH:?set the reviewed base hash}"
```

Use `Preview` to inspect the base generation and desired layout. Startup refuses a mismatch. Unchanged locations preserve existing prices regardless of array order. For a custom writer, use one [PairMapSnapshot](../../pkg/oracle/contract/client.go) for the IDs, locations and base hash. A nil payer permits verification only. If initialization reports a transaction hash, check its receipt and run `-plan` again before retrying.

## Publishing Frames and prices

After verifying the Pair Map, start the publisher with a stream of complete slot inputs.

```sh
go run ./examples/oracle -config "${ORACLE_CONFIG:?set the Oracle configuration path}"
```

`Oracle ready` signals input readiness only. Check Maker enablement, payer readiness and Marketstream availability.

Write one JSON object per line. For slot 3 with pairs 7 and 9, these lines seed depth, request a price, withdraw one override and request cancellation. Wait for inclusion to observe each price change. Later inputs may supersede earlier ones.

```jsonl
{"slot":3,"ticks":{"7":3000,"9":3100},"qty":1}
{"slot":3,"ticks":{"7":3002,"9":3100}}
{"slot":3,"ticks":{"7":0,"9":3100}}
{"slot":3,"cancel":true}
```

| Field | Type | Contract |
|---|---|---|
| `slot` | Integer | Required, identifies an occupied slot. |
| `ticks` | Object | Supply every mapped pair ID in this slot exactly once with an integer tick from 0 to 16,777,215. Omission, `null` and extra pairs are invalid. |
| `qty` | Integer | Positive values up to 16,777,215 set depth in lots for the slot. Omission or zero retains the current depth. A change requests a Frame refresh. |
| `frame` | Boolean | Set to `true` to force a complete Frame renewal even at unchanged depth. |
| `cancel` | Boolean | Set to `true` with `slot` alone to request a cancellation. |

The third record requests Frame fallback for pair 7 and keeps the override for pair 9. An all-zero snapshot still signs a transaction and uses a gas account. Only canonical inclusion changes stored prices. An ACK, expiry or cancellation cannot clear them. After a reorganization, read the current slot before deciding whether to republish.

A managed Frame batch requires positive ticks throughout, including the first input, a quantity change, an explicit refresh and recovery after reconnect or a partial write. Supply fresh positive depth first, then send a separate price update with any withdrawals.

Malformed JSON, unknown fields, invalid slots and mixed cancellation requests stop input. Once admitted for validation, incomplete ticks or excessive quantity invalidate pending prices for that slot. Existing depth and Frame version survive a quantity error. Submit a fresh complete snapshot.

### Frame publication

The first managed input seeds depth without sending a price. The command builds one bid and one ask at zero offset per pair. The entire batch shares one second from input receipt, including head reads and depth construction. A partial write can leave earlier pairs published. After a partial batch or reconnect, supply a complete snapshot at a higher major before sending prices. Never wrap the uint32 major. Prices cannot replenish depth or renew expired Frames.

## Snapshot scheduling

Synchronize the publisher clock with the Relayer. Validate the schedule and use the first future cutoff on this grid.

```text
epoch_ms + n × interval_ms + cutoff_ms − buffer_ms
```

`epoch_ms` sets the Unix millisecond phase. Zero uses the Unix epoch. `interval_ms` must be positive and at most one hour. Both offsets must be nonnegative and smaller than the interval. A buffer moves the publisher's deadline earlier while the Relayer keeps its own schedule. At exact equality the next window starts. The example uses a 450 ms interval and a 200 ms cutoff. Its 20 ms buffer leaves 180 ms from each boundary. Measure signing and delivery latency and confirm the phase with the operator.

| Boundary | Unit | Decision |
|---|---|---|
| `Window.CutoffMS` | Unix milliseconds | Identifies the lease window and limits signing and admission to the socket writer. |
| `Window.Deadline` | Inclusive block height | For signed height H, `maxBlockNumber = H + valid_blocks` (1–7). Submit while `H ≤ head < maxBlockNumber`. Inclusion at the maximum still counts. |
| Nonce protection | Block height | Defaults to H+7 even for shorter submissions. Replacements retain the longest protection. Reconcile before reuse. |
| Price lifetime | Elapsed time | Input expires at the earlier of one second after receipt and the first buffered cutoff plus one interval. Carry preserves the original receipt time. |
| Marketstream ACK wait | Elapsed time | After the write returns, allow up to one second for the reply, subject to earlier caller cancellation or deadline. |

Leave `trust_relayer_deadline` disabled unless the upstream Relayer enforces the maximum block. Enabling it can shorten nonce protection.

A complete unsent price can carry once into the next window. Recheck the head and sign again without resetting age. New input, cancellation or session change supersedes it. Next-height prefetch is read-only. Active slots can share one retry of failed binding or fee reads within their original deadlines.

## Gas account pool

```sh
go run ./examples/oracle -config "${ORACLE_CONFIG:?set the Oracle configuration path}" -gas-accounts
```

[DerivePayers](../../pkg/oracle/gas/pool.go) derives `gas_pool.size` accounts, from 1 through 256, using an English BIP-39 phrase, an empty passphrase and the path `m/44'/60'/0'/0/i`. Indexing starts at zero. Increasing the count preserves earlier addresses. Verify the public addresses before funding each payer with the chain's native asset. SDK integrations can pass their own transaction signers to `NewGasPool`. Payers must be distinct from each other and from the Frame signer.

The example starts with eight payers for one active slot. With one window per block and no inclusions, conservative protection can occupy seven successive accounts even with `valid_blocks` set to 2. Concurrent slots and slower blocks can require more. Keep deadline trust disabled unless the delivery guarantee is explicit.

Size the pool for peak [protected nonces](#snapshot-scheduling), including overlapping windows, preflight, delayed receipts and unavailable accounts. Fund each payer for its maximum transaction cost. Set `min_balance_wei` as a nonnegative decimal string (default `10000000000000000`). A zero balance is always ineligible. The pool never transfers funds.

### Lease lifecycle

The publisher reuses a recent, fully successful startup poll while the observed tip is unchanged. It refreshes after a head change, retries incomplete startup reads on the first successful poll and periodically checks stalled heads. The publisher also tracks the tip hash to detect same-height forks.

Custom writers using [GasPool](../../pkg/oracle/gas/pool.go) follow these steps.

1. Reconcile at startup and after a head change. Refresh stalled heads to clear temporary RPC and pending nonce failures. A confirmed retreat invalidates outstanding reads while retaining protected nonces.
2. Subscribe to `Availability()` before calling `Acquire(slot, head, window.CutoffMS)`. A signal invites another attempt. After `ErrNoPayer`, call `CancelWait(slot, window.CutoffMS)` if you abandon the request. Keep your queue position while retrying the same window. A late cancellation cannot remove a newer window's position.
3. Keep the original lease pointer. A live replacement in the same slot and window reuses its payer and nonce. New windows prefer an idle funded payer in least-recently-used order. A spare yields to queued primary writers.
4. Check the confirmed nonce, estimated cost and `Lease.CoversCost(tx.Cost())`. Submit at most one funded candidate. Call `Finish` once per lease, including unused spares. Choose the hash from the [delivery outcome](#price-outcomes).

The publisher and batched `Reconcile` calls share overlapping initial header reads. Short receipt scans can run alongside nonce checks. Only a confirmed nonce advance and verified ancestry establish consumption. Fork repairs independently recheck the branch before committing corrections.

Expiry releases slot ownership while retaining the candidate hashes and protection height. A confirmed retreat below that height blocks the nonce again, even if a different slot briefly leased it without sending. The monitor checks the confirmed nonce on each reconciliation. It can still identify a late spend while reuse is blocked.

```mermaid
flowchart TD
    A[Reconcile at the observed height] --> B{Confirmed nonce change?}
    B -->|Advanced| C[Prove receipts and parent links]
    C -->|Proven| D[Report consumption and check the next nonce]
    C -->|Incomplete| E[Keep blocked and refresh]
    B -->|Rollback| F[Check retained history and displaced candidates]
    F -->|Incomplete| E
    F -->|Branch rechecked| G[Apply corrections and report withdrawal]
    B -->|Unchanged| R{Prior inclusion changed?}
    R -->|Yes| S[Verify history and recheck branch]
    S -->|Incomplete| E
    S -->|Corrected| H
    R -->|No| H{Pending and confirmed agree?}
    G --> H
    D --> H
    H -->|No| E
    H -->|Yes| I{Below protection height?}
    I -->|Yes, bound| J[Only eligible replacements may proceed]
    I -->|Yes, previously expired| E
    I -->|No| K[Release expired binding and check funding and isolation]
```

Only a fresh lease can switch payers. When other slots sign promptly and time is tight, one delayed spare may sign in parallel. Reuse a running spare before reserving another payer. Queued primary writers have priority. A recovering payer may wait briefly for spare capacity. Repeated payer delays with overlapping healthy peers extend isolation. Shared RPC delays alone do not isolate a healthy payer. Reconcile funding and pending nonce conflicts separately.

## Whole-slot signing

[Layout.Pack](../../pkg/oracle/quote/layout.go) places the slot in bits 0–7, leaves bits 8–31 clear, places the signed block in bits 32–63 and packs eight 24-bit ticks from bit 64. Unoccupied positions stay zero. The signed height must follow the Maker's latest lifecycle change.

[PrepareLatestUpdate](../../pkg/oracle/contract/client.go) checks Maker permissions, signer, map generation and Protocol–Oracle bindings before sampling the latest compatible snapshot. Sampling cannot cross a depth change or cancellation. Reuse the resulting `PreparedUpdate` with [Sign or SignWithTiming](../../pkg/oracle/contract/signing.go) only for another payer on that same price within the window. `Client.SignUpdate` combines both steps. Neither path broadcasts.

Each payer signs once after concurrent confirmed nonce and gas estimate reads. An explicit gas limit skips estimation. Set timeouts for custom signers. Use legacy `GasPrice` or dynamic caps. With a base fee, missing caps use the suggested tip and twice the pinned base fee plus the selected tip. If every payer specifies a legacy price or tip, the publisher skips tip discovery.

After signing, check the [submission window](#snapshot-scheduling) and prove ancestry to the pinned fee header. For a one-block advance compare the parent directly. For longer advances fetch intermediate headers concurrently and verify every link. If the latest header read fails, fetch the height and corresponding header within the same budget.

```mermaid
flowchart TD
    A{Bound replacement?} -->|Yes| B[Keep payer and nonce]
    A -->|No| C[Sign with primary and optionally one delayed spare]
    B --> D{Funded signature available?}
    C --> D
    D -->|No| X[Release unsent leases]
    D -->|Yes| E[Keep one candidate and release unused leases]
    E --> F{Tip within submission window?}
    F -->|No| X
    F -->|Same height| G[Compare tip hash with anchor]
    F -->|Advanced| H[Verify parent links and recheck nonce at tip]
    G --> I{Checks passed and input still eligible?}
    H --> I
    I -->|No| X
    I -->|Yes| K[Check tip revision at Marketstream socket claim]
    K -->|Changed| X
    K -->|Unchanged| L[Send once and classify delivery]
```

## Delivery and cancellation

Maintain one [Stream](../../pkg/oracle/quote/layout.go) per chain, Maker contract and slot across reconnects, map changes and payer rotation. Its UUID is the first 16 bytes of `keccak256(abi.encode(uint256 chainId, address maker, uint8 slotId))`. Each dispatch allocates `max(UnixMicro, previous + 1)`. Serialize calls to `Stream.Next`.

[Maker.UpdateOracleBefore](../../pkg/maker/maker.go) checks the session and the earlier of cutoff and input expiry. An observed height or same-height hash change before socket claim yields `NotSent`, even if the height returns. Changes between observations can go undetected. After claim, the write can finish past cutoff. Match the ACK by connection-scoped `requestId`. Later blocks leave the wait intact. A validated successor can interrupt at cutoff and cancellation can interrupt immediately.

### Price outcomes

A matching Marketstream ACK can carry a rejection or an unknown result. Check both the error and the ACK outcome. Use this decision table for the [selected price lease](../../pkg/oracle/submit.go).

| Evidence | Lease action | Next step |
|---|---|---|
| Failure before dispatch, `NotSent` or `LOCAL_REJECTED` | `Finish(common.Hash{}, 0)` | Resolve the input or session issue. Retain earlier candidates. |
| Definite Relayer rejection | `Finish(common.Hash{}, 0)` | Inspect the reason. Ownership conflict, a stale first sequence or two consecutive stale responses halt the writer. |
| Acceptance | `Finish(tx.Hash(), window.Deadline)` | Reconcile the nonce and receipt. Acceptance confirms admission only. |
| Delivery possible, including `Unknown` or `RESULT_UNKNOWN` | `Finish(tx.Hash(), window.Deadline)` | Retain every candidate. Check the slot before the next signature and reconcile the payer independently. |

### Cancellation barriers

Send `tx=0x` with the slot UUID and a fresh sequence. Cancellation interrupts prices and requires no payer. It cannot reverse an on-chain price or recall a transaction delivered to a builder.

Use the higher of the observed and refreshed heads plus `valid_blocks`. Preserve this deadline after possible delivery and retain the longest pending or confirmed barrier. Skip dispatch when confirmation already covers the request.

Each attempt has at most four seconds or one third of the interval, whichever is shorter. Marketstream uses the current connection without price generation or cutoff constraints. A live unconfirmed cancellation can retry after 100 ms unless the slot has halted.

Check `maxBlockNumber` and `acceptedBlockNumber` in the Marketstream ACK. Coverage requires a sufficient deadline and admission before the requested deadline. A zero admission height cannot prove coverage of an earlier, shorter request. `OnDelivery` reports the effective deadline on confirmation and the requested deadline on failure. Review any gap. Resume prices only after the effective barrier.

## Transaction confirmation and recovery

### Processing GasStatus

[ReconcileAccount](../../pkg/oracle/gas/reconcile.go) discards observations overtaken by a lease or a newer reconciliation. Ignore `busy` and `superseded` observations. For every other observation, **process verified execution changes even when the payer remains unavailable**. A failed pending nonce or balance read can block leasing while verified executions still appear in the same result.

1. Apply each `Corrections` entry in nonce order. Replace the previously reported execution with `Canonical` for that payer and nonce. A hash, block or result can change without any nonce movement.
2. When `Outcome == "reorg"`, retract the previous execution at the returned `Nonce`. The confirmed count moved back by one. This removal can occur with an empty `Corrections` list, or alongside corrections to earlier nonces.
3. Process every `Consumed` entry in order. Both `included` and `reverted` consume the nonce. Persist the payer, nonce, transaction hash, block height, block hash and result. A later execution can supersede that record.
4. Treat `Outcome` as the latest change in this observation. It can hide an earlier revert. `expired` means the binding reached its protection boundary without confirmed consumption. An expired transaction can still consume gas and a nonce if it later reverts.

| `State` | Operator action |
|---|---|
| `ready` | Attempt acquisition with the current head and window. Isolation and queue order still apply. |
| `in flight` | Keep the nonce protected. Only a qualifying replacement can use the binding. |
| `busy`, `superseded` | Wait for the next applicable observation. Do not overwrite tracked balances or nonces with these fields. |
| `insufficient gas` | Check funding, the configured minimum and the estimated transaction cost. Reconcile again after funding or a new block. |
| `nonce protected` | A retreat reopened the protection period. Wait for a proven spend or the protection height before reusing the nonce. |
| `pending nonce` | Wait for the pending and confirmed nonces to agree. |
| `rpc unavailable` | Restore RPC access and retry reconciliation. Balance may be absent. |
| `unexplained nonce` | Identify the transaction that advanced the nonce and investigate other writers. |
| `nonce rollback`, `reorg beyond history` | Keep the account blocked while evidence is incomplete. Reconstruct the chain history before resuming if the retained range is insufficient. |

A confirmed rollback can restore one nonce per reconciliation only after protection expires, the old receipt disappears, both nonce reads agree and the branch is verified. The pool retains up to 1,024 expired hashes for the current nonce, eight consumed nonces and one boundary record. Unexplained drops and forks beyond the retained evidence keep the payer blocked. Custom readers must support concurrent RPCs and return errors matching `ethereum.NotFound` for missing receipts.

### Verify execution and fills

```sh
go run ./examples/oracle -config "${ORACLE_CONFIG:?set the Oracle configuration path}" -inspect
```

Compare the stored signer, tick and signed block with the submitted candidate. A stored price can remain readable while the channel is disabled. Verify the price transaction's receipt and ordering against the swap. Check `OraclePriceApplied` for the expected pair and tick, then reconcile `MakerFill`, `Swap`, transfers and balance changes including fees and decay. Neither an ACK nor a successful price receipt proves a fill.

## Monitoring and restart

With `-show-calls`, absolute event times and RPC durations use microseconds in fields ending in `_us`. Buffered cutoffs use Unix milliseconds. Concurrent reads overlap. Use each stage's elapsed time instead of adding individual durations.

| Log | Interpretation |
|---|---|
| `oracle_input` | Slot, initiating revision, queue time and head read after queue coalescing. A later signing sample can use a newer revision. |
| `oracle_prepare` | Selected revision, lease wait, bindings, pinned fee height and monitor height. An abandoned attempt may end here. |
| `oracle_sign` | Selected payer's nonce check, estimate, outer signature, observed head and deadline. `final_head_us` includes all post-signature checks, including any fallback and nonce recheck. Nonce and estimation overlap. Do not sum them as wall time. |
| `oracle_payer_failed` | Failed payer selection, nonce and estimate durations, and timeout flag. |
| `oracle_ws` | Marketstream only. Match generation and request ID within a session. `cutoff_ms` identifies the window. Price age can shorten the write budget and cancellations use their own timeout. Zero timestamps mean the stage was unobserved. A timeout or interruption alone cannot establish `NotSent`. |
| `[WS]` and `[WS reply]` | `[WS]` records an attempt. `[WS reply]` records an accepted reply. A rejection or an existing barrier covering a cancellation can omit the reply line. Correlate by UUID and sequence, then use the signed transaction hash for receipt lookup. |
| `gas account`, `gas execution`, `gas reorg` | Check availability, individual nonce consumption and historical corrections. Inspect `outcome=reorg` for a retracted execution even without a correction line. |

Keep stream identifiers and trading data access-controlled. Protect raw transactions, signatures, keys and credentials. Alert on unconfirmed cancellations, persistent account unavailability, unexplained nonce movement and unexpected slot ownership.

When input ends, the publisher drains eligible work and stops the monitor without waiting for a scheduled cancellation retry. **It does not wait for all outstanding transactions to be mined.** A reported slot error causes a nonzero exit even if later requests succeed. Check each affected slot and investigate any unconfirmed cancellation.

### Restart, signer rotation and map changes

1. Stop the prior writer and close the previous session. Reconcile unresolved submissions, cancellation deadlines and payer nonces against the chain and your retained records. A new pool cannot reconstruct private submissions from an earlier process.
2. Verify the clock is ahead of the last issued sequence. Recreate the Oracle client after signer or Oracle rotation. Review the Pair Map again if its generation changed.
3. Reserve a starting major above **every previously attempted version** for the affected pairs. The Oracle publisher keeps this counter in memory. A durable reservation pattern is available in the [Maker publisher](../maker/config.go).
4. Confirm account readiness and permissions. Supply a full Frame snapshot followed by a fresh price snapshot for every active slot.
