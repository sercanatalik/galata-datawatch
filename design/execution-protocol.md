# Execution contract

The legacy dispatch stream carries schema 1 for ordinary commands, 2 for protection, 3 for native TWAP and 4 for owner actions. Each reader checks the schema against the command. Keep these readers and their omission defaults for the lifetime of stored messages. A protocol v1 envelope uses a separate discriminator and must never be published directly to this stream.

| Route | Permitted instructions after authorization | Additional checks |
| --- | --- | --- |
| Hyperliquid algo | Limit GTC, IOC and ALO | Account assignment, strategy scope, exposure, ledger freshness, halt and independent guard |
| Hyperliquid shared | Algo limits as above. Granted clients can also submit position TP/SL, attached market exits and native TWAP | Client grant, identity, rate and position checks. Desk and Telegram can act by venue ID on non-algo orders. Other clients act on their own orders |
| Derive algo subaccount | Limit GTC, IOC and post-only | Key standing, MMP, Greeks, pacing and renewal. No shared clients |
| Paper | Market and limit, GTC and IOC | Simulator terms and journal. No ALO |

Live market-like execution requires an explicit worst price and IOC. No unbounded market or FOK guarantee is advertised. Native TP/SL closes at market subject to venue protection. Trigger orders and reduce-only protection have separate cancellation rules. A halt blocks risk additions while cancellation remains possible. Native schedules may keep running during worker outages. A managed trigger cannot act without fresh data and a running worker.

The authenticated boundary supplies the owner and resolves the route. Capabilities describe implementation support only. Keep grants and pre-trade checks at admission and repeat the independent checks before signing. Do not infer rejection from an unreadable response. Reconcile unknown outcomes by account and venue identity before another submission.

## Recovery and handover

Use a dedicated, file-backed JetStream KV bucket per deployment with no expiry, no eviction, private account-scoped grants and capacity alerts. An account snapshot commits related children, fills, venue mappings, position projections and managed relationships together. The existing halt and TWAP buckets have unrelated readers and retention. A single KV record bounds transaction size. Stop admission before exceeding broker payload limits. Keep the audit stream separately for longer histories.

Read the checkpoint and take exclusive ownership before dispatch. Fence the old process at the signer before takeover. KV revision checks prevent stale writes but cannot retract a signed request. Reserve the intent, stage the operation, then commit with the last observed revision. Release a send effect only after successful CAS. Discard local effects on failure. After a timeout reread, never retry a send from the outbox. Persist a definitive reply or mark the result unknown. A restarted strategy reads its existing child.

For takeover or rollback, call `Checkpoint::read` before collecting independent inventory. Pass that revision to `Checkpoint::handover(expected_revision, &inventory)`. A change before the internal read or during the conditional write invalidates the evidence even when all visible orders and positions match. Discard both reads on conflict and recheck signer fencing before repeating reconciliation.

At startup compare the complete open set, fills since the last checkpoint and current positions. Import authoritative cancellations, including those by startup cleanup, and recheck surviving protective orders. Missing protection, unmatched orders and ambiguous outcomes require investigation. Keep risk additions disabled until resolved. Preserve venue guards and protective cancellation exceptions throughout. By default, both consumers acknowledge valid commands before dispatch. Enabling the snapshot path requires a bucket, signer fencing and verified handover for that account.

## Optional placement journal

For isolated testing, set `journal_placements = true` under the relevant `[exec.<venue>]` table after provisioning the broker and executor grants. The default is false. Both workers use the file-backed `PLACEMENTS` bucket. A key combines the venue, account alias and lowercase client order ID. The executor can access all accounts in the bucket. The keys separate records within that trust boundary.

After routing and schema checks, the worker reserves the key at revision zero before dispatching an ordinary, attached, trigger or TWAP placement. It attempts to record the outcome against that revision before acknowledging the delivery. A duplicate of a confirmed submission returns a repeat. A prior refusal remains refused. Pending, unknown or conflicting records prevent dispatch. Cancellations and amendments bypass the placement journal. Enrolled single-order withdrawals use the account revision described below.

A failed reservation prevents dispatch and the worker acknowledges the delivery after attempting to report uncertainty. If the final write fails, the initial claim still blocks a repeat. Each journal operation has a one-second timeout. Check the venue before retrying any uncertain request, including one with no visible record. Never switch IDs or clear a claim to force a retry.

The bucket keeps the latest revision per key without expiry and refuses new writes at 4 MiB. Size the store, monitor capacity and define safe retention before rollout. The result stores the command, outcome category and any venue and client order ID pairs returned by the adapter. Earlier entries without mappings remain readable. Full account recovery still requires managed protection reconciliation and distributed signer fencing. Keep the feature disabled in production pending those checks.

## Replaying a versioned checkpoint

Use `Checkpoint::read` before collecting venue history. Keep the revision and snapshot together. With signing authority fenced, pass that pair to `Checkpoint::recover` alongside independent inventory and ordered, account-scoped observations. Each placement confirmation names the original request revision. Supply confirmed trades with their unique execution ID, side and positive quantity. Supply an explicit cancellation for startup cleanup. Omit zero positions from the inventory.

Recovery checks the venue, account, instrument and both order identifiers. It deduplicates fills per child, compares projected positions, working orders and managed state, then writes one revision. A stale revision or mismatch requires a fresh read. A lost write acknowledgement requires rereading the checkpoint before acting. No replay operation issues venue commands.

### Startup checks

With journaling enabled, both workers check for an existing account checkpoint after startup cleanup. A missing checkpoint keeps the placement journal path. No account is automatically enrolled. Dedicated accounts with an unmanaged checkpoint (unit managed state) replay attributed trades against existing order mappings and compare the resulting positions to an independent venue read. This path requires an empty post-cleanup order set. It never infers a cancellation from an absent order.

The verification timeout is five seconds per account. A full Hyperliquid page of 2,000 fills or Derive page of 1,000 trades, multiple Derive pages, unsupported account state, missing identifiers, a failed read or drift requires manual review. Affected accounts show `recovery_blocked` in the executor report. Placements and amendments are refused before reservation. Cancellation remains available. Reconcile the evidence and restart to recheck. Never delete a checkpoint to remove a block.

### Continuous updates for verified accounts

The worker keeps the revision returned by startup verification. For each supported placement it claims the placement ID, commits a pending child with its side and owner, runs the usual venue checks, dispatches, then records the result and completes the claim. The two writes use separate keys. A crash between them can leave a pending record that requires investigation. A revision conflict stops further risk additions. The worker never takes a newer revision to retry a failed write.

This path covers ordinary strategy placements on the main Hyperliquid dex and on Derive, including resting Derive limits. Enrolled accounts refuse client amendments, named dex placements, triggers, attached orders and TWAPs. These restrictions apply only after verifying an existing account checkpoint.

The account stream supplies fills and explicit venue cancellations. Fills are identified by order and trade, with direction checked against the reserved child. A cancellation request alone leaves the child unchanged. A conflicting execution, missing mapping, ambiguous dispatch or failed checkpoint write latches the recovery block. Cancellation remains available. A stale worker may already have signed a request before losing its revision. Keep production journaling disabled.

### Derive signature renewal

Both the renewal timer and the command pacer check the enrolled account before replacing an order. A renewal requires the current ID, an open child without fills, the existing key, universe and MMP checks, and a successful reservation at the held account revision. An explicit response must identify the cancelled predecessor and the new open order with the same account, label, instrument, direction, size and price. An incomplete reply leaves a pending operation for investigation. Never resend it automatically.

The current ID alone enters the open inventory. Earlier IDs remain mapped to the same child, and trade IDs are scoped to their venue order. A delayed cancellation of a predecessor cannot close its replacement. A fill on an earlier ID may mean the new order is oversized. The worker records the fill and blocks risk additions. Inspect the remaining orders and reconcile the account before resuming. The guard and cancellation routes remain available.

A checkpoint with replacement history requires a reader that understands predecessor IDs. Keep older binaries away from these accounts during rollback. Startup cleanup still requires evidence of each closed order. Neither signature expiry nor absence from an open-order list proves cancellation.

### Managed controller recovery

Use `Snapshot<Controllers>` for a dedicated managed account. The executor checkpoint API restores tracked orders, quote slots and position targets together. This is a passive recovery operation. It cannot call a strategy, sign a request or start a retry.

1. Fence the previous signer and read the current revision before collecting evidence. Freeze admission. Read the revision of the independent declaration index saved with `Checkpoint::declare` when managed intent relationships were admitted. Never infer permission from a legacy placement. Include every active and retained order, its client and venue IDs, side, quantity, limit and reduce-only flag. Each controller requires explicit managed permission.
2. Collect ordered account fills and confirmed cancellations or full-fill updates. Include the executions before the corresponding full-fill notice. Supply the final positions and all working client and venue ID pairs. A missing order alone cannot close a child.
3. Call `Checkpoint::recover_registered` with the initial checkpoint and declaration revisions, venue inventory and events. It looks up each algo assignment and every confirmed limit placement before invoking `restore_controllers`. Unknown placements, missing venue mappings and changed assignments block recovery. The executor checks the roster and child state before and after replay. A conflicting event or revision aborts the write. Re-read after an uncertain write acknowledgement.
4. Use `controller_reports` with the authenticated owner to read normalized child reports. An idle target returns an empty list. Retry deadlines, desired quotes, targets and retained orders remain in the executor snapshot.

After committing the checkpoint, the executor publishes each strategy’s normalized reports under its permanent algo number. Publication is separate for each owner. A delayed write cannot replace a newer revision. On publication failure, the error identifies the committed checkpoint. Re-read it before taking further action. Other owners may already have received their reports.

To retry publication, keep admission frozen and the prior signer fenced. Read the committed checkpoint revision and the declaration revision, then collect fresh independent inventory. Call `Checkpoint::republish_registered` with those revisions and the inventory. This rechecks assignments, placements, positions and open orders without replaying frames, advancing the account revision or emitting venue commands. Missing and older reports can be published. Identical reports and newer revisions are left alone. An unreadable report or different content at the same revision requires investigation. If the inventory changed, reconcile the account before attempting another publication.

An enabled algo can read its latest published recovery with its bearer token at `GET /v1/exec/{venue}/{alias}/recovered-controllers`. Markets resolves the strategy and number from the assignment and checks every child before returning data. HTTP 204 means no published report. Real-account algos that enable `reads_recovered_controllers` receive `on_recovered_controllers` before each `on_start`, including after re-enable. An empty read delivers `None`. A failed read stops that startup. Paper accounts skip this read.

The revision identifies historical evidence. The book and report are read separately and can differ. Neither a report nor its absence authorizes retry, replacement or controller takeover.

This API requires a complete managed account, with no pending requests, ambiguous outcomes, unverified amendments or Derive predecessor chains. Mixed native and managed accounts, live declaration admission and live scheduling are still outside the serving path. The legacy workers continue to block managed snapshots. Keep automatic controller takeover disabled.

### Local executor ownership

The binary holds an exclusive OS lock on `.exec-<venue>.lock` in the configured status directory before loading signing credentials. Leave the file in place across restarts. The operating system releases the lock on process exit. The independent guard remains separate. Other hosts, other status directories and older binaries can still use credentials. Fence the previous signer independently before any transfer of authority.

### Journaled signer ownership across hosts

With `journal_placements = true`, both executor binaries also require an exclusive `PLACEMENTS` claim at `v1.signer.<venue>` before reading signing keys. Use one persistent broker cluster for all contenders. The store must retain entries indefinitely and reject new writes when full. Never reset or replace it under a running signer. The claim has no expiry and only a successful shutdown releases its own revision. A failed start, service error, full store or crash can require manual recovery.

On a blocked start, stop automatic restarts. Confirm the previous process is stopped and cannot sign again, revoking its venue credential if uncertain. Keep independent guards running. Inspect the recorded revision and reconcile pending sends, positions and protection with venue history. Only after fencing and reconciliation may an administrator delete that exact revision. If the revision changes, restart verification. Never clear ownership based on age or heartbeat alone. This interlock cannot revoke a copied key or exclude legacy or unjournaled processes.

## Conditional protection

Fixed stop loss and take profit use inclusive thresholds against the selected mark or closing touch. Trailing stop loss can start immediately. Trailing take profit requires a favorable activation level. Both follow the best close after activation and fire on a fractional retracement. Like the runner’s Exits rule, long positions use the bid and shorts the ask for touch pricing. The evaluator also records the last observation, best price and latched trigger across restarts.

Reject future, stale, repeated and wrong-source observations. A halt latches a crossing without authorizing a new order. Require a fresh tick after resume. Expiry wins at the deadline. Persist firing and the reduce-only child in the same transaction. Reconcile failures before retry. Existing native protection remains under the venue and its guard exceptions. Managed market exits are limited to simulation until a live pricing policy is explicitly supported. A limit exit can remain unfilled. No managed evaluator runs on the legacy stream.

## Cutover and rollback

The deployed command format remains schemas 1–4. The two live loops now share consumption, subject binding, freshness, dispatch and outcome classification. Each process still owns its credentials, heartbeat, startup rules and independent guard. The runner delegates managed actions to the core through its callback context. It still hosts that controller. The versioned checkpoint path is separate from legacy acknowledgement and is not enabled by deploying a new reader.

Before retiring an account's current controller, record the following evidence in the deployment log.

1. Pin the worker, client and runner builds. Publish the datawatch revision before building dependent strategies elsewhere. Run the tests below against the exact candidates.
2. Stop new risk, drain the command stream and fence the prior writer and signer. Keep the independent guard running. Record the guard heartbeat, open orders, positions, schedule IDs, remaining quantities, trigger prices and reduce-only flags. For shared accounts separate external orders from client and strategy ownership. Preserve protection through startup cleanup.
3. Compare the durable state with an independent venue read using the same account scope. Include any fills and changes since the prior read. Supply the complete managed inventory to the handover check. A missing checkpoint is not an empty account. A changed revision, pending outbox, partial read, duplicate owner or missing protection blocks transfer. Resolve each ambiguous order by its actual venue history before proceeding.
4. Enable exactly one controller. Verify a fresh heartbeat, grant denials, cancellation, halt, guard independence and order ownership before resuming. Never enable a managed replacement for a native-only request. Do not move a managed trigger to a process without a fresh reference feed and restart support.
5. To roll back, freeze additions again, fence the candidate, reconcile its last durable revision and all venue outcomes, then restore the previous pinned reader and controller. A legacy reader cannot adopt versioned managed state. Keep the controller servicing those obligations until they expire, are explicitly withdrawn or are transferred with equivalent guarantees. Never replay an outstanding placement to fill a gap.

Retain the legacy decoders, subject permissions, refusal and update fields, idempotency keys and TWAP mapping bucket until all outstanding orders, recovery windows, stored messages and rollback candidates have aged out. No deletion is time-based alone. Confirm the last consumer and archived replay can read the retained versions before removing a decoder.

### Verification

Run from galata-datawatch with the repository's pinned nats-server on PATH. These tests run isolated brokers and venue stand-ins.

```sh
cargo test --locked --no-fail-fast -p galata-wire -p galata-exec-core -p galata-exec -p galata-paper -p galata-markets -p galata-algo
(cd ../galata-algos && cargo test --locked --features replay --lib)
(cd ../galata-desk && cargo test --locked -p galata-desk-core)
(cd ../galata-mcp && cargo test --locked)
(cd ../galata-telegram && node --test tests/*.cjs)
```

The recorder in both_venues.rs exercises another adapter without importing a strategy or a signer. The broker checkpoint test covers conflicting writes, mismatched protection and lost responses. The live stand-ins exercise independent guard and halt behavior. Passing these tests does not certify any live account's inventory.

### Paper exit replay

For an authorized paper account, call `Engine::protect` with an existing position and a matching reduce-only child. Feed the simulation ordinary market envelopes. The selected mark or closing touch must carry a fresh venue timestamp after admission. `pause_exits` latches crossings for that account. Resume requires a later observation. The engine matches the child and consumes its watch in one fold. Snapshot the engine after admission and pause changes as well as after market events. A reset, cancellation or flat position disarms the pending exit.

These are in-process simulation calls. They do not add a Markets endpoint or change the paper command stream. Replay drivers must record admission and pause inputs if replay starts before their checkpoint.

### Paper linked orders

`Engine::link` accepts a managed relationship and GTC limit templates for one strategy, instrument and account. Each template must carry the full size. Parent-dependent exits must oppose the entry and be reduce-only. Use OTOCO for two alternative limits. The paper API rejects Bracket before reserving any IDs because limit templates cannot encode its stop loss. Linkage alone supplies no trigger. A stop requires a separate conditional instruction and cannot be expressed by passing a plain limit.

The paper engine applies a matching batch before withdrawing siblings. Concurrent winners produce a reconciliation refusal in the step and cancel remaining group orders. A member cancellation withdraws the entire group. Individual amendments are refused. Expiry precedes matching at the deadline. Snapshot after admission. This simulation does not promise venue-atomic grouping.

## Versioned shared-client submission

POST `/v1/exec/hyperliquid/acct/intents` with the shared client's bearer token and JSON such as the following stand-in request.

```json
{"protocol":"1","body":{
  "venue":"hyperliquid","alias":"acct","ticker":"BTC","owner":{"client":"mcp"},
  "intent_id":"intent-1","logical_id":"intent-1","permission":"native_only",
  "value":{"submit":{"side":"bid","size":"1","instruction":{"limit":"100"},"policy":"post_only","reduce_only":false}}
}}
```

The owner and account must match the authenticated grant and path. Both IDs must equal the client order ID. The route uses the existing default market and strategy selection, risk checks and duplicate handling. It accepts plain GTC, IOC and post-only limits and separately granted native TWAPs without a time policy. Conditional orders, FOK, VWAP, iceberg and multi-order identities are rejected. Successful responses wrap the existing order result in a protocol 1 envelope. After a lost reply, query `GET /v1/exec/hyperliquid/acct/orders/intent-1` with the same credential before taking further action. An unknown outcome gives no permission to submit a replacement.

The Hyperliquid worker scopes running native schedules and placement repeats to the account alias plus client order ID. Slice identity is local to the account and TWAP. Recovery and live delivery use the same accounting, ignoring duplicate or blank trade IDs, nonpositive quantities and decimal overflow. The venue continues slicing during a worker outage. Managed TWAP, VWAP and iceberg remain unavailable.

## Executor-owned strategy withdrawals

On a dedicated, fenced and independently reconciled account with placement journaling, an operator can enroll a new empty checkpoint as `AccountState::new(venue, alias, Some(Withdrawals::default()))` using the types in `galata_exec::checkpoint::withdrawals`. Use conditional creation only. Never create a replacement over an existing checkpoint. The previous null policy remains readable and keeps legacy behavior. A legacy reader cannot adopt the new object. This policy covers mapped ordinary strategy limits only. It excludes shared clients, protective orders, TWAPs and automatic placement retries.

The worker records a requested cancellation against the original account, strategy, instrument and child before dispatch. It reserves at most three attempts, at least five seconds apart, after transport failure. Each venue loop selects at most one due retry per second. Derive retains its pacer and refuses a queued renewal while the label has an outstanding withdrawal. A matching outstanding request does not start another timer. A confirmed venue response stops the timer. Only a matching terminal ledger fact retires an accepted cancellation. A definitive refusal returns control to the caller. A revision conflict or exhausted retry budget blocks additions and requires reconciliation. Direct cancellation remains available if persistence fails.

Blocking an account for any reason ends the worker's retries there. It publishes `withdrawal_released` with the client ID for each outstanding withdrawal, including one the venue accepted that the ledger has not closed. The runner resumes its own cancellation timer. This is not a refusal, which a strategy reads as an order that is gone: a released order may still rest. The worker retries unacknowledged notices on its one-second withdrawal tick, spending at most 250 ms per batch. Repeated releases for the same delegation are harmless. Broker acknowledgement confirms storage only. The retry queue is in memory, so reconcile pending withdrawals after a worker restart or a disconnected runner. A runner from before this status ignores it and keeps waiting, so update runners before enrolling an account. `/v1/health` states the account as a `recovery-blocked` warning until it is reconciled and the worker restarted.

A worker restart still performs venue cleanup. Startup compares against an empty pending set and refuses unresolved withdrawals. Fence the old signer, obtain explicit fills and cancellation evidence, fold them against the original checkpoint, call `Withdrawals::reconcile` to prune terminal obligations and verify independent inventory before any conditional handover. Never drop a pending record to make the comparison pass.

The strategy window carries an executor update with status `withdrawal_owned` and the original client ID after durable reservation and a successful or uncertain cancellation attempt. It is an acknowledgement of responsibility, never proof of cancellation. A connected runner stops the matching cancellation timer, including across an in-process strategy replacement. Refusal and terminal account updates clear that ownership. A missing acknowledgement leaves the runner's fallback intact. The executor coalesces repeated requests during the uncertain interval. Explicit account and strategy cancellation remain available.

### Changing the withdrawal owner

1. Freeze new risk and drain both the command stream and outstanding orders. Confirm the previous signer and controller are fenced. Keep the independent guard running.
2. Read the existing account revision and collect fresh venue positions, an empty open set and any intervening terminal observations. An absent order alone cannot prove cancellation.
3. Use `Checkpoint::transfer_withdrawals(revision, enable, &inventory, facts)` with an independent `Inventory<()>` for this dedicated account. Set `enable` to true for enrollment and false for rollback. The operation validates scope, replay, positions, remaining obligations and ownership direction before one conditional write. Any conflict requires new evidence.
4. Reopen the returned revision using the intended reader. Verify order history, positions and outstanding obligations before enabling a single writer. A rollback returns the withdrawal policy to null. Readers must still understand all other retained state, including Derive predecessor mappings.

### Reconnecting a strategy

A fresh real runner reads its strategy's positions and open orders. A broker response indicating there is no publication retains the existing empty default. Other read errors, malformed projections, incomplete rows and duplicate identities prevent startup. The strategy window can lag the venue. A clean read cannot substitute for independent reconciliation during a transfer.

The chain probe follows and adopts a single eligible existing bid. If competing bids or invalid terms prevent a unique choice, it pauses new option bids until the operator reconciles the book and restarts or re-enables the strategy. Position-based hedging continues independently. Punter uses the existing open-order book to recover each side as its instrument becomes active.

### Paper broker recovery

After initial catch-up, a reader disconnect or an ordered consumer error causes
the paper service to reopen both consumers. The service marks `caught_up` false
when it enters recovery. A pending account publication can delay this transition
until it is acknowledged. Check report freshness as well as the flag.

The replacement consumers start at the runner's next market and order sequences.
A pending market backlog holds new commands until the reader reports no more
pending messages. An empty backlog requires no new quote. The existing journal,
output numbers and publication cursor stay in use. This procedure assumes the
broker retained its streams and sequence history. It cannot reconstruct events
that have already expired or recover from a replacement store with reset sequences.
