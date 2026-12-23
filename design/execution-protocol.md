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

At startup compare the complete open set, fills since the last checkpoint and current positions. Import authoritative cancellations, including those by startup cleanup, and recheck surviving protective orders. Missing protection, unmatched orders and ambiguous outcomes require investigation. Keep risk additions disabled until resolved. Preserve venue guards and protective cancellation exceptions throughout. The legacy consumers still acknowledge on receipt. Enabling the snapshot path requires a bucket, signer fencing and verified handover for that account.

## Conditional protection

Fixed stop loss and take profit use inclusive thresholds against the selected mark or closing touch. Trailing stop loss can start immediately. Trailing take profit requires a favorable activation level. Both follow the best close after activation and fire on a fractional retracement. Like the runner’s Exits rule, long positions use the bid and shorts the ask for touch pricing. The evaluator also records the last observation, best price and latched trigger across restarts.

Reject future, stale, repeated and wrong-source observations. A halt latches a crossing without authorizing a new order. Require a fresh tick after resume. Expiry wins at the deadline. Persist firing and the reduce-only child in the same transaction. Reconcile failures before retry. Existing native protection remains under the venue and its guard exceptions. Managed market exits are limited to simulation until a live pricing policy is explicitly supported. A limit exit can remain unfilled. No managed evaluator runs on the legacy stream.
