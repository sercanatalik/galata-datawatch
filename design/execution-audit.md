# Execution acceptance review

Reviewed the twelve Linear descriptions against datawatch eb0dc7c, algos 8b90177, Desk 66c545b, MCP 7cb731e and Telegram ee0e15c. The verdicts describe that baseline. An archived proposal records a design decision. Operational acceptance also requires evidence that the running process uses the implementation.

| Issue | Evidence | Verdict and remaining check |
| --- | --- | --- |
| GAL-171 | galata-wire/src/exec.rs exercises schemas 1–4. execution.rs has a separate versioned envelope, order resolution and native-only rejection. The deployment matrix is in execution-protocol.md. | Contract covered. The versioned envelope is not the deployed transport. Test an authenticated versioned request through the entire path before enabling it. |
| GAL-172 | galata-exec-core/src/lib.rs handles loss, duplicate fills, stale revisions and cancellation. No transport or strategy dependency. | Partial. Both adapters retain their own lifecycle state. Feed live observations through the reducer and test conflicting venue identifiers, late fills after replacement and recovery of in-flight amendments. |
| GAL-173 | galata-exec/src/both_venues.rs covers two stand-ins and a capability matrix. The paper Engine implements Adapter using its own Input and Step. | Partial. The matrix tests declared support. Exercise each advertised product and policy through actual adapter requests including paper. Derive pacing and renewal still run in derive_serve.rs. |
| GAL-174 | worker.rs shares subject checks, dispatch, age checks and refusal publishing. Both guard suites exist. | Partial. Account event processing and some publishing differ. A lost response is logged but only Hyperliquid client placements receive the explicit unknown update. Verify equivalent strategy reports on both venues. |
| GAL-175 | checkpoint.rs exposes revision-checked writes. The original serve_live.rs checkpoint test uses a disposable halt bucket and a Markets identity. Production callers of Checkpoint were absent. | Open at baseline. Both workers acknowledge before send. Integrate a private placement journal first. Then persist mappings, fills and relationships, reconcile startup cancellations and block takeover until an independently read inventory matches. |
| GAL-176 | Tracked, Slot, Target and sizing are in galata-exec-core. managed.rs delegates through Ctx. Slot restoration is tested. | Partial. The runner still hosts controllers. Persist and restore the complete controller set in the executor, with strategy access to reports only. |
| GAL-177 | conditional.rs tests activation, expiry, stale ticks, halts and restored extrema. Existing Hyperliquid protection is native. | Partial. Watch has no serving-loop caller. Wire a fresh price feed, account grant checks and atomic reduce-only child creation before advertising managed triggers. |
| GAL-178 | composite.rs tests parent fills, competing siblings and expiry. Existing attached orders use native grouping. | Partial. Group has no live caller. Bind desired deltas to durable child commands and reconcile cancellations and simultaneous executions before activation. |
| GAL-179 | schedule.rs holds TWAP identity, fills, expiry and reports. serve_shared_live.rs covers native restart and cancellation. VWAP and iceberg resolve as unsupported. | Native path covered. Verify managed schedule lifetime only if that mode is introduced. |
| GAL-180 | The probe and punter use runner methods. Both strategy suite runs passed the same 235 tests. chain_probe.rs and punter.rs still keep Slot and Target and forward account events. | Partial. Regression counts alone cannot prove decision parity. Compare ordered decisions on identical tapes, including a strategy restart with the executor left running. |
| GAL-181 | exec_client.rs returns native status and grant metadata. Desk decodes reports, MCP passes through execution and Telegram displays account capabilities. | Partial. Telegram lacks per-order normalized reports. Run one shared fixture suite across all consumers for unknown, partial, denied and unsupported outcomes. |
| GAL-182 | The recorder adapter, isolated brokers and independent guard tests cover code paths. The runbook documents rollback and schema retention. | Gated. Keep the legacy path until the above integration checks, signer fencing, account-by-account reconciliation and rollback rehearsal pass. No live inventory was accessed. |

## GAL-175 follow-up

The [optional placement journal](execution-protocol.md#optional-placement-journal) now runs in the shared dispatch function used by both venue workers. Broker tests exercise executor permissions, independent account keys and revision conflicts. Hyperliquid stand-ins exercise restart, unresolved placements, a full store with cancellation, native stops and TWAP. The Derive worker still needs a broker-backed restart exercise. No live account was used. The account snapshot and takeover checks below remain open.

## Verification sequence

1. Prove durable dispatch with the executor identity, a disposable broker, lost replies and stale revisions. Preserve all cancellation routes during failure.
2. Fold account observations into durable state and exercise restart against an independent venue read, including protection and native schedules.
3. Move controller ownership, then activate conditional and composite effects in paper and replay. Compare order-by-order decisions and enforce one writer.
4. Run the cross-client contract suite and each venue's independent guard tests. Follow the [cutover guide](execution-protocol.md) only after the evidence is recorded.
