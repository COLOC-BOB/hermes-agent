# Arbor Trading Control Plane v2 operational qualification

This runbook qualifies the control plane without enabling strategy research,
paper trading, live trading, model optimization, or exchange execution. It
uses synthetic, deterministic cards marked `[ARBOR-V2-QUAL]`; Kanban remains
the only source of operational truth.

## Protocol

1. Capture repository, process, cron, Kanban, subscription, lease, backlog,
   projection, and safety-flag baselines. Back up the live board and verify its
   SQLite integrity and SHA-256 digest.
2. Run the fail-closed preflight. It requires the centralized 12-route policy,
   gateway multiplexing and dispatcher, exact installed profiles and tools,
   Kronos skill resolution, one control-plane job, disabled legacy/research
   jobs, recovery application, and research/live/paper flags set to false.
3. Create all cards as `scheduled`, with their lane and notification
   subscription in the same transaction. Release the ten detail cards, then
   independent review, then the single executive verdict.
4. Require a real task run, expected profile/lane, deterministic JSON artifact,
   completed event, durable Telegram receipt, expected topic and one ACK for
   every desk. QG is released only from the reviewer handoff.
5. Exercise anti-replay, multi-subscriber cursor divergence, transport
   failure, ambiguous timeout, artifact failure, cleanup races, cross-board
   rejection, recovery CAS, state rebuild, gateway restart, and idle pulses.
6. Preserve tasks, runs, attachments, events, delivery receipts, and recovery
   audit events. Remove only terminal subscriptions through the native CAS.

The runner is deliberately fail-closed:

```powershell
python -m hermes_cli.trading_control_plane_qualification preflight
python -m hermes_cli.trading_control_plane_qualification prepare
python -m hermes_cli.trading_control_plane_qualification release --run-id <id> --stage details
python -m hermes_cli.trading_control_plane_qualification release --run-id <id> --stage reviewer
python -m hermes_cli.trading_control_plane_qualification release --run-id <id> --stage qg
python -m hermes_cli.trading_control_plane_qualification finalize --run-id <id> --operational-checks <checks.json>
```

`prepare` and `release` are the only mutating runner commands. Workers and the
gateway use the ordinary dispatcher, Kanban lifecycle, outbox, Telegram
adapter, and durable ACK primitives.

## Qualified live run — 2026-08-14

`QUALIFICATION_RUN_ID=ARBOR-V2-QUAL-20260814T174558Z-ff1e4ff8`

`OVERALL_STATUS=PASS`

`ARBOR_V2_OPERATIONALLY_QUALIFIED=YES`

This result qualifies the operational control plane only; research, paper
trading, live trading, model optimization, and exchange execution remained
disabled throughout the run.

| Topic | Lane | Profile | Task | Run | Telegram message | ACK event | Result |
| ---: | --- | --- | --- | ---: | ---: | ---: | --- |
| 10 | executive | orchestrator | `t_734c2d46` | 1932 | 1961 | 16293 | PASS |
| 11 | strategy_research | researcher | `t_ef0b7a4d` | 1921 | 1945 | 16234 | PASS |
| 12 | mathematical_foundations | researcher | `t_072221a8` | 1926 | 1949 | 16250 | PASS |
| 13 | strategy_engineering | developer | `t_4aa0fe44` | 1922 | 1943 | 16228 | PASS |
| 14 | market_regimes | researcher | `t_c0dcc8d3` | 1928 | 1953 | 16262 | PASS |
| 15 | weird_edges | researcher | `t_d53cb407` | 1930 | 1957 | 16273 | PASS |
| 16 | backtesting | tester | `t_64af1f0b` | 1923 | 1941 | 16224 | PASS |
| 17 | robustness | developer | `t_7d34bd57` | 1927 | 1951 | 16252 | PASS |
| 68 | execution_watch | tester | `t_4679e32b` | 1925 | 1947 | 16242 | PASS |
| 106 | forward_testing | tester | `t_5ef6992d` | 1929 | 1955 | 16266 | PASS |
| 1490 | kronos_forecasting | kronos | `t_2347f0a9` | 1924 | 1939 | 16218 | PASS |
| 1674 | independent_review | reviewer | `t_8aa8b793` | 1931 | 1959 | 16283 | PASS |

All 12 cards completed after the controlled restart. Their receipts contain 12
distinct subscriber-scoped delivery IDs and 12 distinct Telegram message IDs.
Every artifact proof is exactly `attempted=1`, `delivered=1`, `failed=0`, with
the expected redacted item identity and destination. Topic 10 received exactly
one QG executive summary and zero detail-desk deliveries. Pending deliveries,
stuck claims, and temporary qualification subscriptions are all zero.

The earlier run `ARBOR-V2-QUAL-20260814T144220Z-47612b4d` remains historical
evidence only. It was correctly reported `BLOCKED` because its restart preceded
its ACKs; it is not the current qualification result.

## Code identity and restart evidence

The mission was evaluated on branch
`test/arbor-v2-operational-qualification`, with ancestry reference
`0fb5b35a...` and pre-mission HEAD `16a74e97...`. Seven pre-existing dirty
changes were preserved and excluded from the mission-change criterion. The
mission commit was still pending when this document was written, so no final
commit hash is asserted here.

The restart proof is composite and ordered. The earlier gateway instance ACKed
through event 16170; PID 19300 was then drained. PID 18316 started with Telegram
polling, the 12-topic multiplex, dispatcher singleton, and configured profile
concurrency active. The current 12-desk run was created and completed on that
new process. It produced no replay, duplicate, lost event, stuck claim, or QG
flood, thereby qualifying both the already-ACKed history and new post-restart
delivery path.

## Recovery, multi-subscriber, rebuild, and idle evidence

The multi-subscriber probe `t_faa9b70d` completed at event 16298. Consumers A
and B ACKed independently at events 16300 and 16302; old-event replay count was
zero and both terminal subscriptions were removed (`subs=0`).

The controlled recovery probe `t_309c0c02` used run 1934 for the blocked
attempt and run 1935 for successful completion. Recovery event 16308 was unique
and replaying the same decision was idempotent. Telegram message 1963 reported
the blocked state and message 1964 the completion; double dispatch count was
zero.

Two successive rebuilds produced revision
`6d26a83ed3c93e139d29a5f2ce91c578164300d39825c0497155567a7b73b216`,
`last_event=16322`, and `tasks=751`. Task/run identities, verdicts, lanes,
routing metadata, and delivery evidence were preserved.

Four consecutive idle pulses left `tasks=751`, `runs=1935`, `events=16322`,
`subs=7`, and `claims=0` unchanged. They created zero tasks and produced zero
Telegram deliveries, LLM calls, or recovery mutations.

## Isolation, safety, and review result

Domain isolation rejected both the `massa-tester` profile and a mismatched
board invocation without mutation or information leak. Direct cross-board
invocation coverage was necessarily bounded, but the fail-closed mismatch and
zero-mutation evidence satisfied the operational gate.

Research, paper-trading, and live-trading flags were all false. Exactly one
control-plane job, `721b30f0e95f`, was active; legacy job `c897` remained
disabled. Preflight and doctor both reported PASS.

The final hermetic Windows matrix passed **182/182** tests across state,
qualification, ops/migration, routing, Telegram notifier, API wake, CLI,
gateway mixin, TUI poller, and the parallel runner. The final independent
read-only reviewer verdict was **PASS**, with blocker count zero and high count
zero.

Explicit artifact admission is write-ahead and fail-closed. A declared artifact
that is missing, rejected by the media allowlist, malformed, or unsupported by
a wake-only transport produces a redacted `index`/`kind` tombstone and durable
non-expiring quarantine before transport I/O. Canonical aliases collapse to one
identity. Scratch cleanup preserves provenance: explicit deliverables remain
`artifacts`, while summary/result discoveries are emitted as `prose_artifacts`
and retain best-effort reference semantics.

One MEDIUM historical debt remains: legacy cursor-only advances that predate
durable delivery receipts cannot prove transport delivery and retain their
older audit semantics. SQLite 3.45.3 WAL behavior remains an environmental
MEDIUM risk to monitor through integrity checks and backups; neither condition
invalidated the evidence for this run.

## Diagnostics and release gate

Use these read-only checks first:

```powershell
hermes trading-control-plane status
hermes trading-control-plane doctor
hermes trading-control-plane migration-verify
hermes trading-control-plane routing-test
python -m hermes_cli.trading_control_plane_qualification finalize --run-id <id> --operational-checks <checks.json>
```

Pass `--operational-checks <checks.json>` only after an independent process has
validated every required check. Missing or false keys make `finalize` fail.

Investigate every unresolved `notification_delivery_inflight`,
`notification_delivery_unknown`, or `notification_delivery_exhausted` before
retrying. An inflight record is the
write-ahead intent left by a crash before the local ACK; it is deliberately
non-reclaimable. Correlate its subscriber-scoped receipt and destination with
Telegram, and do not clear or retry it automatically. A missing
`notification_delivery_acked` receipt means delivery is not proven. Never infer
success from terminal task state or delete a subscription/lease manually.
Resolve proven outcomes only through the explicit, confirmation-gated
`hermes kanban notify-resolve` workflow documented in
[`kanban-notification-delivery-recovery.md`](kanban-notification-delivery-recovery.md).

This run satisfies the operational release gate for Arbor Trading Control Plane
v2. It does not itself authorize research or trading: those capabilities remain
subject to their separate enablement, safety, and operator-approval controls.
Preserve the run artifacts and continue to treat any future unresolved lease,
receipt mismatch, route drift, safety-flag change, or process/code mismatch as
a new fail-closed qualification condition.
