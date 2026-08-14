# Arbor Trading Control Plane v2

Arbor is the operational control plane for the `trading-research` Kanban
board. It observes and repairs work; it does not generate strategies, place
orders, or replace Hermes workers. Kanban tasks, runs, links, events,
attachments, and notification subscriptions are the operational source of
truth. `TradingResearchLoop` v2 is a disposable cockpit projection rebuilt
from those facts.

## Components and data flow

Inbound Telegram messages are resolved by the board policy at
`kanban.routing.boards.trading-research`. The same policy resolves outbound
task events by lane, then event type, then profile, with an explicit observable
fallback. The native Kanban notification subscription stores the task, run,
correlation, lane, and destination identity. The gateway remains the transport;
the control plane never opens a Telegram connection.

The policy is the only desk table. Migration derives its `chat_id` from the
existing Trading `gateway.profile_routes`, removes only the covered duplicate
Telegram topic routes for that chat, and preserves General topic 1, other
chats, other boards, and non-Telegram routes. The legacy
`trading_research.topic_by_role` subset is removed. Do not copy topic numbers
into scripts or operational configuration.

| Topic | Desk / lane | Profile |
| ---: | --- | --- |
| 10 | QG / executive | `orchestrator` |
| 11 | strategy research | `researcher` |
| 12 | mathematical foundations | `researcher` |
| 13 | strategy engineering | `developer` |
| 14 | market regimes | `researcher` |
| 15 | weird edges / anomalies | `researcher` |
| 16 | backtesting / validation | `tester` |
| 17 | optimization / robustness | `developer` |
| 68 | paper/live execution watch | `tester` |
| 106 | forward testing | `tester` |
| 1490 | Kronos forecasting | `kronos` |
| 1674 | independent review | `reviewer` |

QG/CIO is summary-only. Only an explicit executive lane or event can create a
QG subscription. Research, engineering, validation, robustness, execution,
forward-test, Kronos, and review details remain at their specialist desks.

## Workflows and capabilities

Lanes are concurrent and each task graph is explicit. Documentary research
can go directly to independent review. Executable work adds `developer`
between a falsifiable research specification and deterministic testing, then
may fan into robustness and review. Forecast work can begin with Kronos as a
benchmark, feature, or negative-result provider before researcher
interpretation; Kronos output is not promoted to a strategy by itself. There
is no global `researcher → tester → reviewer` chain.

Capabilities are discovered from the actual profile home: installed
`SKILL.md` assets, resolved Hermes toolsets, configured MCP servers, and
current MCP connection status. Secrets and MCP environment values are
redacted. Arbor uses that inventory to assign work but never widens a
profile's permissions. Researchers own evidence and hypotheses; developers
own executable contracts; testers own deterministic validation; Kronos owns
forecasts and benchmarks; reviewers own independent verdicts; Arbor owns
dependencies, budgets, retries, routing, and executive summaries.

## Lifecycle and recovery

One no-agent cron runs `arbor_trading_control_plane.py` from
`HERMES_HOME/scripts`. Each pulse takes a non-blocking cross-platform file lock,
rebuilds the projection, synchronizes native subscriptions, and emits a bounded
recovery plan. Retry limits and stale-heartbeat bounds come from control-plane
configuration. A concurrent pulse exits without duplicating work.

The same interprocess lock excludes migration, rollback, and a ticker pulse.
Migration additionally holds the native re-entrant cron job lock: it installs
and validates files/config/state, pauses the target and every conflicting job,
then enables exactly one canonical job as its final mutation. `start` fails
closed unless the installed script digest, projection, safe flags, centralized
routing, exact cron content, and disabled conflicts all verify.

Recovery is deterministic and bounded: a stale heartbeat or dead worker is
retryable only below its retry budget, otherwise blocked; iteration-budget
exhaustion is blocked immediately; `needs_input` remains an explicit operator
arbitration state rather than spinning; and a child behind an archived parent
is reported for dependency repair. Every decision carries task/run identity,
attempt, budget, action, and reason. The pulse never starts live/paper trading
or invents new research.

Terminal tasks are excluded before recovery classification. Historical error
text on a completed or archived run therefore cannot make an idle pulse plan a
no-op recovery action.

## Notification receipts and ambiguous delivery

Before transport I/O, the gateway compare-and-swaps the finite lease into a
non-expiring write-ahead `notification_delivery_inflight` intent. Every
successful transport send is then followed by a compare-and-swap ACK that
atomically appends a `notification_delivery_acked` task event. The append-only
receipt records the subscriber-scoped `delivery_id`, source event and run,
correlation identity, profile, lane, destination topic, Telegram `message_id`,
artifact outcomes, and sent timestamp. It survives terminal subscription
cleanup, so delivery can be audited after the cursor row is removed.

The gateway ACKs only after the text and every declared artifact succeed.
Failed artifacts retain the event for recovery. A Telegram timeout whose
remote outcome is ambiguous is recorded as `notification_delivery_unknown`;
its lease remains non-reclaimable until an operator resolves it, preventing a
blind resend after expiry or restart. A process crash leaves the preceding
`notification_delivery_inflight` intent in the same non-reclaimable
quarantine. Terminal cleanup is a CAS over the cursor, lease fields, and
absence of newer deliverable events.

Telegram does not offer a transaction that spans remote acceptance and the
local SQLite ACK. A hard process loss in that narrow post-send/pre-ACK window
cannot prove mathematical exactly-once delivery, so Hermes chooses an explicit
quarantine over an automatic replay: the event and its inflight intent remain
durable, and no ACK is fabricated. Operators must correlate the inflight
receipt with Telegram before any explicit resolution; they must not clear the
subscription or lease directly. Normal success,
transport failure, ambiguous timeout, multi-subscriber divergence, restart,
and cleanup races are covered by the notifier regression suite.

The initial safety flags are:

```yaml
trading_control_plane:
  control_plane_enabled: true
  research_generation_enabled: false
  live_trading_enabled: false
  paper_trading_enabled: false
  routing_policy: kanban.routing.boards.trading-research
```

Repository defaults remain opt-in (`control_plane_enabled: false` and
`recovery.apply: false`). The migration writes the active values above plus
`recovery.apply: true` only after backup and validation; an ambiguous string
boolean is rejected before any live file or cron mutation.

The migration updates job `721b30f0e95f` in place when present, or creates one
canonical job otherwise. It keeps `c8970ec07b55` disabled, disables `Arbor
Crypto Strategy Research`, disables the legacy orchestrator watchdog, and
pauses the legacy `09d52ea33e4a` / `evaluate_orderbook_strategy` experiment.
Spot, Futures, and Orderbook data collectors remain untouched. `start` and
`restart` also enforce exactly one enabled control-plane job.

## State migration

Migration first rebuilds v2 from the live Kanban board. If
`loops/trl-hermes-cockpit-20260729/state.json` exists, only its non-operational
annotations (goal, scope, hypotheses, and limits) are retained with a source
digest. Iteration, status, retry, and failure counters are never imported. The
legacy file is retained as audit history.

Each file replacement is atomic. Cron mutations use the native `cron.jobs`
APIs and locks. Before the first mutation, backups and a manifest are written
under `HERMES_HOME/migrations/trading-control-plane-v2/`. Re-running migration
converges without rewriting already identical config, script, cron, or
projection state. Backup files are owner-only on POSIX; on Windows migration
removes inherited ACLs and grants full access only to the current identity,
failing closed if that protection cannot be established. Rollback validates
the manifest and every backup digest before touching live state, restores cron
jobs last, and never deletes the legacy audit history.

Rollback restores the pre-migration config, cron jobs, installed script, and
prior v2 projection. It does not delete the legacy audit file:

```powershell
hermes trading-control-plane migrate --rollback
```

## Runbook

```powershell
hermes trading-control-plane status
hermes trading-control-plane doctor
hermes trading-control-plane check
hermes trading-control-plane migrate
hermes trading-control-plane migration-verify
hermes trading-control-plane start
hermes trading-control-plane stop
hermes trading-control-plane restart
hermes trading-control-plane routing-test
hermes trading-control-plane state-rebuild
hermes trading-control-plane pulse
hermes trading-control-plane e2e-dry-run
python -m hermes_cli.trading_control_plane_qualification preflight
```

`status`, `doctor/check`, `routing-test`, and `migration-verify` are read-only.
`state-rebuild` replaces only the disposable projection. `pulse` runs one
bounded synchronization. The dry-run creates a temporary Kanban database and
12 synthetic desk tasks, then generates real terminal Kanban events and passes
them through the native notification lease and durable ACK/CAS protocol. A fake
transport records eleven detailed specialist deliveries and one separately
produced executive summary. Re-leasing and stale ACK attempts prove durable
deduplication; outbound messages are marked terminal to prove loop prevention.
This proves local routing behavior, not live Telegram delivery, and performs no
network or trading operation.

Each subscriber is routed from its own next unseen event, so divergent cursors
and a failed/inactive transport do not block or misroute healthy subscribers.
A stable subscriber-scoped `delivery_id` identifies retries and receipts.

The reproducible operational protocol and the 2026-08-14 live evidence are in
[`trading-control-plane-v2-operational-qualification.md`](trading-control-plane-v2-operational-qualification.md).
Quarantined `inflight`, `unknown`, or retry-`exhausted` notification deliveries
must be reconciled only with the explicit, identity-confirmed `hermes kanban
notify-resolve` procedure in
[`kanban-notification-delivery-recovery.md`](kanban-notification-delivery-recovery.md).

The installed cron command is equivalent to:

```powershell
& <Hermes Python> "$env:HERMES_HOME\scripts\arbor_trading_control_plane.py"
```

Hermes executes it with the active Python interpreter as an argument list,
without `shell=True`. Paths are profile-scoped through `HERMES_HOME`.

After `migrate`, restart the Hermes gateway so it reloads inbound routes from
the central board policy:

```powershell
hermes gateway restart
```

The Windows verification command used Git Bash and the repository wrapper:

```powershell
& 'C:\Program Files\Git\bin\bash.exe' -lc `
  'HERMES_PYTHON=venv/Scripts/python.exe scripts/run_tests.sh tests/test_trading_control_plane_ops.py -q'
```
