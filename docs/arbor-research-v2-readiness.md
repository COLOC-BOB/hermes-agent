# Arbor Research v2 readiness

This document defines the boundary after the Hermes canonical cleanup. It is a
readiness contract, not an Arbor Research v2 design and not authorization to
generate hypotheses, run backtests, paper trade, or trade live.

## Canonical set

- `AGENTS.md` and the scoped child `AGENTS.md` files govern repository work.
- The runtime `SOUL.md` governs generic identity and conversation isolation;
  it contains no market, asset, timeframe, research, or topic-routing policy.
- `docs/trading-control-plane-v2.md` is the operational control-plane runbook.
- `docs/trading-rejected-hypotheses.jsonl` is the only active knowledge
  representation of rejected historical trading families.
- Its `backup:` artifact references resolve relative to the secured
  `hermes-canonical-cleanup-20260814T202949Z` backup directory that contains
  `backup-manifest.json`.
- `docs/trading-control-plane-v2-operational-qualification.md` and
  `docs/arbor-v2-reproducibility-provenance.json` are historical,
  non-normative qualification evidence.
- The `kanban.routing.boards.trading-research` policy is the only declarative
  mapping of trading lanes, worker profiles, and Telegram topic IDs.

The `trading-research` Kanban database is authoritative. The control-plane
JSON file under `loops/trading-research/control-plane-v2/` is a disposable
projection rebuilt from Kanban facts.

## Preserved capabilities

- The generic Kanban dispatcher, durable notification/ACK path, replay
  protection, recovery planner, and Windows runner remain in place.
- The six trading worker profiles are `orchestrator`, `researcher`,
  `developer`, `tester`, `kronos`, and `reviewer`.
- Each of the five general profiles carries the same 81 installed skill
  assets: 70 bundled-manifest entries plus 11 retained Arbor-suite skills.
  Kronos carries only `kronos-forecasting`. At the post-cleanup snapshot,
  usage telemetry across these profiles and the root skill home was
  canonicalized from 153 to 117 keys: 32 ghost or legacy keys were removed and
  four aliases were merged. The reduced live smoke then recorded one new valid
  `hermes-agent` usage key for the tester, making the current total 118. Every
  remaining usage key resolves to an installed skill.
- Generic Arbor skills remain available. Local trading-specific forks and
  continuous-research instructions are not part of the canonical suite.
- `kronos-forecasting` remains an isolated forecasting capability. It does
  not create a signal, recommendation, or order.
- TraderDev remains an optional tool surface with explicit per-profile
  allowlists; it does not define research governance or routing.
- CryptoRobot data and reusable pipelines remain external capabilities. Raw
  OHLCV and collectors are not cleanup targets; one-shot historical results
  are evidence, not active orchestration.

## Removed influences

The cleanup retires the v1 `TradingResearchLoop` CLI and implementation, its
serial researcher-to-backtester workflow, legacy cockpit/watchdog scripts,
independent research schedulers, duplicate Kanban recovery watchdog,
profile-skill resynchronizer, old routing synchronizer, and rollback path that
could restore the pre-v2 runtime. It also removes injected BTC/ETH, USDC,
spot-long-only, fixed-timeframe, continuous-search, and
`awesome-systematic-trading` instructions from runtime prompts, memories, and
skills.

Historical Kanban cards are removed only after a secured database/artifact
backup and a SHA-256 deletion manifest. Current v2 migration, operational
qualification, recovery, and reproducibility evidence is retained. Rejected
scientific knowledge is condensed into ten deduplicated registry entries with
explicit limitations and repeat policies.

## Invariants for Research v2

1. Kanban remains the single source of operational truth; projections and
   dashboards are derived state.
2. The control-plane scheduled job is a singleton and is the only
   trading-specific recovery mutator. The generic gateway dispatcher owns
   worker claiming and spawning.
3. Routing is read from the shared board policy. Code, prompts, skills, and
   memories must not carry alternate topic maps.
4. Research v2 must choose its own market, assets, direction permissions,
   data, horizons, metric, split, and budget through an explicit launch
   contract. No historical default is inherited.
5. Registry deduplication occurs before an idea enters an Idea Tree. A repeat
   is permitted only when its row's `repeat_policy` and stated novelty
   condition are satisfied.
6. Research, paper trading, and live trading flags remain fail-closed. A
   `KEEP` research result never authorizes execution.
7. Detailed work routes to specialist lanes; topic 10 receives synthesis,
   while topic 1674 owns independent review and routing quarantine.
8. Trading context must not cross into Massa or other boards, profiles,
   memories, or instruction scopes.

## Reserved for the future design

This cleanup deliberately does not define the Research v2 Idea Tree schema,
scientific metric, development/test split, plugin profile, search budget,
interaction mode, or promotion rules. Those choices require a separate Arbor
setup/intake contract and explicit user authorization.
