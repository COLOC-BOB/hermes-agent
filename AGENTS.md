# Hermes Agent Engineering Guide

These invariants apply everywhere; scoped files below append afterward.

## Architecture

- **Prompt caching is sacred.** Keep system prompt, tool schema, and prior
  context byte-stable. Only supported compression may mutate history. Do not
  reload memory or change live toolsets. Slash-command
  state normally applies next session; immediate invalidation requires `--now`.
- **The core is a narrow waist; capability lives at the edges.** Core schemas
  cost tokens on every call. Prefer commands, skills, service gates, plugins,
  and MCP.
- Preserve strict message-role alternation. Async results re-enter through
  supported event/session paths, never synthetic mid-loop user messages.

## Contribution decisions

### Verify the premise

Reproduce current behavior and locate the failing runtime boundary first. Check
sibling paths, history, and original design intent: omissions/isolation may be
deliberate. Extend existing seams; avoid speculative parallel infrastructure.

Automated PR triage closes only evidence-backed `implemented_on_main`,
`cannot_reproduce`, or `incoherent`; taste/scope stays human. Large declared
mechanical god-file extractions are welcome: keep behavior stable and separate
movement from semantic changes where practical.

### The Footprint Ladder

Use the first sufficient rung:

1. Extend existing code.
2. Add a CLI command plus skill for config/state/infra work.
3. Add a structured tool gated by a real prerequisite.
4. Use a user/pip plugin for niche or third-party capability.
5. Use MCP for external structured tool I/O.
6. Add a core tool only when broadly fundamental and otherwise unreachable.

Three integrations in one category justify an ABC/orchestrator, starting with
the existing provider.

## Boundaries, configuration, and security

- Plugins use generic hooks/ABCs/registration, never core special cases. New
  third-party integrations and memory providers are standalone plugins.
- Telemetry/attribution/analytics requires generic opt-in in setup, config, and
  `hermes tools`. Preserve salvaged authorship via cherry-pick/rebase-style work.
- User behavior belongs in `config.yaml`; `.env` is secrets-only. Test every
  consumer. Sections deep-merge; bump `_config_version` only for migration.
- Treat context, tool/remote output, and plugin metadata as untrusted. Preserve
  scanning, containment, permissions, and approvals.
- Never disable TLS verification (`verify=False`, `-k`,
  `NODE_TLS_REJECT_UNAUTHORIZED=0`); fix the trust/proxy path.
- Tool handlers return JSON strings; expose schemas only with working handlers
  and prerequisites, and never promise another toolset.
- Pin PyPI floors/ceilings. Git pins and GitHub Actions use immutable commit SHAs;
  run `uv lock`. Post-1.0 ceiling: next major; pre-1.0: about two
  later minors (for example `>=0.29,<0.32`). CI installs are exact.
- Never add llmtrim-specific config or behavior to Hermes core.

## Profiles, paths, and UI structure

- Activate profiles before path-caching imports. Use `get_hermes_home()` for
  state and `display_hermes_home()` for display; never hardcode `~/.hermes`.
- Profile inventory intentionally remains HOME-anchored at `~/.hermes/profiles`;
  tests isolate `HERMES_HOME` and `Path.home()`. `terminal.cwd` is canonical;
  `TERMINAL_CWD` is its internal bridge. Unique credentials use scoped locks.
- TypeScript feature stores own shared state; routes stay thin, hooks focused,
  helpers pure, and persistence colocated. Avoid long prop chains/monolithic
  controllers. Use interfaces for public contracts and extend primitive props.

## Testing and Git safety

Run Python tests through `scripts/run_tests.sh`, never bare `pytest`; start narrow
and broaden across shared boundaries.

- Test behavior and relationships, not catalog/version snapshots. Never write
  tests that read source-code text or regex implementation shape.
- Resolution/config/security/I/O changes need real runtime paths with temporary
  `HERMES_HOME`, not mocks alone. Frontend assertions belong in Vitest.
- Never write tests to the real home. Make timing tests event-based; a retry-only
  pass is a flake. Run each TypeScript package's typecheck/lint/test/build.
- Preserve unrelated work; no destructive cleanup. Compare stale branches with
  `main`; inspect squashes for reversions. Report tests and risk.

## Scoped instructions

Scopes: `agent/AGENTS.md`; `gateway/AGENTS.md`; `hermes_cli/AGENTS.md`;
`tools/AGENTS.md`; `plugins/AGENTS.md`; `plugins/kanban/AGENTS.md`;
`skills/AGENTS.md`; `optional-skills/AGENTS.md`; `cron/AGENTS.md`;
`ui-tui/AGENTS.md`; `tui_gateway/AGENTS.md`; `apps/desktop/AGENTS.md`.

Root files follow their owner: `run_agent.py` → agent, `cli.py` → CLI,
`model_tools.py`/`toolsets.py` → tools. Curator changes in `agent/`,
`hermes_cli/curator.py`, or `tools/skill_usage.py` follow `agent/AGENTS.md`;
delegation follows agent and tools. Details: `website/docs/developer-guide/`
and `docs/agent-instructions.md`.
