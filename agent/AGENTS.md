# Agent Core Instructions

Scope: `agent/` and, by reference from the root guide, `run_agent.py`.

Repository-wide rules in the root `AGENTS.md` apply before this file.

## Prompt and conversation invariants

- The assembled system prompt must be byte-stable for a conversation. Keep
  stable, context, and volatile tiers in their established order; do not move
  turn-varying data into cached tiers.
- Context compression is the only supported mutation of past context. Preserve
  strict user/assistant/tool ordering through compression, retries, provider
  adapters, and async event re-entry.
- Project context selection is implemented in `agent/prompt_builder.py` and
  workdir resolution in `agent/runtime_cwd.py`. Hermes startup priority is
  nearest `.hermes.md`/`HERMES.md`; otherwise the Git-root-to-workdir
  `AGENTS.md` chain; otherwise workdir `CLAUDE.md`; otherwise Cursor rules.
  Unlike Codex, Hermes does not recognize overrides or configured fallbacks.
- Subdirectory instructions are injected into tool results by
  `agent/subdirectory_hints.py`, not by rebuilding the system prompt. Preserve
  containment within the active workspace and first-match-per-directory
  behavior.
- Context-file and tool-output threat scanning is a security boundary. A fix
  must preserve useful context while keeping scanning, truncation visibility,
  and full-file recovery paths intact.

## Core loop and providers

- `run_agent.py` is the compatibility-facing `AIAgent` surface; most lifecycle
  implementation lives in modules under `agent/`. Trace the active mixin/helper
  before adding logic to the facade.
- Keep provider-specific translation in provider transports/adapters. The core
  loop consumes normalized messages, tool calls, finish states, and usage.
- Retry, fallback, budget, interruption, and one-turn grace paths share state.
  Reproduce changes with the real provider-resolution path or a faithful local
  transport, not only a mocked happy path.
- Preserve prompt/tool cache keys when adding provider or request options. A
  request-only override must not silently rewrite stored conversation state.

## Memory, curator, and background state

- Memory and user-profile snapshots are frozen at the supported session
  boundary. Do not reload them mid-conversation to make a new setting appear.
- The curator may act only on agent-created skills, never bundled or hub-owned
  skills. It archives rather than deletes; pinned skills are exempt from every
  automatic transition and review pass.
- Pinned skills also refuse explicit curator deletion, while normal edit/patch
  operations remain allowed so they can still improve.
- Persistent agent state belongs under `get_hermes_home()`. Keep concurrent
  session state in ContextVars or session objects rather than mutable process
  globals.

## Delegation

`tools/delegate_tool.py` creates a focused child with
`skip_context_files=True` and `skip_memory=True`. A delegated coding task does
not automatically receive repository `AGENTS.md`; the parent must pass the
applicable rules and exact workspace in the task/context. Do not change this
isolation casually.

If code temporarily mutates process-global compatibility state such as
`model_tools._last_resolved_tool_names`, save and restore it around every child
path, including failure and timeout paths. Background delegation is
process-local, not restart-durable.

## Verification

Use targeted tests under `tests/agent/` and `tests/run_agent/`, plus provider or
tool tests for the boundary changed. Prompt work should cover assembled ordering,
cache stability, context limits, and message alternation. Delegation work should
cover parent-state restoration and both synchronous and background lifecycles.

References: `website/docs/developer-guide/agent-loop.md`,
`website/docs/developer-guide/prompt-assembly.md`, and
`website/docs/developer-guide/context-compression-and-caching.md`.
