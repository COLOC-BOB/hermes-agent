# Tool Runtime Instructions

Scope: `tools/` and, by reference from the root guide, `model_tools.py`,
`toolsets.py`, and `toolset_distributions.py`.

Repository-wide rules in the root `AGENTS.md` apply before this file.

## Before adding a tool

Prove that terminal/file, an existing tool, a CLI command plus skill, a
service-gated tool, plugin, or MCP server cannot solve the requirement first.
A new core schema is the last rung because it is sent on every API call.

## Built-in tool contract

- Built-in tools register at import time through `tools.registry.registry`.
  Auto-discovery imports the module, but exposure still requires membership in
  the appropriate toolset in `toolsets.py`.
- A registered handler returns a JSON string and accepts the registry's runtime
  kwargs deliberately. Keep schemas accurate, bounded, and provider-neutral.
- Use `check_fn` and `requires_env` for real prerequisites so unavailable tools
  do not enter the schema. Do not gate a core-fundamental tool on incidental
  process state.
- Persistent state uses `get_hermes_home()`; user-facing path text uses
  `display_hermes_home()`. Do not evaluate profile paths before profile
  activation.
- Schema descriptions must not hardcode references to tools from other
  toolsets. If a cross-tool hint is valid only when both are available, add it
  during schema resolution in `model_tools.py`.
- Instructional tools that the model must read completely (skills, prompts,
  playbooks) must not offer `offset`/`limit` pagination as a lazy-reading escape
  hatch. Keep their content bounded and require a complete read.
- Agent-level intercepted tools must preserve both the direct and parallel tool
  execution paths in `agent/tool_executor.py`.

## Toolsets and global state

- Keep the core bundle small. Platform adapters select base toolsets and config
  applies enabled/disabled deltas; do not mutate a conversation's live toolset.
- `model_tools._last_resolved_tool_names` is compatibility process-global state.
  Delegation and nested resolution must save/restore it on success, error, and
  timeout. Prefer request/session-local state for new behavior.
- Tool search and bridge dispatch must not pollute the active resolved-tool set
  with registry entries the agent cannot call.
- Delegated leaf agents cannot delegate again and intentionally lose unrelated
  stateful tools; orchestrator children retain delegation only behind the
  configured enable/depth limits. Preserve role and spawn-depth enforcement.
- Delegated children use `skip_context_files=True` and `skip_memory=True`.
  Coding tasks must receive the exact workspace and applicable repository rules
  from the parent; do not weaken this isolation casually.
- Changes to `tools/skill_usage.py` also follow the Curator contract in
  `agent/AGENTS.md`: only agent-created skills are managed, archive replaces
  deletion, and pinned skills are exempt and refuse explicit deletion.

## File, terminal, and execution safety

Validate workdirs and contain relative paths in the active workspace. Preserve
approval, environment, remote-backend, timeout, and output-persistence
boundaries. A remote visibility problem should be fixed in the mount/backend
contract, not by duplicating a file tool.

## Verification

Run the relevant `tests/tools/` files plus `tests/agent/` execution-path tests.
For registry/toolset changes, exercise discovery, availability, schema
collection, dispatch, disabled states, and the real import chain. For filesystem
or remote backends, use a temporary workspace and `HERMES_HOME` rather than only
mocks.

References: `website/docs/developer-guide/adding-tools.md`,
`website/docs/developer-guide/tools-runtime.md`, and
`website/docs/reference/toolsets-reference.md`.
