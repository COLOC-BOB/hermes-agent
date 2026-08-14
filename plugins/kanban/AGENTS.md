# Kanban Instructions

Scope: `plugins/kanban/`, `hermes_cli/kanban*.py`, and `tools/kanban_tools.py`.

Root and parent plugin rules apply before this file.

## Isolation and ownership

- The board is the hard security/coordination boundary. Workers are pinned with
  board-specific environment and paths and must never resolve tasks, logs,
  attachments, or workspaces from another board.
- Tenant is a soft namespace, not board isolation; preserve it in all routing.
- Children default to fresh scratch/worktree isolation. Inheriting project
  identity may create a fresh worktree, never reuse the parent's checkout.
- `TERMINAL_CWD` and the worker process cwd must point at the resolved task
  workspace so file tools and project context load from the same location.

## Dispatcher and workers

- Ticks reclaim stale claims, promote dependencies, atomically claim, and spawn
  assigned profiles. Concurrency counts live tasks, not current-tick spawns.
- After the configured consecutive failure limit, auto-block rather than spin.
  Preserve the failure evidence and make operator recovery explicit.
- Dispatcher-spawned workers receive only task-lifecycle Kanban tools; broader
  list/routing operations are orchestrator capabilities.
- Workers must heartbeat and end through `complete` or `block`. A process exit
  without a protocol transition is a failure, even if the subprocess exit code
  is zero.
- Spawn argv/environment explicitly carries profile/config, board pins,
  runtime/model overrides, and toolsets.

## Dashboard and persistence

The dashboard is a view/controller over the shared DB, not a second Kanban.
Keep transitions in DB functions, validate API input, and preserve atomic claims
and history. Schema changes need migration/backward-compatibility tests.

## Verification

Run targeted `tests/hermes_cli/test_kanban*.py`, `tests/tools/test_kanban*.py`,
and dashboard tests when affected. Cover board containment, task dependency
promotion, worker argv/environment, stale/crash recovery, concurrency caps, and
failure auto-blocking with real temporary databases/workspaces.

References: `website/docs/user-guide/features/kanban.md` and
`docs/kanban/multi-gateway.md`.
