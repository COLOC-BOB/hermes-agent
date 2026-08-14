# Gateway Instructions

Scope: `gateway/` messaging runtime, sessions, hooks, and platform adapters.

Repository-wide rules in the root `AGENTS.md` apply before this file.

## Runtime and configuration

- The gateway reads runtime YAML through `gateway/config.py` and
  `gateway/run.py`; it does not automatically inherit every default from
  `hermes_cli.config.DEFAULT_CONFIG`. Verify gateway and CLI behavior whenever
  a shared setting changes.
- `terminal.cwd` is bridged to `TERMINAL_CWD` at startup. Session-specific cwd
  may override it through `agent.runtime_cwd`. Keep context discovery, terminal,
  file, and code-execution tools anchored to the same resolved directory.
- A self-spawned backend that merely falls into the Hermes install tree must not
  load contributor instructions. An explicitly configured Hermes workdir is a
  valid development workspace and must remain usable.
- Never route credentials, tokens, or user content through logs or progress
  events. Keep redaction at serialization/logging boundaries.

## Message and command flow

- Active sessions have two control-message guards: the base adapter queue and
  the gateway runner's inline command interception. A command that must work
  while an agent is blocked (stop/new/queue/status/approval controls) must
  bypass both guards and dispatch inline. Background session dispatch races the
  lifecycle and is not a substitute.
- Slash command identity comes from `hermes_cli.commands.COMMAND_REGISTRY`.
  Resolve aliases centrally and derive help/menu surfaces from the registry;
  do not maintain adapter-local command lists.
- Preserve one active logical turn per session. Async tool/delegation/process
  notifications must carry explicit routing metadata and re-enter only the
  intended session.
- Cron delivery is its own cron session and must not be appended into the target
  gateway transcript in a way that breaks role alternation.

## Platform adapters and locks

- Extend the base adapter contract instead of special-casing a platform in the
  gateway core. Platform-specific capability stays in its adapter/plugin.
- Adapters using a unique bot/app credential acquire a scoped lock on connect
  and release it on disconnect. Handle stale-lock recovery without allowing two
  live profiles to share an identity.
- Respect thread/channel/chat identity and keep platform event IDs distinct from
  Hermes session IDs. Normalize at the boundary and store explicit mappings.
- Delivery failures must be visible and isolated per destination; one failed
  target must not silently cancel unrelated targets.

## Background processes

`terminal(background=true, notify_on_complete=true)` uses a gateway watcher.
The canonical setting is `display.background_process_notifications` with
`all`, `result`, `error`, or `off`. `HERMES_BACKGROUND_NOTIFICATIONS` is an
internal/compatibility override, not a reason to document new `.env` behavior.

## Verification

Run the relevant `tests/gateway/` files and any session/context tests touched by
the change. Exercise both the base adapter and a real representative adapter,
including blocked-agent controls, profile locking, routing failure, and cleanup.

References: `website/docs/developer-guide/gateway-internals.md` and
`website/docs/developer-guide/adding-platform-adapters.md`.
