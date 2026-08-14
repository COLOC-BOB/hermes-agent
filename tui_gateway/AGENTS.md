# TUI Gateway Instructions

Scope: the Python JSON-RPC backend under `tui_gateway/`.

Repository-wide rules in the root `AGENTS.md` apply before this file. Also read
the relevant protocol rules in `ui-tui/AGENTS.md` for cross-boundary changes.

## Authority and transport

The gateway owns sessions, tools, model calls, slash-command execution, and
backend state. The Ink client owns screen behavior. Keep the transport
newline-delimited, request/response IDs stable, and events backward compatible.

- Add command identity to the central Hermes command registry, not a TUI-only
  catalog. The gateway may expose catalog/completion methods but must derive
  built-ins, quick commands, and skills from their authoritative sources.
- Stream events in causal order and emit one terminal outcome. Cancellation and
  prompt responses must target the active request/session, never ambient global
  state.
- Use `agent.runtime_cwd`/session cwd so context files and file/terminal tools
  agree. Respect `HERMES_IGNORE_RULES` and install-tree fallback protections.
- Keep long-running slash work out of the event loop and surface bounded,
  recoverable failures to the client.
- Protocol additions require a compatibility story for older clients; a missing
  capability is different from a transient transport error.

## Verification

Run targeted `tests/tui_gateway/` tests through `scripts/run_tests.sh` and the
paired `ui-tui` tests for payload/event changes. Cover success, error,
cancellation, reconnect/stale event handling, and command/skill completion.

References: `website/docs/user-guide/tui.md` and
`website/docs/developer-guide/architecture.md`.
