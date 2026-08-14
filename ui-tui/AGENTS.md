# Ink TUI Instructions

Scope: the TypeScript/React Ink client under `ui-tui/`.

Repository-wide rules in the root `AGENTS.md` apply before this file.

## Process and protocol

The TUI is an Ink frontend over newline-delimited JSON-RPC to the Python
`tui_gateway`. TypeScript owns rendering, input, prompts, and client-side UI
state; Python owns sessions, tools, model calls, and server-side command logic.
Do not duplicate agent behavior in React.

- Keep request IDs, event names, payloads, and terminal states compatible with
  `tui_gateway/AGENTS.md` and `tui_gateway/server.py`.
- Built-in client-only commands may be handled locally; everything else flows
  through `slash.exec` and the supported backend fallback. Do not create a
  second command catalog.
- Approvals, clarification, sudo, and secret prompts are protocol states with
  exactly one response. Focus and cancel keys must act on the currently owning
  surface only.
- Preserve streaming order and distinguish delta, terminal completion, error,
  and reconnect states. A stale event from an old session must not paint into
  the active one.

## State and rendering

- Shared state lives in small feature-owned stores; rendering components use
  subscriptions, while actions read directly when they do not render.
- Keep route roots and hooks narrow. Prefer table-driven mappings and pure
  helpers over condition ladders and controller components.
- High-frequency activity must not rerender the entire transcript. Coalesce
  cosmetic updates but flush terminal state changes immediately.
- Preserve expensive terminal/tool surfaces when hidden; visibility is not
  lifecycle. Respect focus and never navigate because of a background event.

## Dashboard relationship

`hermes dashboard` embeds the real TUI through the PTY bridge. Do not rebuild
the transcript, composer, slash-command flow, or terminal in dashboard React.
Supporting sidebars/inspectors are allowed when they remain independent of the
PTY child's session and fail non-destructively.

## Verification

From `ui-tui/`, use `npm run typecheck`, `npm run lint`, `npm test`, and
`npm run build` as appropriate. Protocol changes require paired Python gateway
tests. Exercise non-TTY, resize, reconnect, focus, prompt, and long-transcript
behavior rather than only static snapshots.

References: `website/docs/user-guide/tui.md` and
`website/docs/developer-guide/architecture.md`.
