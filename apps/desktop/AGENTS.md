# Desktop Engineering Guide

Scope: Electron app under `apps/desktop/`. Root rules apply first. Read
[`DESIGN.md`](./DESIGN.md) for the visual/interaction contract.

## Authority and seams

Desktop is not the dashboard or embedded TUI. Electron owns lifecycle, native
filesystem/git/windows, install/update, and a typed capability bridge. The
renderer owns presentation; the backend owns sessions, tools, models, and streams.
Never expose general Node access to the renderer or reimplement agent behavior
in React.

Place state with the authority allowed to be right:

- Backend truth shared with other Hermes surfaces is cached, not owned, by the
  renderer. Electron owns machine/runtime facts. Renderer state is window-only.
- Shared UI state uses small feature stores; server-shaped data uses the query
  layer; interaction detail stays local; hot coordination that must not render
  uses refs. Persisted keys declare global/connection/profile/session/project/
  window scope so state cannot bleed.
- Keep durable, runtime-streaming, and lineage-root session identities distinct.
  Translate explicitly at boundaries; persistent navigation uses the durable
  ID, live streams the runtime ID, and compression-surviving state the lineage.

## Reconciliation and switching

Merge refreshed server truth with live/pinned rows instead of clobbering it.
Optimistic writes snapshot and visibly roll back; authoritative refresh wins.
Guard stale async responses with generations/tokens. Only the foreground
publishes shared view state; background work stays cached. Coalesce
cosmetic traffic, flush terminal transitions, and preserve reference identity
on no-op updates.

Context changes differ:

- Local/remote/cloud connection apply keeps the shell mounted, explicitly wipes
  gateway-bound stores, then reconnects; query invalidation alone is insufficient.
- Changing the underlying `HERMES_HOME` profile is a hard reload/remount.
- A live same-window profile swap keeps background profiles streaming, merges
  lists, and starts a new draft only on explicit user selection.

After switching, socket, profile, and connection atoms must agree so all calls
route to one backend.

## Resolution, auth, and compatibility

Represent every fallback policy once as an ordered, pure/data-driven ladder.
Validate a candidate at the boundary before using it. Failed reads may fall
through; failed authoritative writes surface or roll back. Distinguish missing
capability from transient failure, bound retries, and end with recovery rather
than a spinner/hot loop.

OAuth gateway dials mint a fresh one-time WebSocket ticket and never reuse a
cached URL. Only confirmed 401/403 or explicitly tagged auth rejection triggers
reauthentication; timeout/network/malformed/server failures remain connectivity
errors. Connection tests exercise the actual WebSocket/auth leg.

Desktop normally starts headless `hermes serve`, which never mounts the
dashboard SPA. Only an identified older runtime without `serve` may use
`backendSupportsServe()` to fall back to `dashboard --no-open`; test both rungs
and never make the fallback primary.

## Slash commands and UX

The backend catalogs built-ins, quick commands, and skills. Desktop may hide
noisy built-ins but never extensions: preserve
`isDesktopSlashCommand`, `isDesktopSlashSuggestion`, and
`isDesktopSlashExtensionCommand` across catalog and completion filters.
Desktop-owned commands may run locally; others use `slash.exec` with
`command.dispatch` fallback, and skill results become normal prompts. Run
`npx vitest run src/lib/desktop-slash-commands.test.ts` for this path.

Background events never navigate, move focus, or open UI. Distinguish empty,
loading, reconnecting, degraded/stale, and exhausted states with honest exits.
Focused surfaces own keys; one cancel gesture does one thing. Stateful expensive
surfaces remain alive while hidden.

Keep drag/resize/scroll/type/stream/terminal hot paths local and narrowly
derived. Do not subscribe heavy trees to per-frame state, read layout just after
style writes, or mount expensive content mid-gesture. Coalesce pointer work and
test with realistic long transcripts; motion must not conceal latency.

## Proof

Test resolver failure, identity/scope, rollback, stale responses, adapters, and
profile routing. Run typecheck, lint, Vitest, and build. Verify focus safety,
bounded recovery, routing, hot-path cost, locales, and the `DESIGN.md` checklist.
