# CLI and Configuration Instructions

Scope: `hermes_cli/` and, by reference from the root guide, `cli.py`.

Repository-wide rules in the root `AGENTS.md` apply before this file.

## CLI composition

- `hermes_cli.commands.COMMAND_REGISTRY` is the source of truth for slash
  command names, aliases, categories, availability gates, help, menus, and
  completion. Add or change identity once, then update the CLI/gateway handler
  paths that actually implement it.
- `cli.py` is an orchestrator and compatibility surface. Prefer a focused mixin
  or module over adding another independent cluster to the god-file.
- A CLI command plus a skill is the default footprint for managing services,
  subscriptions, scheduled work, and durable configuration.
- Skill slash commands resolve to a normal user message; do not splice their
  content into the system prompt mid-conversation and break prefix caching.
- Keep quiet/oneshot, interactive CLI, TUI, gateway, and desktop entry paths
  distinct. A flag that isolates user customization must consistently map to
  `skip_context_files`, memory, plugin, and MCP behavior as documented.

## Configuration

- Add user-visible settings to `DEFAULT_CONFIG` and the supported setup/config
  UX. New keys in an existing section are deep-merged; bump `_config_version`
  only when old data must be transformed.
- Add only credentials to optional environment-variable metadata. Timeouts,
  flags, paths, thresholds, and display preferences belong in `config.yaml`.
- `load_cli_config()`, `load_config()`, and gateway direct YAML loading are
  separate paths. Test every consumer rather than assuming a default propagates.
- Profile activation must happen before imports that cache Hermes paths. Use
  `get_hermes_home()`/`display_hermes_home()` and preserve HOME-anchored profile
  enumeration.
- `terminal.cwd` is canonical. Legacy `MESSAGING_CWD`/`TERMINAL_CWD` values may
  be accepted for compatibility and warnings, but must not become the primary
  documented setup.

## Curator boundary

Changes to `hermes_cli/curator.py` also follow `agent/AGENTS.md`. The curator
may act only on agent-created skills, archives rather than deletes, exempts
pinned skills from automatic transitions/review, and refuses explicit deletion
of pinned skills while still allowing normal edits.

## Interactive UI and skins

- New interactive menus use the stdlib curses helpers in
  `hermes_cli/curses_ui.py`; do not introduce new `simple_term_menu` call sites.
- Spinner/display clearing uses measured space padding, not ANSI erase-to-EOL
  (`\033[K`), which leaks under prompt-toolkit `patch_stdout`.
- Skins are data. Extend the skin schema/built-ins or user YAML loader rather
  than scattering brand/color conditionals through CLI rendering.
- Save persistent settings through the centralized config update helpers and
  surface failures without partially writing YAML.

## Verification

Run targeted tests under `tests/hermes_cli/` plus CLI integration tests for
parser/dispatch changes. Configuration changes need default merge, migration,
profile, gateway visibility, and invalid-input coverage. Interactive changes
need non-TTY/fallback behavior as well as the happy terminal path.

References: `website/docs/developer-guide/extending-the-cli.md`,
`website/docs/developer-guide/contributing.md`, and
`website/docs/user-guide/configuration.md`.
