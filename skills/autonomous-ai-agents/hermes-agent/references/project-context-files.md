# Project Context Files

Hermes injects project instructions relative to the working directory. Discovery is **first context type wins**; only one type is loaded per session.

| File (in priority order) | Discovery | Use when |
|---|---|---|
| `.hermes.md` / `HERMES.md` | Nearest file from cwd up to the git root | You want one Hermes-specific project file |
| `AGENTS.md` / `agents.md` | Concatenates one non-empty file per directory, git root → cwd; cwd only without Git | You want portable root and scoped agent instructions |
| `CLAUDE.md` / `claude.md` | Cwd only | Same as AGENTS.md, Claude-flavored |
| `.cursorrules` / `.cursor/rules/*.mdc` | Cwd only | Migrating from Cursor |

`SOUL.md` (in `$HERMES_HOME`) is independent and always loaded when present — it sets the agent's identity, not project rules.

### Pick the right one

- **Use `.hermes.md`** for one Hermes-specific ruleset. The nearest file wins; files are not concatenated. The walk stops at the git root, so home-level rules cannot leak into a repository.
- **Use `AGENTS.md`** for portable hierarchical rules. In a Git repository Hermes orders them root to workdir so closer scopes come later. Hermes does not recognize `AGENTS.override.md` or Codex fallback-name configuration.
- **Don't put project rules in `~/.hermes/AGENTS.md`** (or any other home-level location). When Hermes runs with that directory as cwd, the file loads — but only for that one directory. For cross-project context, use `SOUL.md` (in `$HERMES_HOME`, identity-only) or install a skill via `hermes skills install`.

### Size and truncation

The selected context is capped as a whole. Without explicit config, the cap scales with the model window, with a 20,000-character floor and 500,000 ceiling; positive `context_file_max_chars` overrides it. Long context gets **head + tail** truncation with a recovery marker. Keep the root-to-workdir AGENTS chain within the cap or move procedures into skills/docs.

### Security

Every context file passes through the threat-pattern scanner before reaching the system prompt. A file matching prompt-injection/promptware patterns is replaced as a whole with a `[BLOCKED: ...]` placeholder. Other clean files in an AGENTS chain still load.

### Disable for one session

`hermes --ignore-rules` skips auto-injection of all project context files (`.hermes.md`, `AGENTS.md`, `CLAUDE.md`, `.cursorrules`) **and** `SOUL.md` identity, plus user config, plugins, and MCP servers. Use it to isolate whether a problem is your setup or Hermes itself.

### Example: a small `.hermes.md`

```markdown
# My Project

Hermes: when working in this repo, follow these rules.

## Build
- Always run `make test` before declaring a change done.
- Use `uv run` for Python, not `pip install`.

## Style
- Prefer `pathlib.Path` over `os.path`.
- No `print()` in production code — use the `logger`.
```

That file at `/home/me/projects/myrepo/.hermes.md` is auto-loaded when Hermes runs in any subdirectory of `/home/me/projects/myrepo`, but not when it runs in `/home/me/other-project`.
