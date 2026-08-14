# Agent instruction architecture

This document records why Hermes Agent uses a short root `AGENTS.md` plus
scoped instruction files. It is the reference for maintaining that hierarchy;
the instruction files themselves should contain decisions and hazards, not a
copy of the repository documentation.

## Audit baseline

The audit was performed on branch `feat/arbor-trading-control-plane-v2` with a
clean worktree before edits. The original root file was **75,191 bytes / 1,434
lines**. The only other instruction file was
`apps/desktop/AGENTS.md` (**10,697 bytes / 202 lines**). No
`AGENTS.override.md`, `CLAUDE.md`, or project `.codex/` file existed.

Original root section distribution (UTF-8 bytes are approximate per section
because the original file used CRLF on disk):

| Original section | Lines | Bytes | Classification | New authority |
|---|---:|---:|---|---|
| What Hermes Is | 22 | 1,125 | GLOBAL_CRITICAL | root product invariants |
| Contribution Rubric | 184 | 11,705 | GLOBAL_CRITICAL + EXAMPLE_HEAVY | root, condensed |
| Development Environment | 11 | 324 | REFERENCE_DOCUMENTATION | root test commands + contributing docs |
| Project Structure | 53 | 3,753 | REFERENCE_DOCUMENTATION + STALE_OR_UNVERIFIED | developer architecture docs |
| TypeScript Style | 23 | 1,420 | SUBTREE_SPECIFIC | Desktop/TUI scoped files |
| File Dependency Chain | 14 | 313 | SUBTREE_SPECIFIC | agent/tools scoped files + architecture docs |
| AIAgent Class | 60 | 2,447 | SUBTREE_SPECIFIC + STALE_OR_UNVERIFIED | `agent/AGENTS.md` + agent-loop docs |
| CLI Architecture | 54 | 3,308 | SUBTREE_SPECIFIC | `hermes_cli/AGENTS.md` |
| TUI Architecture | 81 | 8,243 | SUBTREE_SPECIFIC + EXAMPLE_HEAVY | `ui-tui/AGENTS.md`, `tui_gateway/AGENTS.md` |
| Adding New Tools | 50 | 2,691 | SUBTREE_SPECIFIC + EXAMPLE_HEAVY | `tools/AGENTS.md` + adding-tools docs |
| Dependency Pinning | 23 | 974 | GLOBAL_CRITICAL | root |
| Adding Configuration | 64 | 2,871 | GLOBAL_CRITICAL + SUBTREE_SPECIFIC | root + CLI/gateway scoped files |
| Skin/Theme System | 89 | 2,881 | SUBTREE_SPECIFIC + REFERENCE_DOCUMENTATION | `hermes_cli/AGENTS.md` + user docs |
| Plugins | 118 | 6,007 | SUBTREE_SPECIFIC + REFERENCE_DOCUMENTATION | `plugins/AGENTS.md` + plugin docs |
| Skills | 111 | 5,278 | SUBTREE_SPECIFIC + EXAMPLE_HEAVY | skill scoped files + creating-skills docs |
| Toolsets | 19 | 759 | SUBTREE_SPECIFIC + STALE_OR_UNVERIFIED | `tools/AGENTS.md` + generated reference |
| Delegation | 35 | 1,464 | SUBTREE_SPECIFIC | `agent/AGENTS.md`, `tools/AGENTS.md` |
| Curator | 34 | 1,427 | SUBTREE_SPECIFIC + REFERENCE_DOCUMENTATION | `agent/AGENTS.md` + curator docs |
| Cron | 36 | 1,532 | SUBTREE_SPECIFIC + STALE_OR_UNVERIFIED | `cron/AGENTS.md` + cron docs |
| Kanban | 43 | 2,050 | SUBTREE_SPECIFIC + REFERENCE_DOCUMENTATION | `plugins/kanban/AGENTS.md` + Kanban docs |
| Important Policies | 30 | 1,277 | GLOBAL_CRITICAL + DUPLICATE | root cache rule; gateway notification detail |
| Profiles | 56 | 2,526 | GLOBAL_CRITICAL + EXAMPLE_HEAVY | root, condensed |
| Known Pitfalls | 65 | 3,727 | GLOBAL_CRITICAL + SUBTREE_SPECIFIC + DUPLICATE | root and owning scoped files |
| Testing | 153 | 6,919 | GLOBAL_CRITICAL + EXAMPLE_HEAVY | root, condensed |

No useful invariant was dropped. Detailed inventories, examples, and procedures
remain in the owning scoped file or existing `website/docs/developer-guide/`
documentation. Ephemeral catalogs and counts were removed rather than copied.

## Hardening baseline and invariant matrix

The follow-up hardening pass started at commit `0d08c8750`. The production
Hermes loader reproduced the largest chain at both `apps/desktop/` and
`apps/desktop/src/app/`: root section 7,484 characters + Desktop section 4,469
+ two separating newlines = **11,955 / 12,000 characters**. Other high-risk
chains were Kanban 11,847, agent 11,416, tools 11,253, and CLI 10,884.

Production-rendered contributions before hardening (values include each
runtime `## path` heading; totals include two newlines between sections):

| Workdir | Effective sources (characters) | Total |
|---|---|---:|
| root | root 7,484 | 7,484 |
| `agent/` | root 7,484 + agent 3,930 | 11,416 |
| `gateway/` | root 7,484 + gateway 3,333 | 10,819 |
| `hermes_cli/` | root 7,484 + CLI 3,398 | 10,884 |
| `tools/` | root 7,484 + tools 3,767 | 11,253 |
| `plugins/` | root 7,484 + plugins 2,137 | 9,623 |
| `plugins/kanban/` | root 7,484 + plugins 2,137 + Kanban 2,222 | 11,847 |
| `skills/` | root 7,484 + skills 2,240 | 9,726 |
| `optional-skills/` | root 7,484 + optional skills 1,421 | 8,907 |
| `cron/` | root 7,484 + cron 2,389 | 9,875 |
| `ui-tui/` | root 7,484 + TUI 2,432 | 9,918 |
| `tui_gateway/` | root 7,484 + TUI gateway 1,675 | 9,161 |
| `apps/desktop/` and `apps/desktop/src/app/` | root 7,484 + Desktop 4,469 | 11,955 |

Before further compression, every cross-repository invariant was assigned an
authority. This table is the regression checklist; a scoped reference means the
rule is reachable through the automatic root-to-workdir chain or an explicit
cross-scope pointer.

| Invariant | Authority |
|---|---|
| `NARROW_CORE`, `CAPABILITY_AT_EDGES`, `FOOTPRINT_LADDER` | root `AGENTS.md` |
| `PROMPT_CACHE_STABILITY`, `MESSAGE_ROLE_ALTERNATION`, `CACHE_AWARE_NOW_BEHAVIOR` | root `AGENTS.md` |
| `VERIFY_PREMISE_BEFORE_FIX`, `PRESERVE_ORIGINAL_DESIGN_INTENT` | root `AGENTS.md` |
| `CONFIG_YAML_FOR_NON_SECRETS`, `ENV_ONLY_FOR_SECRETS` | root `AGENTS.md` |
| `PROFILE_SAFE_PATHS`, `NO_HARDCODED_HERMES_HOME` | root `AGENTS.md` |
| `TLS_SECURITY` | root `AGENTS.md` |
| `DEPENDENCY_PINNING` | root `AGENTS.md` |
| `BEHAVIOR_TESTS_NOT_CHANGE_DETECTORS`, `NO_SOURCE_REGEX_TESTS`, `CI_TEST_WRAPPER_POLICY` | root `AGENTS.md` |
| `PLUGIN_CORE_BOUNDARIES` | root + `plugins/AGENTS.md` |
| `GIT_SAFETY`, `MECHANICAL_GOD_FILE_REFACTOR_ALLOWED` | root `AGENTS.md` |
| `DELEGATION_RULES` | `agent/AGENTS.md` + `tools/AGENTS.md` |
| `CURATOR_RULES` | `agent/AGENTS.md`, routed from CLI and tools scopes |
| Kanban board/tenant/worktree isolation | `plugins/kanban/AGENTS.md` |
| Desktop authority/session/fallback/UX contracts | `apps/desktop/AGENTS.md` |
| Cron claim/workdir/delivery contracts | `cron/AGENTS.md` |

The reducible part of the maximum chain was classified before editing:

| Material | Classification | Treatment |
|---|---|---|
| motivation around global architecture decisions | `NON_LOAD_BEARING_EXPLANATION` | retain the decision in one sentence |
| extended Footprint Ladder and contribution prose | `VERBOSE_EXAMPLE` | retain order, triggers, and prohibitions |
| plugin/config/profile implementation explanation repeated by scopes | `REDUNDANT_CHILD_RULE` / `REFERENCE_DETAIL` | keep global boundary; leave mechanics scoped |
| TypeScript and test rationale around already explicit rules | `NON_LOAD_BEARING_EXPLANATION` | compress prose, preserve commands/prohibitions |
| repeated scope names and documentation narration | `DUPLICATE` / `REFERENCE_DETAIL` | retain concise routing table and canonical links |

No invariant was classified as expendable. In particular, TLS verification was
made explicit in the root matrix rather than inferred from the generic security
rule.

The hardened root is **5,005 bytes / 99 lines**. The largest production chain
is now Desktop at **9,483 characters**, leaving 2,517 characters below the local
12,000-character runtime cap. Kanban is next at 9,375. No scoped contract was
removed to obtain this margin.

Verified stale statements included:

- `run_agent.py` and `cli.py` line-count descriptions no longer matched the
  files, and dated test/provider/toolset counts were not durable.
- Cron no longer has the stated fixed three-minute hard interrupt; current code
  uses a 600-second inactivity default and derives claim TTL from it.
- `MESSAGING_CWD` is deprecated as public configuration but still exists as a
  compatibility fallback, so “removed” was too absolute.
- The referenced `hermes-agent-dev/references/new-skill-pr-salvage.md` resource
  did not exist in this checkout; the verified skill rules remain in the scoped
  file and `website/docs/developer-guide/creating-skills.md`.

## Codex discovery (verified)

The current [official OpenAI AGENTS.md documentation](https://learn.chatgpt.com/docs/agent-configuration/agents-md)
states that Codex:

1. chooses at most one file per directory in the order
   `AGENTS.override.md`, `AGENTS.md`, configured fallback names;
2. walks from project root to workdir and concatenates in that order;
3. lets the closer file override earlier guidance;
4. stops at `project_doc_max_bytes` (32 KiB by default).

The [advanced configuration documentation](https://learn.chatgpt.com/docs/config-file/config-advanced#project-root-detection)
defines `.git` as the default project-root marker and documents project-scoped
`.codex/config.toml` layering. The
[configuration reference](https://learn.chatgpt.com/docs/config-file/config-reference)
defines `project_doc_max_bytes`, `project_doc_fallback_filenames`, and
`project_root_markers`.

On the audit machine, none of those keys was overridden in the active user
config and the repository had no `.codex/config.toml`, so the effective values
were 32,768 bytes, no additional fallback filenames, and `.git` root detection.
`codex 0.147.0 debug prompt-input` empirically showed the old root truncated at
the cap around original line 505; from `apps/desktop`, the root exhausted the
budget and the Desktop file was absent entirely.

Do not use `AGENTS.override.md` as a supplement. It replaces `AGENTS.md` in the
same directory for Codex.

## Hermes discovery (verified in code)

Hermes uses a deliberately similar, but not identical, chain:

- `agent/prompt_builder.py::build_context_files_prompt` selects only one project
  context type. Priority is nearest `.hermes.md`/`HERMES.md` (walking only to
  the Git root), then the `AGENTS.md` chain from Git root through the exact
  workdir, then `CLAUDE.md` in the workdir, then Cursor rules there. Without a
  Git root, AGENTS discovery is limited to the exact workdir to prevent parent
  contamination.
- `AGENTS.override.md` is not recognized by Hermes.
- Every AGENTS file is scanned before the root-to-leaf chain is assembled and
  the aggregate chain is capped. With no explicit
  `context_file_max_chars`, the cap scales to six percent of the model context
  using four characters/token, with a 20,000-character floor and 500,000 ceiling.
  An explicit positive config value wins. Truncation keeps head and tail and
  points the agent at the source files.
- `agent/subdirectory_hints.py` discovers the first `AGENTS.md`, `CLAUDE.md`, or
  Cursor rules file in every newly visited child/ancestor directory within the
  workspace, ordered parent before child. It injects up to 8,000
  characters into the tool result once per directory, preserving system-prompt
  caching. It does not load parents above the initial workdir.
- Shell-path discovery uses platform-aware tokenization so Windows backslashes
  and quoted paths with spaces survive normalization; containment remains bound
  to the resolved workspace.
- CLI and TUI use their launch directory when no configured cwd exists. Gateway
  sessions prefer session cwd and then bridged `TERMINAL_CWD`; accidental
  install-tree fallback is blocked for self-spawned non-CLI surfaces.
- Cron loads project context only for jobs with an explicit `workdir`; jobs
  without one deliberately skip context files.
- Kanban workers set process cwd and `TERMINAL_CWD` to the resolved task
  workspace, so a normal project worktree loads its root file.
- `delegate_task` deliberately creates children with `skip_context_files=True`
  and `skip_memory=True`. The parent must include the applicable repository
  rules and exact workspace in delegated coding context.
- Batch/curator and some internal helper agents also explicitly skip project
  context to keep their prompts isolated.

The audit initially retained exact-workdir loading. Independent review showed
that starting Hermes in a nested directory such as `apps/desktop/src/app`
therefore loaded neither the root nor scoped rules. The loader and progressive
hint ordering were minimally changed to close that demonstrated scope gap;
agent behavior outside instruction discovery is unchanged.

## Ownership map

| Workdir | Codex instruction chain | Hermes startup |
|---|---|---|
| repository root | root | root |
| `agent/` or descendants | root → agent | root → agent |
| `gateway/` or descendants | root → gateway | root → gateway |
| `plugins/` or descendants | root → plugins | root → plugins |
| `plugins/kanban/` or descendants | root → plugins → kanban | root → plugins → kanban |
| `cron/` or descendants | root → cron | root → cron |
| `ui-tui/` or descendants | root → TUI | root → TUI |
| `apps/desktop/` or descendants | root → Desktop | root → Desktop |

Some contracts cross sibling scopes and are explicitly routed: Curator changes
in `hermes_cli/curator.py` or `tools/skill_usage.py` also follow
`agent/AGENTS.md`; delegation isolation appears in both agent and tools rules;
optional skill authors read `skills/AGENTS.md`; TUI protocol changes span the
client and `tui_gateway` files.

Run `python scripts/validate_agent_instructions.py` after changing this
hierarchy. It lists all files, computes representative Codex chains, checks the
32-KiB budget and override masking, and verifies root invariants. Hermes chain
content and sources come from the production resolver; the validator reads the
production runtime cap and separately enforces the project target of 10,000
characters. Each row reports runtime and target headroom, and an over-budget
diagnostic includes the workdir and contributing files.
