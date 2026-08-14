# Bundled Skill Instructions

Scope: bundled skills under `skills/`.

Repository-wide rules in the root `AGENTS.md` apply before this file.

## Placement and format

- `skills/` is for lightweight, broadly useful skills enabled by default.
  Heavier, niche, or dependency-intensive skills belong in `optional-skills/`.
- Keep `description` to one sentence of at most 60 characters, ending in a
  period. State capability without marketing or repeating the name.
- Use the modern body order: title and short scope, `When to Use`,
  `Prerequisites`, `How to Run`, `Quick Reference`, `Procedure`, `Pitfalls`,
  and `Verification`. Remove repeated setup prose and catalog-like lists.
  Roughly 100 lines for a simple skill and 200 for a complex one is a guide,
  not a snapshot requirement.
- Put non-trivial reusable logic in `scripts/`, deeper material in
  `references/`, and reusable inputs in `templates/`. Reference paths relative
  to the skill directory.

## Tool and platform contract

- Prose names native Hermes tools or an explicitly required MCP server. Do not
  present shell utilities as the primary interaction when Hermes has a native
  `terminal`, `read_file`, `patch`, or `search_files` surface.
- Audit `platforms` against real imports and commands. Prefer portable Python
  (`pathlib`, `tempfile`, `psutil`) before narrowing support; gate POSIX/macOS
  dependencies honestly when unavoidable.
- Put required credentials in prerequisites and established secret setup.
  Skill behavior settings use `metadata.hermes.config` / `skills.config`, not a
  new core environment variable.
- Credit the human contributor first. “Hermes Agent” may be a secondary
  collaborator, not a replacement for authorship.
- Isolate any `.env.example` addition to the skill's own clearly delimited
  block; drop unrelated edits from stale contributor copies.

## Verification

Tests live at `tests/skills/test_<skill>_skill.py`, use stdlib/pytest/mock, and
make no live network calls. Run the exact test through
`scripts/run_tests.sh ... -q`. Validate frontmatter, platform gates, bundled
paths, helper behavior, and safe failure when prerequisites are absent.

Reference: `website/docs/developer-guide/creating-skills.md`.
