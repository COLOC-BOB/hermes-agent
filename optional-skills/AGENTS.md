# Optional Skill Instructions

Scope: optional skills under `optional-skills/`.

Repository-wide rules in the root `AGENTS.md` apply before this file. Also read
`skills/AGENTS.md`; its authoring contract applies to optional skills.

Optional skills are explicitly installed through the skills hub and may carry
heavier or niche prerequisites, but “optional” does not relax authoring or
security quality:

- Keep the frontmatter description concise and honest; declare supported
  platforms from actual commands/imports.
- Document third-party CLIs, MCP servers, credentials, and setup under
  `Prerequisites`, with a safe missing-prerequisite path.
- Keep substantial logic in `scripts/`, detail in `references/`, and reusable
  inputs in `templates/`; avoid asking the model to regenerate parsers or
  pipelines on every run.
- Use native Hermes tool names in the procedure and do not introduce core code
  or config solely to support one optional skill.
- Credit the human contributor first and isolate any `.env.example` block.
- Put tests under `tests/skills/`, avoid live network calls, and run them through
  `scripts/run_tests.sh`.

When a skill becomes lightweight and broadly applicable, moving it to bundled
skills is a product decision, not an incidental refactor. Update catalog and
installation references together.

Reference: `website/docs/developer-guide/creating-skills.md`.
