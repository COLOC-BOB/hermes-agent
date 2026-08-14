# Cron Instructions

Scope: `cron/`, cron CLI/tool surfaces, and scheduled-agent execution.

Repository-wide rules in the root `AGENTS.md` apply before this file.

## Scheduling and storage

- `cron/jobs.py` owns validated job persistence and schedule calculations;
  `cron/scheduler.py` owns due-job claiming, execution, and delivery. Keep these
  responsibilities separate.
- Preserve duration, every-phrase, five-field cron, and one-shot ISO schedule
  semantics. Timezone/catch-up changes require deterministic clock tests.
- File locking and claim TTLs prevent duplicate execution across processes.
  Failure cleanup must release both job claims and cwd locks.

## Workdir and agent context

- A job with an explicit absolute `workdir` sets session cwd and temporarily
  bridges `TERMINAL_CWD`; it loads project context from that exact directory.
- A job without `workdir` deliberately sets `skip_context_files=True` and uses
  the scheduler's tool cwd. Do not let a concurrently running workdir job leak
  its process-global environment into it.
- Workdir jobs are serialized around the process-global cwd override while
  workdir-less jobs may remain parallel. Always restore prior environment and
  release reader/writer locks in `finally` paths.
- Cron agents load SOUL identity but skip persistent memory by default. Do not
  use cron prompts to mutate user representations.

## Runtime and delivery

- The current default agent timeout is inactivity-based (600 seconds), not a
  fixed three-minute wall-clock interrupt. Active long jobs may continue; hung
  API/tool activity is interrupted. Keep timeout/claim-TTL derivation aligned.
- Script output and `context_from` are untrusted input and must pass the intended
  scan/size boundaries before entering a prompt.
- Delivery uses a separate cron session with its framing and routing metadata.
  Do not append cron turns into a target chat transcript or enable async child
  completion after the cron turn has ended.

## Verification

Run the relevant `tests/cron/` files. Workdir changes need parallel isolation,
env restoration, context-loading, invalid/missing directory, and lock-release
tests. Scheduling changes need timezone, catch-up, one-shot grace, and duplicate
claim coverage. Delivery changes need multi-target partial-failure tests.

Reference: `website/docs/developer-guide/cron-internals.md`.
