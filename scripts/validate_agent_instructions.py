#!/usr/bin/env python3
"""Validate the repository's scoped AGENTS.md hierarchy.

This is an audit utility, not a source-shape test. It checks instruction files
and representative root-to-workdir chains for both Codex and Hermes.
"""

from __future__ import annotations

import argparse
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from agent.prompt_builder import (  # noqa: E402
    _build_agents_md_chain,
    _get_context_file_max_chars,
)


HERMES_EFFECTIVE_CHAIN_TARGET = 10_000

REPRESENTATIVE_PATHS = (
    ".",
    "agent",
    "gateway",
    "plugins",
    "plugins/kanban",
    "cron",
    "ui-tui",
    "apps/desktop",
    "agent/transports",
    "gateway/platforms",
    "plugins/kanban/dashboard",
    "ui-tui/src",
    "apps/desktop/src/app",
)

ROOT_INVARIANTS = (
    "Prompt caching is sacred",
    "narrow waist",
    "verify the premise",
    "The Footprint Ladder",
    "config.yaml",
    ".env",
    "get_hermes_home()",
    "scripts/run_tests.sh",
    "source-code text",
    "immutable commit SHAs",
    "Never disable TLS verification",
    "mechanical god-file extractions",
)

def git_root(start: Path) -> Path:
    current = start.resolve()
    for candidate in (current, *current.parents):
        if (candidate / ".git").exists():
            return candidate
    raise RuntimeError(f"no Git root above {start}")


def dirs_from_root(root: Path, target: Path) -> list[Path]:
    relative = target.resolve().relative_to(root)
    result = [root]
    current = root
    for part in relative.parts:
        current /= part
        result.append(current)
    return result


def codex_chain(root: Path, target: Path, fallbacks: tuple[str, ...]) -> list[Path]:
    chain: list[Path] = []
    for directory in dirs_from_root(root, target):
        for name in ("AGENTS.override.md", "AGENTS.md", *fallbacks):
            candidate = directory / name
            if candidate.is_file() and candidate.stat().st_size:
                chain.append(candidate)
                break
    return chain


def hermes_chain_measurement(target: Path) -> tuple[int, list[Path]]:
    """Measure the exact untruncated chain built by the production resolver."""
    content, sources = _build_agents_md_chain(target)
    return len(content), sources


def hermes_budget_error(
    root: Path,
    target: Path,
    runtime_limit: int,
    target_limit: int,
    measurement: tuple[int, list[Path]] | None = None,
) -> str | None:
    """Return a diagnostic when an effective Hermes chain exceeds a budget."""
    total, chain = measurement or hermes_chain_measurement(target)
    if total <= runtime_limit and total <= target_limit:
        return None
    names = " -> ".join(rel(root, path) for path in chain) or "(none)"
    return (
        f"workdir={rel(root, target)} chain={names} total={total} "
        f"runtime_limit={runtime_limit} target_limit={target_limit} "
        f"runtime_headroom={runtime_limit - total} "
        f"target_headroom={target_limit - total}"
    )


def rel(root: Path, path: Path) -> str:
    value = path.relative_to(root).as_posix()
    return value or "."


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--max-bytes", type=int, default=32_768)
    parser.add_argument(
        "--hermes-max-chars",
        type=int,
        help="runtime cap override (default: production config/dynamic cap)",
    )
    parser.add_argument(
        "--hermes-target-chars",
        type=int,
        default=HERMES_EFFECTIVE_CHAIN_TARGET,
    )
    parser.add_argument("--fallback", action="append", default=[])
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    root = git_root(args.root)
    errors: list[str] = []
    runtime_limit = (
        args.hermes_max_chars
        if args.hermes_max_chars is not None
        else _get_context_file_max_chars(None)
    )
    target_limit = args.hermes_target_chars
    if target_limit > runtime_limit:
        errors.append(
            f"Hermes target {target_limit} exceeds runtime limit {runtime_limit}"
        )

    instruction_files = sorted(root.rglob("AGENTS*.md"))
    hermes_priority_files = sorted(
        path for name in (".hermes.md", "HERMES.md") for path in root.rglob(name)
    )
    if hermes_priority_files:
        errors.append(
            "higher-priority Hermes context masks AGENTS chain: "
            + ", ".join(rel(root, path) for path in hermes_priority_files)
        )
    print("AGENTS_FILES")
    for path in instruction_files:
        print(f"  {rel(root, path)} bytes={path.stat().st_size}")
        if path.name == "AGENTS.override.md":
            errors.append(f"override masks same-directory guidance: {rel(root, path)}")

    scoped_workdirs = tuple(
        "." if path.parent == root else path.parent.relative_to(root).as_posix()
        for path in instruction_files
        if path.name == "AGENTS.md"
    )
    target_names = tuple(dict.fromkeys((*REPRESENTATIVE_PATHS, *scoped_workdirs)))

    root_text = (root / "AGENTS.md").read_text(encoding="utf-8")
    for invariant in ROOT_INVARIANTS:
        if invariant.casefold() not in root_text.casefold():
            errors.append(f"root invariant marker missing: {invariant}")

    print("CODEX_CHAINS")
    for target_name in target_names:
        target = (root / target_name).resolve()
        if not target.is_dir():
            errors.append(f"representative workdir missing: {target_name}")
            continue
        chain = codex_chain(root, target, tuple(args.fallback))
        total = sum(path.stat().st_size for path in chain)
        names = " -> ".join(rel(root, path) for path in chain) or "(none)"
        status = "PASS" if total <= args.max_bytes else "FAIL"
        print(f"  {target_name}: {names} bytes={total}/{args.max_bytes} {status}")
        if total > args.max_bytes:
            errors.append(f"Codex chain exceeds budget at {target_name}: {total}")

    print("HERMES_CHAINS")
    print(f"  runtime_limit={runtime_limit} target_limit={target_limit}")
    for target_name in target_names:
        target = (root / target_name).resolve()
        if not target.is_dir():
            continue
        total, chain = hermes_chain_measurement(target)
        names = " -> ".join(rel(root, path) for path in chain) or "(none)"
        runtime_headroom = runtime_limit - total
        target_headroom = target_limit - total
        status = "PASS" if runtime_headroom >= 0 and target_headroom >= 0 else "FAIL"
        print(
            f"  {target_name}: {names} "
            f"chars={total} runtime={runtime_limit} target={target_limit} "
            f"headroom={runtime_headroom} target_headroom={target_headroom} {status}"
        )
        error = hermes_budget_error(
            root,
            target,
            runtime_limit=runtime_limit,
            target_limit=target_limit,
            measurement=(total, chain),
        )
        if error:
            errors.append(f"Hermes chain exceeds budget: {error}")

    if errors:
        print("VALIDATION=FAIL")
        for error in errors:
            print(f"  ERROR: {error}")
        return 1

    print("VALIDATION=PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
