"""Operations and migration commands for Arbor Trading Control Plane v2.

This module is deliberately an operations edge around the generic Kanban,
cron, and routing primitives.  It does not contain strategy, exchange, or
Telegram client code.  The Kanban database remains authoritative; the JSON
cockpit is a disposable projection rebuilt by ``trading_control_plane``.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import stat
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator, Mapping, Optional, Sequence

from hermes_constants import get_hermes_home


BOARD = "trading-research"
CONTROL_JOB_NAME = "Arbor Trading Control Plane"
REPLACED_JOB_ID = "721b30f0e95f"
LEGACY_PULSE_JOB_ID = "c8970ec07b55"
RESEARCH_JOB_NAME = "Arbor Crypto Strategy Research"
LEGACY_WATCHDOG_JOB_ID = "8caa93f01884"
LEGACY_EXPERIMENT_JOB_ID = "09d52ea33e4a"
LEGACY_EXPERIMENT_JOB_NAME = "evaluate_orderbook_strategy"
SCRIPT_FILENAME = "arbor_trading_control_plane.py"
MIGRATION_NAME = "trading-control-plane-v2"
DEFAULT_SCHEDULE = "every 5m"
LEGACY_STATE_RELATIVE = Path("loops") / "trl-hermes-cockpit-20260729" / "state.json"
PROJECTION_RELATIVE = Path("loops") / BOARD / "control-plane-v2" / "state.json"
CONTROL_FLAGS = {
    "control_plane_enabled": True,
    "research_generation_enabled": False,
    "live_trading_enabled": False,
    "paper_trading_enabled": False,
}


class PulseAlreadyRunning(RuntimeError):
    """Raised when another process owns the bounded pulse lock."""


def _json_dump(value: Any) -> str:
    return json.dumps(value, indent=2, sort_keys=True, ensure_ascii=False) + "\n"


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _secure_sensitive_path(path: Path, *, directory: bool = False) -> None:
    """Fail closed unless a secret-bearing backup is owner-only."""
    path = Path(path)
    if os.name == "nt":
        system_root = Path(os.environ.get("SystemRoot", r"C:\Windows"))
        whoami = subprocess.run(
            [str(system_root / "System32" / "whoami.exe")],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        identity = whoami.stdout.strip() if whoami.returncode == 0 else ""
        if not identity:
            raise RuntimeError("cannot determine Windows identity for migration backup ACL")
        permission = f"{identity}:(OI)(CI)F" if directory else f"{identity}:(F)"
        secured = subprocess.run(
            [
                str(system_root / "System32" / "icacls.exe"),
                str(path),
                "/inheritance:r",
                "/grant:r",
                permission,
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
            timeout=15,
            check=False,
        )
        if secured.returncode != 0:
            raise RuntimeError(f"cannot secure migration backup ACL: {secured.stderr.strip()}")
        return
    path.chmod(0o700 if directory else 0o600)
    if stat.S_IMODE(path.stat().st_mode) & 0o077:
        raise RuntimeError(f"migration backup is not owner-only: {path}")


def _atomic_write_bytes(path: Path, value: bytes, *, sensitive: bool = False) -> bool:
    """Replace *path* atomically, but do not rewrite identical contents."""
    path = Path(path)
    try:
        if path.read_bytes() == value:
            return False
    except FileNotFoundError:
        pass
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        dir=str(path.parent), prefix=f".{path.name}.", suffix=".tmp"
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(value)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
    if sensitive:
        _secure_sensitive_path(path)
    else:
        try:
            path.chmod(0o600)
        except OSError:
            pass
    return True


def _atomic_write_json(path: Path, value: Mapping[str, Any], *, sensitive: bool = False) -> bool:
    return _atomic_write_bytes(path, _json_dump(value).encode("utf-8"), sensitive=sensitive)


def _script_source() -> Path:
    return Path(__file__).resolve().parent.parent / "scripts" / SCRIPT_FILENAME


def installed_script_path(home: Optional[Path] = None) -> Path:
    return Path(home) / "scripts" / SCRIPT_FILENAME if home else get_hermes_home() / "scripts" / SCRIPT_FILENAME


def migration_dir(home: Optional[Path] = None) -> Path:
    base = Path(home) if home else get_hermes_home()
    return base / "migrations" / MIGRATION_NAME


def _is_control_job(job: Mapping[str, Any]) -> bool:
    return job.get("id") == REPLACED_JOB_ID or str(job.get("name") or "").casefold() == CONTROL_JOB_NAME.casefold()


def _is_legacy_watchdog(job: Mapping[str, Any]) -> bool:
    """Identify only watchdogs coupled to the legacy Trading loop.

    Data-collection watchdogs are intentionally outside this predicate.
    """
    if str(job.get("id") or "") == LEGACY_WATCHDOG_JOB_ID:
        return True
    name = str(job.get("name") or "").casefold()
    if "watchdog" not in name:
        return False
    payload = " ".join(
        str(job.get(key) or "") for key in ("name", "prompt", "script")
    ).casefold()
    return (
        "tradingresearchloop" in payload
        or "trading_research_loop" in payload
        or ("trading" in payload and "legacy" in payload)
        or ("arbor" in payload and "legacy" in payload)
        or (
            str(job.get("script") or "").casefold().endswith("trading_watchdog.py")
            and "trading-research" in payload
        )
    )


def _is_legacy_experiment(job: Mapping[str, Any]) -> bool:
    return (
        str(job.get("id") or "") == LEGACY_EXPERIMENT_JOB_ID
        or str(job.get("name") or "").casefold() == LEGACY_EXPERIMENT_JOB_NAME.casefold()
    )


def _job_enabled(job: Mapping[str, Any]) -> bool:
    return bool(job.get("enabled", True)) and job.get("state") != "paused"


def _schedule_display(job: Mapping[str, Any]) -> str:
    schedule = job.get("schedule")
    if isinstance(schedule, Mapping):
        return str(job.get("schedule_display") or schedule.get("display") or "")
    return str(job.get("schedule_display") or schedule or "")


def _desired_job_updates(
    script_name: str, schedule: str, *, enabled: bool
) -> dict[str, Any]:
    updates = {
        "name": CONTROL_JOB_NAME,
        "prompt": "",
        "script": script_name,
        "no_agent": True,
        "deliver": "local",
        "origin": None,
        "skills": [],
        "skill": None,
        "context_from": None,
        "enabled_toolsets": None,
        "workdir": None,
        "model": None,
        "provider": None,
        "base_url": None,
        "attach_to_session": False,
        "repeat": {"times": None, "completed": 0},
        "schedule": schedule,
        "schedule_display": schedule,
        "enabled": enabled,
        "state": "scheduled" if enabled else "paused",
        "paused_at": None if enabled else "migration",
        "paused_reason": None if enabled else "v2 migration preparation",
    }
    return updates


def _job_converged(
    job: Mapping[str, Any],
    script_name: str,
    schedule: Optional[str] = None,
    *,
    enabled: Optional[bool] = None,
) -> bool:
    repeat = job.get("repeat")
    return (
        str(job.get("name") or "") == CONTROL_JOB_NAME
        and str(job.get("prompt") or "") == ""
        and str(job.get("script") or "") == script_name
        and bool(job.get("no_agent"))
        and str(job.get("deliver") or "") == "local"
        and (schedule is None or _schedule_display(job) == schedule)
        and (enabled is None or _job_enabled(job) is enabled)
        and job.get("origin") is None
        and not job.get("context_from")
        and not job.get("skills")
        and job.get("skill") is None
        and not job.get("enabled_toolsets")
        and job.get("workdir") is None
        and job.get("model") is None
        and job.get("provider") is None
        and job.get("base_url") is None
        and job.get("attach_to_session") is False
        and isinstance(repeat, Mapping)
        and repeat.get("times") is None
    )


def _select_control_job(jobs: Sequence[Mapping[str, Any]]) -> Optional[Mapping[str, Any]]:
    by_id = next((job for job in jobs if job.get("id") == REPLACED_JOB_ID), None)
    if by_id is not None:
        return by_id
    named = sorted(
        (job for job in jobs if str(job.get("name") or "").casefold() == CONTROL_JOB_NAME.casefold()),
        key=lambda item: str(item.get("id") or ""),
    )
    return named[0] if named else None


def _backup_once(path: Path, value: bytes) -> None:
    if not path.exists():
        _atomic_write_bytes(path, value, sensitive=True)
    else:
        _secure_sensitive_path(path)


def _snapshot_installation(home: Path, jobs: Sequence[Mapping[str, Any]], script_path: Path) -> dict[str, Any]:
    from hermes_cli.config import get_config_path

    directory = migration_dir(home)
    directory.mkdir(parents=True, exist_ok=True)
    _secure_sensitive_path(directory, directory=True)
    config_path = get_config_path()
    config_exists = config_path.exists()
    script_exists = script_path.exists()
    projection_path = home / PROJECTION_RELATIVE
    projection_exists = projection_path.exists()
    config_bytes = config_path.read_bytes() if config_exists else b""
    script_bytes = script_path.read_bytes() if script_exists else b""
    projection_bytes = projection_path.read_bytes() if projection_exists else b""
    jobs_bytes = _json_dump({"jobs": list(jobs)}).encode("utf-8")
    _backup_once(directory / "config.before.yaml", config_bytes)
    _backup_once(directory / "cron-jobs.before.json", jobs_bytes)
    if script_exists:
        _backup_once(directory / "script.before.py", script_bytes)
    if projection_exists:
        _backup_once(directory / "state.before.json", projection_bytes)
    return {
        "config_existed": config_exists,
        "script_existed": script_exists,
        "projection_existed": projection_exists,
        "config_sha256": _sha256_bytes(config_bytes),
        "jobs_sha256": _sha256_bytes(jobs_bytes),
        "script_sha256": _sha256_bytes(script_bytes) if script_exists else None,
        "projection_sha256": _sha256_bytes(projection_bytes) if projection_exists else None,
    }


def _migrate_projection(home: Path) -> dict[str, Any]:
    """Rebuild v2 from Kanban and retain only non-operational v1 annotations."""
    from hermes_cli import kanban_db as kb
    from hermes_cli.trading_control_plane import (
        migrate_v1_cache,
        rebuild_trading_research_loop,
    )

    destination = home / PROJECTION_RELATIVE
    conn = kb.connect(board=BOARD)
    try:
        projection = rebuild_trading_research_loop(conn, cache_path=destination)
    finally:
        conn.close()
    legacy_path = home / LEGACY_STATE_RELATIVE
    legacy_migrated = False
    if legacy_path.exists():
        projection = migrate_v1_cache(legacy_path, projection, output_path=destination)
        legacy_migrated = True
    if projection.get("source_of_truth") != "kanban" or projection.get("schema_version") != 2:
        raise RuntimeError("rebuilt TradingResearchLoop projection is not Kanban-sourced v2")
    return {
        "path": str(destination),
        "source_of_truth": projection.get("source_of_truth"),
        "revision": projection.get("revision"),
        "legacy_annotations_migrated": legacy_migrated,
        "operational_state_imported": bool(
            isinstance(projection.get("migration"), Mapping)
            and projection["migration"].get("operational_state_imported")
        ),
    }


def _write_control_flags() -> bool:
    from hermes_cli.config import get_config_path, read_raw_config, atomic_config_write
    from hermes_cli.kanban_routing import load_board_policy

    config = read_raw_config()
    if not isinstance(config, dict):
        config = {}
    before_rendered = _json_dump(config)
    policy = load_board_policy(config, BOARD)
    covered_threads = {str(route.thread_id) for route in policy.routes}

    kanban = config.get("kanban")
    if not isinstance(kanban, dict):
        kanban = {}
        config["kanban"] = kanban
    routing = kanban.get("routing")
    if not isinstance(routing, dict):
        routing = {}
        kanban["routing"] = routing
    boards = routing.get("boards")
    if not isinstance(boards, dict):
        boards = {}
        routing["boards"] = boards
    existing_board = boards.get(BOARD)
    existing_chat = (
        str(existing_board.get("chat_id") or "").strip()
        if isinstance(existing_board, Mapping)
        else ""
    )

    # Derive the board chat from the legacy inbound routes before removing
    # them.  The topic set comes from the shared policy; no desk table is
    # repeated in this operations module.
    chat_counts: dict[str, int] = {}
    route_containers: list[tuple[dict[str, Any], str]] = []
    if isinstance(config.get("profile_routes"), list):
        route_containers.append((config, "profile_routes"))
    gateway = config.get("gateway")
    if isinstance(gateway, dict) and isinstance(gateway.get("profile_routes"), list):
        route_containers.append((gateway, "profile_routes"))
    for container, key in route_containers:
        for route in container[key]:
            if not isinstance(route, Mapping):
                continue
            if str(route.get("platform") or "").casefold() != policy.platform:
                continue
            thread_id = str(route.get("thread_id") or "").strip()
            chat_id = str(route.get("chat_id") or "").strip()
            if thread_id in covered_threads and chat_id:
                chat_counts[chat_id] = chat_counts.get(chat_id, 0) + 1
    derived_chat = existing_chat
    if not derived_chat and chat_counts:
        ranked = sorted(chat_counts.items(), key=lambda item: (-item[1], item[0]))
        if len(ranked) > 1 and ranked[0][1] == ranked[1][1]:
            raise ValueError("legacy Trading profile routes span ambiguous Telegram chats")
        derived_chat = ranked[0][0]

    board_override: dict[str, Any] = (
        dict(existing_board) if isinstance(existing_board, Mapping) else {}
    )
    board_override["enabled"] = True
    if derived_chat:
        board_override["chat_id"] = derived_chat
    boards[BOARD] = board_override

    # The generated inbound routes now come from the board policy.  Remove
    # only covered Telegram routes for this one chat, retaining General topic
    # 1, other chats/boards, and non-Telegram routes.
    if derived_chat:
        for container, key in route_containers:
            container[key] = [
                route
                for route in container[key]
                if not (
                    isinstance(route, Mapping)
                    and str(route.get("platform") or "").casefold() == policy.platform
                    and str(route.get("chat_id") or "").strip() == derived_chat
                    and str(route.get("thread_id") or "").strip() in covered_threads
                )
            ]

    legacy_research = config.get("trading_research")
    if isinstance(legacy_research, dict):
        legacy_research.pop("topic_by_role", None)

    section = config.get("trading_control_plane")
    if not isinstance(section, dict):
        section = {}
        config["trading_control_plane"] = section
    section.update(CONTROL_FLAGS)
    recovery = section.get("recovery")
    if not isinstance(recovery, dict):
        recovery = {}
        section["recovery"] = recovery
    recovery["apply"] = True
    # This pointer documents the shared table without copying any desk entry.
    section["routing_policy"] = f"kanban.routing.boards.{BOARD}"
    changed = _json_dump(config) != before_rendered
    if changed:
        atomic_config_write(get_config_path(), config, sort_keys=False)
    return changed


def _validate_pre_migration_config() -> None:
    """Reject ambiguous safety values before changing any live file/job."""
    from hermes_cli.config import read_raw_config

    config = read_raw_config()
    section = config.get("trading_control_plane")
    if section is None:
        return
    if not isinstance(section, Mapping):
        raise ValueError("trading_control_plane must be a mapping")
    for key in CONTROL_FLAGS:
        if key in section and not isinstance(section[key], bool):
            raise ValueError(f"trading_control_plane.{key} must be true or false")
    recovery = section.get("recovery")
    if recovery is not None and not isinstance(recovery, Mapping):
        raise ValueError("trading_control_plane.recovery must be a mapping")
    if isinstance(recovery, Mapping) and "apply" in recovery and not isinstance(
        recovery["apply"], bool
    ):
        raise ValueError("trading_control_plane.recovery.apply must be true or false")


def _disable_job(job: Mapping[str, Any], reason: str) -> bool:
    if not _job_enabled(job):
        return False
    from cron.jobs import pause_job

    return pause_job(str(job["id"]), reason=reason) is not None


def _conflict_reason(job: Mapping[str, Any], *, target_id: Optional[str]) -> Optional[str]:
    job_id = str(job.get("id") or "")
    name = str(job.get("name") or "")
    if job_id == target_id:
        return "control plane quiesced during v2 migration"
    if _is_control_job(job):
        return "duplicate Trading control plane disabled by v2 migration"
    if job_id == LEGACY_PULSE_JOB_ID:
        return "legacy Arbor pulse remains disabled after v2 migration"
    if name.casefold() == RESEARCH_JOB_NAME.casefold():
        return "strategy research generation is disabled during control-plane validation"
    if _is_legacy_experiment(job):
        return "legacy orderbook strategy experiment disabled during validation"
    if _is_legacy_watchdog(job):
        return "legacy TradingResearchLoop watchdog replaced by v2 pulse"
    return None


def _prepare_cron(schedule: str) -> tuple[str, list[dict[str, Any]]]:
    """Disable conflicts and prepare one exact, still-paused target."""
    from cron.jobs import create_job, list_jobs, update_job

    jobs = list_jobs(include_disabled=True)
    target = _select_control_job(jobs)
    actions: list[dict[str, Any]] = []
    target_id = str(target["id"]) if target is not None else None
    for job in jobs:
        reason = _conflict_reason(job, target_id=target_id)
        if reason and _disable_job(job, reason):
            actions.append(
                {"job_id": str(job.get("id")), "name": str(job.get("name") or ""), "action": "disabled", "reason": reason}
            )

    if target is None:
        created = create_job(
            prompt="",
            schedule=schedule,
            name=CONTROL_JOB_NAME,
            deliver="local",
            script=SCRIPT_FILENAME,
            no_agent=True,
            attach_to_session=False,
        )
        target_id = str(created["id"])
        _disable_job(created, "control plane quiesced during v2 migration")
        actions.append({"job_id": target_id, "action": "created_paused_control_plane"})
    else:
        target_id = str(target["id"])
    prepared = next(job for job in list_jobs(include_disabled=True) if str(job.get("id")) == target_id)
    if not _job_converged(prepared, SCRIPT_FILENAME, schedule, enabled=False):
        update_job(
            target_id,
            _desired_job_updates(SCRIPT_FILENAME, schedule, enabled=False),
        )
        actions.append({"job_id": target_id, "action": "prepared_control_plane"})
    return str(target_id), actions


def _activate_cron(target_id: str, schedule: str) -> dict[str, Any]:
    """Perform the one final cron mutation: enable the prepared target."""
    from cron.jobs import list_jobs, update_job

    jobs = list_jobs(include_disabled=True)
    target = next((job for job in jobs if str(job.get("id")) == target_id), None)
    if target is None or not _job_converged(
        target, SCRIPT_FILENAME, schedule, enabled=False
    ):
        raise RuntimeError("control-plane cron target is not exactly prepared")
    for job in jobs:
        if str(job.get("id")) != target_id and _conflict_reason(job, target_id=target_id) and _job_enabled(job):
            raise RuntimeError(f"cron conflict became enabled during migration: {job.get('id')}")
    activated = update_job(
        target_id,
        {
            "enabled": True,
            "state": "scheduled",
            "paused_at": None,
            "paused_reason": None,
        },
    )
    if activated is None:
        raise RuntimeError("failed to activate control-plane cron target")
    return activated


def migrate_installation(
    *,
    home: Optional[Path] = None,
    schedule: str = DEFAULT_SCHEDULE,
    script_source: Optional[Path] = None,
) -> dict[str, Any]:
    """Serialize migration against pulses and the native cron ticker lock."""
    from cron.jobs import _jobs_lock

    target_home = Path(home) if home else get_hermes_home()
    operation_lock = target_home / "run" / "trading-control-plane.pulse.lock"
    with pulse_lock(operation_lock), _jobs_lock():
        manifest_path = migration_dir(target_home) / "manifest.json"
        if manifest_path.exists():
            verification = verify_installation(
                home=target_home,
                script_source=script_source,
            )
            if verification["ok"]:
                existing = json.loads(manifest_path.read_text(encoding="utf-8"))
                if isinstance(existing, dict) and existing.get("migration") == MIGRATION_NAME:
                    return existing
        return _migrate_installation_locked(
            home=target_home,
            schedule=schedule,
            script_source=script_source,
        )


def _migrate_installation_locked(
    *,
    home: Optional[Path] = None,
    schedule: str = DEFAULT_SCHEDULE,
    script_source: Optional[Path] = None,
) -> dict[str, Any]:
    """Install and converge v2 atomically per store, with durable rollback.

    Re-running the migration is a no-op once every invariant is satisfied.
    If a step fails, the pre-migration snapshots are restored before the
    exception is re-raised.
    """
    from cron.jobs import load_jobs, save_jobs
    from hermes_cli.config import get_config_path

    target_home = Path(home) if home else get_hermes_home()
    source = Path(script_source) if script_source else _script_source()
    source_bytes = source.read_bytes()
    script_path = installed_script_path(target_home)
    jobs_before = load_jobs()
    config_path = get_config_path()
    _validate_pre_migration_config()
    projection_path = target_home / PROJECTION_RELATIVE
    immediate_files = {
        config_path: (config_path.exists(), config_path.read_bytes() if config_path.exists() else b""),
        script_path: (script_path.exists(), script_path.read_bytes() if script_path.exists() else b""),
        projection_path: (
            projection_path.exists(),
            projection_path.read_bytes() if projection_path.exists() else b"",
        ),
    }
    snapshots = _snapshot_installation(target_home, jobs_before, script_path)
    directory = migration_dir(target_home)
    manifest_path = directory / "manifest.json"
    existing_manifest: dict[str, Any] = {}
    try:
        if manifest_path.exists():
            raw_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            if isinstance(raw_manifest, dict):
                existing_manifest = raw_manifest
    except (OSError, json.JSONDecodeError):
        existing_manifest = {}

    # Persist the existence bits before the first mutation so an exception in
    # any later step can faithfully restore an originally absent config or
    # script instead of materializing an empty file.
    if not existing_manifest:
        existing_manifest = {
            "schema_version": 1,
            "migration": MIGRATION_NAME,
            "original": snapshots,
            "prepared": True,
            "rolled_back": False,
        }
        _atomic_write_json(manifest_path, existing_manifest, sensitive=True)

    try:
        target_job_id, cron_actions = _prepare_cron(schedule)
        script_changed = _atomic_write_bytes(script_path, source_bytes)
        config_changed = _write_control_flags()
        state_migration = _migrate_projection(target_home)
        prepared = verify_installation(
            home=target_home,
            script_source=source,
            require_running=False,
        )
        if not prepared["ok"]:
            raise RuntimeError(
                "migration preparation verification failed: "
                + "; ".join(prepared["failures"])
            )
        # Activation is the last operational mutation while both locks remain
        # held. The ticker can never observe a new job with old files/state.
        _activate_cron(target_job_id, schedule)
        cron_actions.append({"job_id": target_job_id, "action": "activated_control_plane"})
        verification = verify_installation(home=target_home, script_source=source)
        if not verification["ok"]:
            raise RuntimeError("migration verification failed: " + "; ".join(verification["failures"]))
    except Exception:
        # Roll back this attempt, not necessarily all the way to the first-ever
        # migration.  Durable backups remain available for the explicit
        # operator rollback command.
        save_jobs(jobs_before)
        for path, (existed, contents) in immediate_files.items():
            if existed:
                _atomic_write_bytes(
                    path, contents, sensitive=(path == config_path)
                )
            else:
                try:
                    path.unlink()
                except FileNotFoundError:
                    pass
        raise

    manifest = {
        "schema_version": 1,
        "migration": MIGRATION_NAME,
        "board": BOARD,
        "target_job_id": target_job_id,
        "installed_script": str(script_path),
        "installed_script_sha256": _sha256_bytes(source_bytes),
        "routing_policy": f"kanban.routing.boards.{BOARD}",
        "flags": dict(CONTROL_FLAGS),
        "backups": {
            "config": "config.before.yaml",
            "cron_jobs": "cron-jobs.before.json",
            "script": "script.before.py" if snapshots["script_existed"] else None,
            "projection": "state.before.json" if snapshots["projection_existed"] else None,
        },
        "original": snapshots if not existing_manifest else existing_manifest.get("original", snapshots),
        "rollback_command": f"{sys.executable} -m hermes_cli.main trading-control-plane migrate --rollback",
        "last_run": {
            "script_changed": script_changed,
            "config_changed": config_changed,
            "cron_actions": cron_actions,
            "state_migration": state_migration,
        },
        "verification": verification,
        "rolled_back": False,
    }
    _atomic_write_json(manifest_path, manifest, sensitive=True)
    return manifest


def _validated_rollback_payload(home: Path) -> dict[str, Any]:
    """Read and validate every rollback byte/digest before live mutation."""
    directory = migration_dir(home)
    manifest_path = directory / "manifest.json"
    if not manifest_path.exists():
        raise FileNotFoundError(f"rollback manifest is missing in {directory}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(manifest, dict) or manifest.get("migration") != MIGRATION_NAME:
        raise ValueError("rollback manifest is invalid")
    original = manifest.get("original")
    if not isinstance(original, Mapping):
        raise ValueError("rollback manifest has no original snapshot metadata")

    def read_backup(name: str, digest_key: str, *, required: bool) -> Optional[bytes]:
        path = directory / name
        if not required:
            return None
        if not path.exists():
            raise FileNotFoundError(f"rollback backup is missing: {name}")
        _secure_sensitive_path(path)
        contents = path.read_bytes()
        expected = original.get(digest_key)
        if not isinstance(expected, str) or _sha256_bytes(contents) != expected:
            raise ValueError(f"rollback backup digest mismatch: {name}")
        return contents

    config_bytes = read_backup("config.before.yaml", "config_sha256", required=True)
    jobs_bytes = read_backup("cron-jobs.before.json", "jobs_sha256", required=True)
    script_bytes = read_backup(
        "script.before.py",
        "script_sha256",
        required=bool(original.get("script_existed")),
    )
    projection_bytes = read_backup(
        "state.before.json",
        "projection_sha256",
        required=bool(original.get("projection_existed")),
    )
    jobs_doc = json.loads((jobs_bytes or b"").decode("utf-8"))
    jobs = jobs_doc.get("jobs") if isinstance(jobs_doc, Mapping) else None
    if not isinstance(jobs, list) or not all(isinstance(job, Mapping) for job in jobs):
        raise ValueError("rollback cron snapshot is invalid")
    return {
        "manifest": manifest,
        "manifest_path": manifest_path,
        "original": original,
        "config": config_bytes or b"",
        "script": script_bytes,
        "projection": projection_bytes,
        "jobs": jobs,
    }


def rollback_installation(*, home: Optional[Path] = None, mark_manifest: bool = True) -> dict[str, Any]:
    """Restore a fully prevalidated snapshot under pulse and cron locks."""
    from cron.jobs import _jobs_lock

    target_home = Path(home) if home else get_hermes_home()
    operation_lock = target_home / "run" / "trading-control-plane.pulse.lock"
    with pulse_lock(operation_lock), _jobs_lock():
        return _rollback_installation_locked(
            home=target_home, mark_manifest=mark_manifest
        )


def _rollback_installation_locked(*, home: Path, mark_manifest: bool) -> dict[str, Any]:
    from cron.jobs import save_jobs
    from hermes_cli.config import get_config_path

    target_home = Path(home)
    payload = _validated_rollback_payload(target_home)
    original = payload["original"]
    config_path = get_config_path()
    if bool(original.get("config_existed", True)):
        _atomic_write_bytes(config_path, payload["config"], sensitive=True)
    else:
        try:
            config_path.unlink()
        except FileNotFoundError:
            pass

    script_path = installed_script_path(target_home)
    if bool(original.get("script_existed")):
        _atomic_write_bytes(script_path, payload["script"])
    else:
        try:
            script_path.unlink()
        except FileNotFoundError:
            pass

    projection_path = target_home / PROJECTION_RELATIVE
    if bool(original.get("projection_existed")):
        _atomic_write_bytes(projection_path, payload["projection"])
    else:
        try:
            projection_path.unlink()
        except FileNotFoundError:
            pass

    # Cron jobs are restored last while the native global lock excludes the
    # ticker; no restored legacy job can observe partially restored files.
    save_jobs(payload["jobs"])

    manifest = payload["manifest"]
    if mark_manifest:
        manifest["rolled_back"] = True
        manifest["rollback_result"] = "restored"
        _atomic_write_json(payload["manifest_path"], manifest, sensitive=True)
    return {"ok": True, "migration": MIGRATION_NAME, "restored": ["config", "cron_jobs", "script", "projection"]}


def _load_effective_config() -> dict[str, Any]:
    from hermes_cli.config import load_config

    return load_config()


def verify_installation(
    *,
    home: Optional[Path] = None,
    script_source: Optional[Path] = None,
    require_running: bool = True,
) -> dict[str, Any]:
    from cron.jobs import list_jobs
    from hermes_cli.config import read_raw_config
    from hermes_cli.kanban_routing import load_board_policy

    target_home = Path(home) if home else get_hermes_home()
    source = Path(script_source) if script_source else _script_source()
    failures: list[str] = []
    config = _load_effective_config()
    section = config.get("trading_control_plane")
    if not isinstance(section, Mapping):
        failures.append("trading_control_plane config section is missing")
        section = {}
    for key, expected in CONTROL_FLAGS.items():
        if section.get(key) is not expected:
            failures.append(f"{key} must be {str(expected).lower()}")
    recovery = section.get("recovery")
    if not isinstance(recovery, Mapping) or recovery.get("apply") is not True:
        failures.append("trading_control_plane.recovery.apply must be true")
    if section.get("routing_policy") != f"kanban.routing.boards.{BOARD}":
        failures.append("routing policy is not centralized on the Kanban board policy")
    raw_config = read_raw_config()
    policy = load_board_policy(raw_config, BOARD)
    if not policy.chat_id:
        failures.append("central Trading board policy has no Telegram chat_id")
    covered_threads = {str(route.thread_id) for route in policy.routes}
    for container in (
        raw_config,
        raw_config.get("gateway") if isinstance(raw_config.get("gateway"), Mapping) else {},
    ):
        legacy_routes = container.get("profile_routes") if isinstance(container, Mapping) else None
        if not isinstance(legacy_routes, list):
            continue
        if any(
            isinstance(route, Mapping)
            and str(route.get("platform") or "").casefold() == policy.platform
            and str(route.get("chat_id") or "").strip() == str(policy.chat_id or "")
            and str(route.get("thread_id") or "").strip() in covered_threads
            for route in legacy_routes
        ):
            failures.append("legacy Trading gateway.profile_routes duplicates remain")
            break
    legacy_research = raw_config.get("trading_research")
    if isinstance(legacy_research, Mapping) and "topic_by_role" in legacy_research:
        failures.append("legacy trading_research.topic_by_role mapping remains")

    script_path = installed_script_path(target_home)
    if not script_path.exists():
        failures.append(f"installed pulse script is missing: {script_path}")
    elif source.exists() and _sha256_bytes(script_path.read_bytes()) != _sha256_bytes(source.read_bytes()):
        failures.append("installed pulse script differs from the repository source")

    projection_path = target_home / PROJECTION_RELATIVE
    try:
        projection = json.loads(projection_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        projection = {}
    if projection.get("schema_version") != 2 or projection.get("source_of_truth") != "kanban":
        failures.append("TradingResearchLoop v2 projection is missing or not Kanban-sourced")
    migration = projection.get("migration")
    if isinstance(migration, Mapping) and migration.get("operational_state_imported") is not False:
        failures.append("legacy operational counters were imported into v2")

    jobs = list_jobs(include_disabled=True)
    control_jobs = [job for job in jobs if _is_control_job(job)]
    enabled_control = [job for job in control_jobs if _job_enabled(job)]
    target = _select_control_job(control_jobs)
    if target is None:
        failures.append("control-plane cron target is missing")
    elif not _job_converged(target, SCRIPT_FILENAME):
        failures.append("control-plane cron target content is not exact")
    if require_running and len(enabled_control) != 1:
        failures.append(f"expected exactly one enabled control-plane job, found {len(enabled_control)}")
    elif require_running and target is not None and str(enabled_control[0].get("id")) != str(target.get("id")):
        failures.append("enabled control-plane job is not a no-agent local pulse")
    for job in jobs:
        job_id = str(job.get("id") or "")
        if target is not None and job_id == str(target.get("id")):
            continue
        reason = _conflict_reason(job, target_id=str(target.get("id")) if target else None)
        if reason and _job_enabled(job):
            failures.append(f"cron conflict {job_id or job.get('name')} is enabled")

    return {
        "ok": not failures,
        "failures": failures,
        "enabled_control_plane_jobs": [str(job.get("id")) for job in enabled_control],
        "target_job_id": str(target.get("id")) if target else None,
        "legacy_arbor_conflict": "NONE" if not any("legacy Arbor pulse" in item for item in failures) else "PRESENT",
        "flags": {key: section.get(key) for key in CONTROL_FLAGS},
        "script": str(script_path),
        "source_of_truth": projection.get("source_of_truth"),
    }


def status_report(*, home: Optional[Path] = None) -> dict[str, Any]:
    from cron.jobs import list_jobs
    from hermes_cli import kanban_db as kb
    from hermes_cli.trading_control_plane import default_projection_path

    target_home = Path(home) if home else get_hermes_home()
    config = _load_effective_config()
    section = config.get("trading_control_plane") if isinstance(config.get("trading_control_plane"), Mapping) else {}
    jobs = list_jobs(include_disabled=True)
    control_jobs = [job for job in jobs if _is_control_job(job)]
    db_path = kb.kanban_db_path(board=BOARD)
    projection_path = default_projection_path() if home is None else target_home / "loops" / BOARD / "control-plane-v2" / "state.json"
    projection: dict[str, Any] = {}
    try:
        if projection_path.exists():
            raw = json.loads(projection_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                projection = raw
    except (OSError, json.JSONDecodeError):
        projection = {"error": "projection is unreadable"}
    return {
        "board": BOARD,
        "control_plane_enabled": section.get("control_plane_enabled", False),
        "research_generation_enabled": section.get("research_generation_enabled", False),
        "live_trading_enabled": section.get("live_trading_enabled", False),
        "paper_trading_enabled": section.get("paper_trading_enabled", False),
        "board_db": str(db_path),
        "board_exists": db_path.exists(),
        "projection": str(projection_path),
        "revision": projection.get("revision"),
        "last_event_id": projection.get("last_event_id"),
        "active_lanes": projection.get("active_lanes", []),
        "blockers": projection.get("blockers", []),
        "control_jobs": [
            {"id": job.get("id"), "name": job.get("name"), "enabled": _job_enabled(job), "schedule": _schedule_display(job)}
            for job in control_jobs
        ],
    }


def doctor_report(*, home: Optional[Path] = None) -> dict[str, Any]:
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_routing import load_board_policy

    status = status_report(home=home)
    config = _load_effective_config()
    policy = load_board_policy(config, BOARD)
    db_path = Path(status["board_db"])
    checks = {
        "routing_policy_enabled": policy.enabled and bool(policy.routes),
        "routing_policy_has_explicit_fallback": bool(policy.fallback.thread_id and policy.fallback.reason),
        "board_exists": db_path.exists(),
        "script_installed": installed_script_path(home).exists(),
        "single_control_plane": sum(1 for job in status["control_jobs"] if job["enabled"]) == 1,
        "no_live_or_paper_trading": not status["live_trading_enabled"] and not status["paper_trading_enabled"],
        "research_generation_disabled": not status["research_generation_enabled"],
    }
    if db_path.exists():
        try:
            conn = kb.connect(db_path=db_path)
            try:
                row = conn.execute("PRAGMA quick_check").fetchone()
                checks["kanban_integrity"] = bool(row and str(row[0]).casefold() == "ok")
            finally:
                conn.close()
        except (OSError, sqlite3.Error):
            checks["kanban_integrity"] = False
    else:
        checks["kanban_integrity"] = False
    return {"ok": all(checks.values()), "checks": checks, "status": status}


@contextmanager
def pulse_lock(path: Path) -> Iterator[None]:
    """Cross-platform, non-blocking process lock for a single pulse."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    stream = path.open("a+b")
    acquired = False
    try:
        stream.seek(0, os.SEEK_END)
        if stream.tell() == 0:
            stream.write(b"0")
            stream.flush()
        stream.seek(0)
        try:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            acquired = True
        except (OSError, BlockingIOError) as exc:
            raise PulseAlreadyRunning(f"another Trading control-plane pulse owns {path}") from exc
        yield
    finally:
        if acquired:
            try:
                stream.seek(0)
                if os.name == "nt":
                    import msvcrt

                    msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl

                    fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
        stream.close()


def run_pulse(*, home: Optional[Path] = None, max_recovery_actions: int = 20) -> dict[str, Any]:
    from hermes_cli import kanban_db as kb
    from hermes_cli.trading_control_plane import pulse_control_plane

    target_home = Path(home) if home else get_hermes_home()
    lock_path = target_home / "run" / "trading-control-plane.pulse.lock"
    with pulse_lock(lock_path):
        config = _load_effective_config()
        section = config.get("trading_control_plane")
        if not isinstance(section, Mapping) or any(
            section.get(key) is not expected for key, expected in CONTROL_FLAGS.items()
        ) or not isinstance(section.get("recovery"), Mapping) or section["recovery"].get("apply") is not True:
            raise RuntimeError(
                "Trading control-plane pulse refused: safety flags must be "
                "control/recovery=true and research/live/paper=false"
            )
        conn = kb.connect(board=BOARD)
        try:
            return pulse_control_plane(
                conn,
                config,
                max_recovery_actions=max_recovery_actions,
            )
        finally:
            conn.close()


def rebuild_state() -> dict[str, Any]:
    from hermes_cli import kanban_db as kb
    from hermes_cli.trading_control_plane import rebuild_trading_research_loop

    conn = kb.connect(board=BOARD)
    try:
        return rebuild_trading_research_loop(conn)
    finally:
        conn.close()


def routing_test_report() -> dict[str, Any]:
    from hermes_cli.kanban_routing import load_board_policy

    policy = load_board_policy(_load_effective_config(), BOARD)
    inbound = {(item.get("thread_id"), item.get("profile")) for item in policy.inbound_routes()}
    failures: list[str] = []
    routes: list[dict[str, Any]] = []
    for route in policy.routes:
        outbound = policy.resolve_outbound(lane=route.lane)
        pair = (route.thread_id, route.profile)
        if (outbound.thread_id, outbound.profile) != pair:
            failures.append(f"outbound mismatch for {route.lane}")
        if pair not in inbound:
            failures.append(f"inbound mismatch for {route.lane}")
        routes.append({"lane": route.lane, "profile": route.profile, "thread_id": route.thread_id})
    fallback = policy.resolve_outbound(profile="unconfigured-profile")
    if not fallback.fallback_used or not fallback.reason:
        failures.append("fallback is not observable")
    return {
        "ok": not failures,
        "INBOUND_ROUTING": "PASS" if not failures else "FAIL",
        "OUTBOUND_ROUTING": "PASS" if not failures else "FAIL",
        "OBSERVABLE_FALLBACK": "PASS" if fallback.fallback_used and bool(fallback.reason) else "FAIL",
        "routes": routes,
        "failures": failures,
    }


class _FakeTransport:
    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []

    def deliver(self, event: Mapping[str, Any], subscription: Mapping[str, Any]) -> None:
        """Record one watcher delivery without opening a network connection."""
        metadata = subscription.get("delivery_metadata")
        if isinstance(metadata, str):
            metadata = json.loads(metadata)
        metadata = dict(metadata or {})
        if metadata.get("routing_origin") != "kanban":
            raise ValueError("fake transport only accepts Kanban-routed deliveries")
        self.sent.append({"event": dict(event), "metadata": metadata})

    def inbound(self, message: Mapping[str, Any]) -> bool:
        # Outbound Kanban notifications are terminal; they never re-enter the
        # inbound router and therefore cannot make a repost loop.
        return message.get("routing_origin") != "kanban"


def e2e_dry_run() -> dict[str, Any]:
    """Hermetic multi-desk proof using the native Kanban outbox protocol.

    This is deliberately a fake transport proof, not evidence of live Telegram
    delivery.  Subscriptions, terminal events, leases, durable cursor ACKs and
    routing metadata are nevertheless exercised against a temporary real DB.
    """
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_routing import load_board_policy, sync_task_subscription
    from unittest import mock

    # Prove the opt-in policy even before installation. This activates the
    # canonical default table only inside the temporary database and never
    # writes config or opens a transport.
    policy = load_board_policy(
        {
            "kanban": {
                "routing": {
                    "boards": {
                        BOARD: {"enabled": True, "chat_id": "fake-chat"}
                    }
                }
            }
        },
        BOARD,
    )
    checks: dict[str, bool] = {}
    network_attempts: list[str] = []

    def _deny_socket(*args: Any, **kwargs: Any) -> None:
        network_attempts.append(repr((args, kwargs)))
        raise RuntimeError("network access is forbidden during e2e-dry-run")

    with mock.patch("socket.socket", side_effect=_deny_socket), tempfile.TemporaryDirectory(
        prefix="hermes-trading-control-plane-"
    ) as temporary:
        db_path = Path(temporary) / "kanban.db"
        conn = kb.connect(db_path=db_path)
        try:
            inbound = {str(item["thread_id"]): item["profile"] for item in policy.inbound_routes()}
            checks["INBOUND_ROUTING"] = all(inbound.get(route.thread_id) == route.profile for route in policy.routes)
            fake = _FakeTransport()
            outbound_ok = True
            identity_ok = True
            dedupe_ok = True
            destinations: set[str] = set()
            desk_tasks: list[str] = []

            def create_and_deliver(route: Any, *, summary: str) -> tuple[str, dict[str, Any]]:
                nonlocal outbound_ok, identity_ok, dedupe_ok
                correlation_id = f"corr-{route.lane}"
                task_id = kb.create_task(
                    conn,
                    title=f"synthetic {route.lane}",
                    assignee=route.profile,
                    board=BOARD,
                    idempotency_key=correlation_id,
                )
                desk_tasks.append(task_id)
                claimed = kb.claim_task(conn, task_id, claimer=f"dry-run-{route.lane}")
                if claimed is None or claimed.current_run_id is None:
                    raise RuntimeError(f"could not claim dry-run task for {route.lane}")
                run_id = int(claimed.current_run_id)
                # Start every task outside its destination so the update path,
                # not a pre-arranged row, proves the specialist route.
                origin_thread = "11" if route.thread_id == "10" else "10"
                kb.add_notify_sub(
                    conn,
                    task_id=task_id,
                    platform="telegram",
                    chat_id="fake-chat",
                    thread_id=origin_thread,
                )
                routed = sync_task_subscription(
                    conn,
                    {
                        "id": task_id,
                        "assignee": route.profile,
                        "lane": route.lane,
                        "current_run_id": run_id,
                        "correlation_id": correlation_id,
                    },
                    policy,
                )
                row = conn.execute(
                    "SELECT * FROM kanban_notify_subs WHERE task_id = ?",
                    (task_id,),
                ).fetchone()
                if row is None:
                    outbound_ok = identity_ok = dedupe_ok = False
                    return task_id, {}
                sub = dict(row)
                identity = json.loads(sub["delivery_metadata"])
                destinations.add(str(sub["thread_id"]))
                outbound_ok = outbound_ok and (
                    routed.get("action") == "routed"
                    and str(sub["thread_id"]) == route.thread_id
                )
                identity_ok = identity_ok and (
                    identity.get("task_id") == task_id
                    and identity.get("run_id") == run_id
                    and identity.get("correlation_id") == correlation_id
                    and str(identity.get("destination_thread_id")) == route.thread_id
                )

                if not kb.complete_task(
                    conn,
                    task_id,
                    summary=summary,
                    expected_run_id=run_id,
                ):
                    raise RuntimeError(f"could not complete dry-run task for {route.lane}")
                token, old_cursor, claimed_cursor, events = kb.lease_notify_events_for_sub(
                    conn,
                    task_id=task_id,
                    platform="telegram",
                    chat_id="fake-chat",
                    thread_id=route.thread_id,
                    kinds=("completed",),
                    lease_seconds=30,
                )
                cursor_during_lease = conn.execute(
                    "SELECT last_event_id FROM kanban_notify_subs "
                    "WHERE task_id = ? AND platform = 'telegram' "
                    "AND chat_id = 'fake-chat' AND thread_id = ?",
                    (task_id, route.thread_id),
                ).fetchone()[0]
                if token is None or len(events) != 1:
                    dedupe_ok = False
                    return task_id, sub
                event = events[0]
                event_dict = {
                    "id": int(event.id),
                    "task_id": event.task_id,
                    "run_id": event.run_id,
                    "kind": event.kind,
                    "payload": event.payload,
                    "created_at": event.created_at,
                }
                fake.deliver(event_dict, sub)
                acked = kb.ack_notify_event_lease(
                    conn,
                    task_id=task_id,
                    platform="telegram",
                    chat_id="fake-chat",
                    thread_id=route.thread_id,
                    claim_token=token,
                    new_cursor=claimed_cursor,
                )
                stale_ack = kb.ack_notify_event_lease(
                    conn,
                    task_id=task_id,
                    platform="telegram",
                    chat_id="fake-chat",
                    thread_id=route.thread_id,
                    claim_token=token,
                    new_cursor=claimed_cursor,
                )
                token_again, ack_cursor, next_cursor, replay = kb.lease_notify_events_for_sub(
                    conn,
                    task_id=task_id,
                    platform="telegram",
                    chat_id="fake-chat",
                    thread_id=route.thread_id,
                    kinds=("completed",),
                )
                dedupe_ok = dedupe_ok and (
                    int(cursor_during_lease) == old_cursor
                    and acked
                    and not stale_ack
                    and token_again is None
                    and not replay
                    and ack_cursor == claimed_cursor == next_cursor
                )
                identity_ok = identity_ok and (
                    event.task_id == task_id and event.run_id == run_id
                )
                return task_id, sub

            # Specialist desks produce detailed fake completions.  The
            # executive route is handled separately below as a summary-only
            # delivery, while remaining one of the twelve desk tasks.
            executive_route = next(route for route in policy.routes if route.executive)
            for route in policy.routes:
                if route is executive_route:
                    continue
                create_and_deliver(route, summary=f"synthetic detail for {route.lane}")

            # A non-executive orchestrator result must lose its origin-QG
            # subscription and can therefore never reach the fake transport.
            detail_id = kb.create_task(conn, title="non-executive detail", assignee="orchestrator", board=BOARD)
            kb.add_notify_sub(conn, task_id=detail_id, platform="telegram", chat_id="fake-chat", thread_id="10")
            detail = sync_task_subscription(conn, {"id": detail_id, "assignee": "orchestrator"}, policy)

            summary_id, summary_sub = create_and_deliver(
                executive_route,
                summary="synthetic executive summary only",
            )
            summary_event = next(
                sent for sent in fake.sent if sent["event"]["task_id"] == summary_id
            )
            checks["OUTBOUND_ROUTING"] = outbound_ok and len(destinations) == len(policy.routes)
            checks["EVENT_IDENTITY"] = identity_ok and len(desk_tasks) == len(policy.routes)
            checks["QG_SUMMARY_ONLY"] = (
                detail.get("action") == "executive_only_skipped"
                and conn.execute("SELECT COUNT(*) FROM kanban_notify_subs WHERE task_id = ?", (detail_id,)).fetchone()[0] == 0
                and str(summary_sub.get("thread_id")) == "10"
                and summary_event["event"]["payload"]["summary"] == "synthetic executive summary only"
                and sum(
                    1
                    for sent in fake.sent
                    if str(sent["metadata"].get("destination_thread_id")) == "10"
                ) == 1
            )

            try:
                policy.validate_profile("massa-tester")
                massa_blocked = False
            except ValueError:
                massa_blocked = True
            checks["MASSA_TO_TRADING_LEAK"] = massa_blocked

            loops_blocked = all(
                not fake.inbound({"routing_origin": "kanban", **sent["metadata"]})
                for sent in fake.sent
            )
            checks["DEDUP_AND_LOOP"] = (
                dedupe_ok and loops_blocked and len(fake.sent) == len(policy.routes)
            )
            checks["NETWORK_ISOLATION"] = not network_attempts
        finally:
            conn.close()

    return {
        "ok": all(checks.values()),
        **{name: "PASS" if passed else "FAIL" for name, passed in checks.items()},
        "desk_tasks": len(desk_tasks),
        "fake_deliveries": len(fake.sent),
        "network_connections": len(network_attempts),
    }


def _control_jobs() -> list[dict[str, Any]]:
    from cron.jobs import list_jobs

    return [job for job in list_jobs(include_disabled=True) if _is_control_job(job)]


def stop_control_plane() -> dict[str, Any]:
    changed: list[str] = []
    for job in _control_jobs():
        if _disable_job(job, "stopped by trading-control-plane CLI"):
            changed.append(str(job["id"]))
    return {"ok": bool(_control_jobs()), "stopped": changed}


def start_control_plane() -> dict[str, Any]:
    from cron.jobs import _jobs_lock, resume_job

    target_home = get_hermes_home()
    lock_path = target_home / "run" / "trading-control-plane.pulse.lock"
    with pulse_lock(lock_path), _jobs_lock():
        verification = verify_installation(require_running=False)
        if not verification["ok"]:
            return {
                "ok": False,
                "error": "installation verification failed; run migrate/doctor",
                "failures": verification["failures"],
            }
        target_id = str(verification["target_job_id"])
        target = next(
            job for job in _control_jobs() if str(job.get("id")) == target_id
        )
        resumed = resume_job(target_id) if not _job_enabled(target) else target
        final = verify_installation()
        if resumed is None or not final["ok"]:
            return {
                "ok": False,
                "error": "control-plane start failed post-activation verification",
                "failures": final["failures"],
            }
        return {"ok": True, "started": target_id}


def build_parser(subparsers: Any) -> argparse.ArgumentParser:
    parser = subparsers.add_parser(
        "trading-control-plane",
        help="Operate and migrate Arbor Trading Control Plane v2",
    )
    commands = parser.add_subparsers(dest="trading_control_plane_command")
    for name, help_text in (
        ("status", "Show control-plane, Kanban, and projection status"),
        ("doctor", "Check installation and safety invariants"),
        ("check", "Alias for doctor"),
        ("start", "Enable the single scheduled control-plane pulse"),
        ("stop", "Pause every control-plane pulse"),
        ("restart", "Pause then enable the canonical pulse"),
        ("routing-test", "Verify both directions from the shared route policy"),
        ("state-rebuild", "Rebuild the disposable cockpit from Kanban facts"),
        ("migration-verify", "Verify migration without changing state"),
        ("e2e-dry-run", "Run the hermetic multi-desk fake-transport proof"),
        ("pulse", "Run one locked, bounded synchronization pulse"),
    ):
        commands.add_parser(name, help=help_text)
    migrate = commands.add_parser("migrate", help="Install or roll back the idempotent v2 migration")
    migrate.add_argument("--rollback", action="store_true", help="Restore the pre-migration snapshots")
    migrate.add_argument("--schedule", default=DEFAULT_SCHEDULE, help=f"Pulse schedule (default: {DEFAULT_SCHEDULE})")
    parser.set_defaults(func=trading_control_plane_command)
    return parser


def _emit(value: Mapping[str, Any]) -> None:
    print(_json_dump(value), end="")


def trading_control_plane_command(args: argparse.Namespace) -> int:
    command = getattr(args, "trading_control_plane_command", None) or "status"
    try:
        if command == "status":
            result = status_report()
        elif command in {"doctor", "check"}:
            result = doctor_report()
        elif command == "start":
            result = start_control_plane()
        elif command == "stop":
            result = stop_control_plane()
        elif command == "restart":
            stop_control_plane()
            result = start_control_plane()
        elif command == "routing-test":
            result = routing_test_report()
        elif command == "state-rebuild":
            projection = rebuild_state()
            result = {"ok": True, "revision": projection.get("revision"), "tasks": len(projection.get("tasks", {}))}
        elif command == "migrate":
            result = rollback_installation() if getattr(args, "rollback", False) else migrate_installation(schedule=args.schedule)
        elif command == "migration-verify":
            result = verify_installation()
        elif command == "e2e-dry-run":
            result = e2e_dry_run()
        elif command == "pulse":
            pulse = run_pulse()
            result = {
                "ok": True,
                "board": pulse.get("board"),
                "revision": pulse.get("revision"),
                "subscriptions": pulse.get("subscriptions", []),
                "recovery_plan": pulse.get("recovery_plan", []),
            }
        else:
            result = {"ok": False, "error": f"unknown command: {command}"}
    except PulseAlreadyRunning as exc:
        result = {"ok": False, "skipped": True, "error": str(exc)}
    except Exception as exc:  # CLI boundary: concise and non-secret
        result = {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
    _emit(result)
    return 0 if result.get("ok", True) else 1


__all__ = [
    "CONTROL_FLAGS",
    "CONTROL_JOB_NAME",
    "LEGACY_PULSE_JOB_ID",
    "LEGACY_WATCHDOG_JOB_ID",
    "REPLACED_JOB_ID",
    "PulseAlreadyRunning",
    "build_parser",
    "doctor_report",
    "e2e_dry_run",
    "migrate_installation",
    "pulse_lock",
    "rollback_installation",
    "routing_test_report",
    "run_pulse",
    "start_control_plane",
    "status_report",
    "stop_control_plane",
    "trading_control_plane_command",
    "verify_installation",
]
