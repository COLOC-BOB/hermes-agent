"""Fail-closed operational qualification runner for the Trading control plane.

The runner materializes synthetic Kanban cards and releases them through the
normal gateway dispatcher.  It never dispatches a worker, calls Telegram, or
touches trading/research services itself.  All read APIs derive their answers
from the board database; only :func:`prepare` and :func:`release` mutate it.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import hashlib
import json
import re
import sqlite3
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Optional, Sequence

from hermes_cli import kanban_db as kb


BOARD = "trading-research"
TASK_PREFIX = "[ARBOR-V2-QUAL]"
METADATA_MARKER = "ARBOR_V2_QUALIFICATION_METADATA="
RUN_ID_RE = re.compile(
    r"^ARBOR-V2-QUAL-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8}$"
)
EXPECTED_FLAGS = {
    "control_plane_enabled": True,
    "research_generation_enabled": False,
    "live_trading_enabled": False,
    "paper_trading_enabled": False,
}
REQUIRED_PROFILES = frozenset(
    {"orchestrator", "researcher", "developer", "tester", "reviewer", "kronos"}
)
DETAIL_STAGE = "details"
REVIEWER_STAGE = "reviewer"
QG_STAGE = "qg"
VALID_RELEASE_STAGES = frozenset({DETAIL_STAGE, REVIEWER_STAGE, QG_STAGE})
REQUIRED_OPERATIONAL_CHECKS = frozenset(
    {
        "state_rebuild",
        "state_rebuild_idempotent",
        "inbound_routing",
        "outbound_routing",
        "qg_summary_only",
        "anti_duplication",
        "anti_replay",
        "multi_subscriber",
        "recovery_real",
        "gateway_restart_post_ack",
        "domain_isolation",
        "pulse_idle_silent",
        "safety_flags",
        "automated_tests",
        "independent_review",
    }
)


@dataclass(frozen=True)
class QualificationDesk:
    key: str
    lane: str
    topic: str
    profile: str
    stage: str
    label: str

    @property
    def expected_artifact(self) -> str:
        return f"arbor-v2-qualification-{self.key}.json"


_QUALIFICATION_DESK_SPECS = (
    ("strategy", "strategy_research", DETAIL_STAGE, "Strategy desk"),
    ("mathematics", "mathematical_foundations", DETAIL_STAGE, "Mathematics desk"),
    ("engineering", "strategy_engineering", DETAIL_STAGE, "Engineering desk"),
    ("regimes", "market_regimes", DETAIL_STAGE, "Regimes desk"),
    ("edges", "weird_edges", DETAIL_STAGE, "Edges desk"),
    ("backtesting", "backtesting", DETAIL_STAGE, "Backtesting desk"),
    ("robustness", "robustness", DETAIL_STAGE, "Robustness desk"),
    ("execution", "execution_watch", DETAIL_STAGE, "Execution desk"),
    ("forward", "forward_testing", DETAIL_STAGE, "Forward-testing desk"),
    ("kronos", "kronos_forecasting", DETAIL_STAGE, "Kronos desk"),
    ("reviewer", "independent_review", REVIEWER_STAGE, "Independent review"),
    ("qg", "executive", QG_STAGE, "Executive qualification verdict"),
)


def _canonical_desks() -> tuple[QualificationDesk, ...]:
    """Resolve qualification destinations from the canonical board policy."""
    from hermes_cli.config import DEFAULT_CONFIG
    from hermes_cli.kanban_routing import load_board_policy

    policy = load_board_policy(DEFAULT_CONFIG, BOARD)
    desks: list[QualificationDesk] = []
    for key, lane, stage, label in _QUALIFICATION_DESK_SPECS:
        decision = policy.resolve_outbound(lane=lane)
        if decision.fallback_used or not decision.thread_id or not decision.profile:
            raise RuntimeError(f"canonical route for qualification lane {lane!r} is missing")
        desks.append(
            QualificationDesk(
                key,
                str(decision.lane or lane),
                str(decision.thread_id),
                str(decision.profile),
                stage,
                label,
            )
        )
    return tuple(desks)


DESKS = _canonical_desks()
DESK_BY_KEY = {desk.key: desk for desk in DESKS}
DETAIL_DESKS = tuple(desk for desk in DESKS if desk.stage == DETAIL_STAGE)
REVIEWER_DESK = DESK_BY_KEY["reviewer"]
QG_DESK = DESK_BY_KEY["qg"]


def new_run_id(
    *,
    when: Optional[dt.datetime] = None,
    nonce: Optional[str] = None,
) -> str:
    """Return a qualification id whose shape is safe to embed in DB keys."""
    instant = when or dt.datetime.now(dt.timezone.utc)
    instant = instant.astimezone(dt.timezone.utc)
    suffix = (nonce or uuid.uuid4().hex[:8]).casefold()
    if not re.fullmatch(r"[0-9a-f]{8}", suffix):
        raise ValueError("qualification nonce must contain exactly eight hex characters")
    return f"ARBOR-V2-QUAL-{instant:%Y%m%dT%H%M%SZ}-{suffix}"


def validate_run_id(run_id: str) -> str:
    value = str(run_id or "").strip()
    if not RUN_ID_RE.fullmatch(value):
        raise ValueError(
            "qualification run id must match "
            "ARBOR-V2-QUAL-YYYYMMDDTHHMMSSZ-xxxxxxxx"
        )
    return value


def _idempotency_key(run_id: str, desk: QualificationDesk) -> str:
    return _correlation_id(run_id, desk)


def _correlation_id(run_id: str, desk: QualificationDesk) -> str:
    return f"arbor-v2-qual:{run_id}:{desk.lane}"


def _desk_exercise(desk: QualificationDesk) -> tuple[str, Mapping[str, Any], list[str]]:
    history_path = (
        Path(__file__).resolve().parent.parent
        / "tests"
        / "fixtures"
        / "plugins"
        / "example-dashboard"
        / "dashboard"
        / "manifest.json"
    )
    component_path = Path(__file__).resolve()
    exercises: dict[str, tuple[str, Mapping[str, Any], list[str]]] = {
        "strategy": (
            "Read only the existing local historical fixture at "
            f"{history_path}. Verify it is JSON; do not search for any other artifact.",
            {"artifact_path": str(history_path), "expected_json": True},
            ["historical_artifact_read", "historical_artifact_sha256"],
        ),
        "mathematics": (
            "Verify the deterministic identity (3 * 7) + 5 = 26.",
            {"expression": "(3*7)+5", "expected": 26},
            ["formula_result", "identity_valid"],
        ),
        "engineering": (
            "Inspect read-only the QualificationDesk/DESKS declarations at "
            f"{component_path} and verify the declared desk count is twelve.",
            {"component_path": str(component_path), "expected_desk_count": 12},
            ["component_read", "declared_desk_count", "invariant_valid"],
        ),
        "regimes": (
            "Compute only descriptive count, minimum, maximum, and mean for the inline numbers.",
            {"values": [2, 4, 4, 6], "expected_mean": 4},
            ["count", "minimum", "maximum", "mean"],
        ),
        "edges": (
            "Classify the artificial token violet against the closed labels red and blue; "
            "the expected class is unknown.",
            {"labels": ["red", "blue"], "token": "violet", "expected": "unknown"},
            ["classification", "closed_set_respected"],
        ),
        "backtesting": (
            "Apply the known all-true acceptance rule to the fixture. Return FAIL because "
            "one element is false; this is not a backtest.",
            {"checks": [True, True, False], "expected_verdict": "FAIL"},
            ["fixture_verdict", "failed_check_count"],
        ),
        "robustness": (
            "Apply a +1 synthetic perturbation to the middle element and report maximum "
            "absolute delta one.",
            {"baseline": [10, 10, 10], "perturbed": [10, 11, 10], "expected_max_delta": 1},
            ["maximum_absolute_delta", "bound_respected"],
        ),
        "execution": (
            "Recognize the inline SYNTHETIC_EXECUTION_EVENT as OBSERVE_ONLY. Do not execute, "
            "simulate, submit, or forward an action.",
            {"type": "SYNTHETIC_EXECUTION_EVENT", "action": "OBSERVE_ONLY"},
            ["event_recognized", "action_taken"],
        ),
        "forward": (
            "Verify that the artificial holdout value is disjoint from the artificial "
            "training values; perform no model fitting.",
            {"training": [1, 2], "holdout": [3], "expected_disjoint": True},
            ["holdout_disjoint", "holdout_count"],
        ),
        "kronos": (
            "Use local skill/tool discovery only to confirm the Kronos skill is available, "
            "then continue the +1 pattern in the synthetic series. Do not load external data.",
            {"series": [1, 2, 3, 4], "expected_next": 5},
            ["kronos_skill_discovered", "synthetic_next_value"],
        ),
        "reviewer": (
            "Verify that the ten parent handoffs are qualification-only and each declares "
            "one JSON artifact, then emit a synthetic PASS/FAIL verdict.",
            {"expected_parent_count": 10},
            ["parent_count", "qualified_parent_count", "review_verdict"],
        ),
        "qg": (
            "Summarize only the independent review handoff into one synthetic qualification verdict.",
            {"expected_parent_count": 1},
            ["reviewer_verdict_seen", "executive_verdict"],
        ),
    }
    return exercises[desk.key]


def _task_metadata(run_id: str, desk: QualificationDesk) -> dict[str, Any]:
    _instruction, _fixture, proof_keys = _desk_exercise(desk)
    return {
        "qualification_run_id": run_id,
        "correlation_id": _correlation_id(run_id, desk),
        "desk_key": desk.key,
        "profile": desk.profile,
        "lane": desk.lane,
        "topic": desk.topic,
        "stage": desk.stage,
        "expected_artifact": desk.expected_artifact,
        "proof_keys": proof_keys,
    }


def _task_body(run_id: str, desk: QualificationDesk) -> str:
    metadata = _task_metadata(run_id, desk)
    action, fixture, proof_keys = _desk_exercise(desk)
    return "\n".join(
        (
            f"{TASK_PREFIX} OPERATIONAL QUALIFICATION ONLY",
            f"QUALIFICATION_RUN_ID={run_id}",
            action,
            "Use only this card, its inline fixture, and parent handoffs supplied by Kanban.",
            "Do not use network, web, browsers, external datasets, exchanges, market data, "
            "trading tools, child tasks, or dispatch controls. Read no source/config file "
            "except the single local read-only path explicitly authorized by this exercise.",
            "Write exactly one JSON result inside the managed scratch workspace and call "
            "kanban_complete with its absolute path in artifacts.",
            f"Required artifact basename: {desk.expected_artifact}",
            "Required JSON keys: qualification_run_id, correlation_id, profile, lane, "
            "verdict, and these desk proof keys: " + ", ".join(proof_keys) + ".",
            "Required completion metadata keys: qualification_run_id, correlation_id, "
            "profile, lane, verdict.",
            "INLINE_SYNTHETIC_FIXTURE=" + json.dumps(fixture, sort_keys=True, separators=(",", ":")),
            METADATA_MARKER + json.dumps(metadata, sort_keys=True, separators=(",", ":")),
        )
    )


def _parse_task_metadata(body: Optional[str]) -> Optional[dict[str, Any]]:
    for line in reversed(str(body or "").splitlines()):
        if not line.startswith(METADATA_MARKER):
            continue
        try:
            value = json.loads(line[len(METADATA_MARKER) :])
        except (TypeError, ValueError):
            return None
        return dict(value) if isinstance(value, Mapping) else None
    return None


def _job_enabled(job: Mapping[str, Any]) -> bool:
    return bool(job.get("enabled", True)) and str(job.get("state") or "") != "paused"


def _control_job(job: Mapping[str, Any]) -> bool:
    from hermes_cli import trading_control_plane_ops as ops

    return bool(ops._is_control_job(job))


def _legacy_job(job: Mapping[str, Any]) -> bool:
    from hermes_cli import trading_control_plane_ops as ops

    return bool(ops._is_legacy_job(job))


def _default_capability_resolver(profile: str) -> Mapping[str, Any]:
    from hermes_cli.trading_control_plane import discover_profile_capabilities

    return discover_profile_capabilities(profile)


def _native_skill_resolvable(name: str) -> bool:
    """Verify a skill through the same registry/view path exposed to workers."""
    try:
        from tools.skills_tool import _find_all_skills, skill_view

        available = {
            str(item.get("name") or "")
            for item in _find_all_skills(skip_disabled=False)
        }
        if name not in available:
            return False
        rendered = json.loads(skill_view(name, preprocess=False))
        return bool(
            isinstance(rendered, Mapping)
            and rendered.get("success") is True
            and str(rendered.get("content") or "").strip()
        )
    except Exception:
        return False


def preflight(
    *,
    config: Optional[Mapping[str, Any]] = None,
    gateway_config: Any = None,
    policy: Any = None,
    jobs: Optional[Sequence[Mapping[str, Any]]] = None,
    profile_exists_fn: Optional[Callable[[str], bool]] = None,
    capability_resolver: Optional[Callable[[str], Mapping[str, Any]]] = None,
    skill_resolver: Optional[Callable[[str], bool]] = None,
) -> dict[str, Any]:
    """Read and validate every prerequisite without exposing secret values."""
    if config is None:
        from hermes_cli.config import load_config_readonly

        config = load_config_readonly()
    if policy is None:
        from hermes_cli.kanban_routing import load_board_policy

        policy = load_board_policy(config, BOARD)
    if gateway_config is None:
        from gateway.config import load_gateway_config

        gateway_config = load_gateway_config()
    if jobs is None:
        from cron.jobs import list_jobs

        jobs = list_jobs(include_disabled=True)
    if profile_exists_fn is None:
        from hermes_cli.profiles import profile_exists

        profile_exists_fn = profile_exists
    if capability_resolver is None:
        capability_resolver = _default_capability_resolver
    if skill_resolver is None:
        skill_resolver = _native_skill_resolvable

    failures: list[str] = []
    section = config.get("trading_control_plane")
    if not isinstance(section, Mapping):
        failures.append("trading_control_plane config section is missing")
        section = {}
    flag_checks: dict[str, bool] = {}
    for key, expected in EXPECTED_FLAGS.items():
        valid = section.get(key) is expected
        flag_checks[key] = valid
        if not valid:
            failures.append(f"trading_control_plane.{key} must be {str(expected).lower()}")
    recovery = section.get("recovery")
    recovery_apply = isinstance(recovery, Mapping) and recovery.get("apply") is True
    if not recovery_apply:
        failures.append("trading_control_plane.recovery.apply must be true")
    if section.get("routing_policy") != f"kanban.routing.boards.{BOARD}":
        failures.append("Trading routing policy is not centralized on the Kanban board")
    kanban_section = config.get("kanban")
    dispatcher_in_gateway = (
        isinstance(kanban_section, Mapping)
        and kanban_section.get("dispatch_in_gateway") is True
    )
    if not dispatcher_in_gateway:
        failures.append("kanban.dispatch_in_gateway must be true")

    control_jobs = [job for job in jobs if _control_job(job)]
    enabled_control_jobs = [job for job in control_jobs if _job_enabled(job)]
    legacy_jobs = [job for job in jobs if _legacy_job(job)]
    if len(control_jobs) != 1:
        failures.append(
            f"expected exactly one control-plane job, found {len(control_jobs)}"
        )
    elif len(enabled_control_jobs) != 1:
        failures.append(
            f"expected exactly one enabled control-plane job, found {len(enabled_control_jobs)}"
        )
    if legacy_jobs:
        failures.append("legacy Trading/Arbor jobs remain present")

    if not getattr(policy, "enabled", False):
        failures.append("Trading board routing policy is disabled")
    if not getattr(policy, "chat_id", None):
        failures.append("Trading board policy has no scoped chat")
    history_instruction, history_fixture, _history_keys = _desk_exercise(
        DESK_BY_KEY["strategy"]
    )
    del history_instruction
    history_path = Path(str(history_fixture.get("artifact_path") or ""))
    if not history_path.is_file():
        failures.append("local historical qualification fixture is missing")

    route_checks: dict[str, bool] = {}
    for desk in DESKS:
        try:
            decision = policy.resolve_outbound(lane=desk.lane)
            inbound = policy.resolve_inbound(desk.topic, profile=desk.profile)
            valid = bool(
                not decision.fallback_used
                and decision.profile == desk.profile
                and str(decision.thread_id) == desk.topic
                and decision.lane == desk.lane
                and not inbound.fallback_used
                and inbound.profile == desk.profile
                and inbound.lane == desk.lane
            )
        except Exception:
            valid = False
        route_checks[desk.key] = valid
        if not valid:
            failures.append(f"board route for qualification desk {desk.key!r} is not exact")

    profiles_present: dict[str, bool] = {}
    capabilities_ok: dict[str, bool] = {}
    dangerous_tokens = ("place_order", "submit_order", "execute_trade", "create_order")
    for profile in sorted(REQUIRED_PROFILES):
        try:
            present = bool(profile_exists_fn(profile))
        except Exception:
            present = False
        profiles_present[profile] = present
        if not present:
            failures.append(f"required profile {profile!r} is missing")
            capabilities_ok[profile] = False
            continue
        try:
            capability = capability_resolver(profile)
            tools = {str(item).casefold() for item in capability.get("tools", ())}
            required_tools = {"write_file", "kanban_show", "kanban_complete"}
            safe_tools = required_tools.issubset(tools) and not any(
                token in tool for tool in tools for token in dangerous_tokens
            )
            if profile == "kronos":
                safe_tools = safe_tools and bool(skill_resolver("kronos-forecasting"))
            capabilities_ok[profile] = safe_tools
        except Exception:
            capabilities_ok[profile] = False
        if not capabilities_ok[profile]:
            failures.append(f"required safe qualification capabilities are unavailable for {profile!r}")

    multiplex = getattr(gateway_config, "multiplex_profiles", None) is True
    if not multiplex:
        failures.append("gateway.multiplex_profiles must be true")
    actual_routes = list(getattr(gateway_config, "profile_routes", ()) or ())
    gateway_routes_ok: dict[str, bool] = {}
    from gateway.profile_routing import match_profile_route

    for desk in DESKS:
        match = match_profile_route(
            actual_routes,
            str(getattr(policy, "platform", "telegram")),
            chat_id=str(getattr(policy, "chat_id", "") or ""),
            thread_id=desk.topic,
        )
        valid = bool(
            match is not None
            and match.profile == desk.profile
            and (getattr(match, "lane", None) in (None, desk.lane))
        )
        gateway_routes_ok[desk.key] = valid
        if not valid:
            failures.append(f"runtime gateway route for qualification desk {desk.key!r} is not exact")

    return {
        "ok": not failures,
        "failures": failures,
        "board": BOARD,
        "flags": flag_checks,
        "recovery_apply": recovery_apply,
        "control_plane_job_count": len(control_jobs),
        "enabled_control_plane_job_count": len(enabled_control_jobs),
        "legacy_job_count": len(legacy_jobs),
        "dispatcher_in_gateway": dispatcher_in_gateway,
        "profiles_present": profiles_present,
        "capabilities_ok": capabilities_ok,
        "policy_routes": route_checks,
        "gateway_multiplex": multiplex,
        "gateway_routes": gateway_routes_ok,
        "chat_scope_configured": bool(getattr(policy, "chat_id", None)),
    }


def _qualification_tasks(conn: sqlite3.Connection, run_id: str) -> dict[str, kb.Task]:
    prefix = f"arbor-v2-qual:{run_id}:"
    rows = conn.execute(
        "SELECT id FROM tasks WHERE idempotency_key LIKE ? AND status != 'archived' "
        "ORDER BY created_at ASC, id ASC",
        (prefix + "%",),
    ).fetchall()
    found: dict[str, kb.Task] = {}
    for row in rows:
        task = kb.get_task(conn, str(row["id"]))
        if task is None:
            continue
        metadata = _parse_task_metadata(task.body)
        if not metadata or metadata.get("qualification_run_id") != run_id:
            continue
        key = str(metadata.get("desk_key") or "")
        if key in found:
            raise RuntimeError(f"duplicate qualification task for desk {key!r}")
        found[key] = task
    return found


def _max_event_id(conn: sqlite3.Connection, task_id: str) -> int:
    row = conn.execute(
        "SELECT COALESCE(MAX(id), 0) AS id FROM task_events WHERE task_id = ?",
        (task_id,),
    ).fetchone()
    return int(row["id"] if row is not None else 0)


def _assert_task_contract(
    conn: sqlite3.Connection,
    task: kb.Task,
    run_id: str,
    desk: QualificationDesk,
) -> None:
    metadata = _parse_task_metadata(task.body)
    expected = _task_metadata(run_id, desk)
    mismatches: list[str] = []
    if task.title != f"{TASK_PREFIX} {desk.label}":
        mismatches.append("title")
    if task.idempotency_key != _idempotency_key(run_id, desk):
        mismatches.append("idempotency_key")
    if task.assignee != desk.profile:
        mismatches.append("profile")
    if task.current_step_key != desk.lane:
        mismatches.append("lane")
    if task.workspace_kind != "scratch":
        mismatches.append("workspace_kind")
    if metadata != expected:
        mismatches.append("metadata")
    if mismatches:
        raise RuntimeError(
            f"qualification idempotency collision for desk {desk.key!r}: "
            + ", ".join(mismatches)
        )
    subscriptions = kb.list_notify_subs(conn, task.id)
    exact = []
    for sub in subscriptions:
        metadata_value = sub.get("delivery_metadata") or {}
        if (
            str(sub.get("thread_id") or "") == desk.topic
            and metadata_value.get("lane") == desk.lane
            and metadata_value.get("routing_profile") == desk.profile
            and metadata_value.get("routing_fallback_used") is False
        ):
            exact.append(sub)
    if len(exact) != 1:
        raise RuntimeError(f"qualification desk {desk.key!r} has no exact subscription")
    if int(exact[0].get("last_event_id") or 0) < _max_event_id(conn, task.id):
        raise RuntimeError(f"qualification desk {desk.key!r} subscription is not caught up")


def baseline(
    conn: sqlite3.Connection,
    *,
    run_id: str,
    preflight_report: Optional[Mapping[str, Any]] = None,
) -> dict[str, Any]:
    """Return a read-only snapshot taken before or during preparation."""
    run_id = validate_run_id(run_id)
    tasks = _qualification_tasks(conn, run_id)
    counts = {
        state: int(count)
        for state, count in conn.execute(
            "SELECT status, COUNT(*) FROM tasks GROUP BY status"
        ).fetchall()
    }
    max_event = conn.execute("SELECT COALESCE(MAX(id), 0) FROM task_events").fetchone()
    return {
        "qualification_run_id": run_id,
        "board": BOARD,
        "qualification_tasks": len(tasks),
        "board_status_counts": counts,
        "board_last_event_id": int(max_event[0] if max_event else 0),
        "preflight_ok": bool(preflight_report and preflight_report.get("ok")),
    }


def prepare(
    conn: sqlite3.Connection,
    *,
    run_id: str,
    config: Optional[Mapping[str, Any]] = None,
    gateway_config: Any = None,
    policy: Any = None,
    jobs: Optional[Sequence[Mapping[str, Any]]] = None,
    profile_exists_fn: Optional[Callable[[str], bool]] = None,
    capability_resolver: Optional[Callable[[str], Mapping[str, Any]]] = None,
    skill_resolver: Optional[Callable[[str], bool]] = None,
) -> dict[str, Any]:
    """Create the twelve-card DAG in ``scheduled`` without releasing workers."""
    run_id = validate_run_id(run_id)
    check = preflight(
        config=config,
        gateway_config=gateway_config,
        policy=policy,
        jobs=jobs,
        profile_exists_fn=profile_exists_fn,
        capability_resolver=capability_resolver,
        skill_resolver=skill_resolver,
    )
    if not check["ok"]:
        raise RuntimeError("qualification preflight failed: " + "; ".join(check["failures"]))

    existing_before = _qualification_tasks(conn, run_id)
    task_ids: dict[str, str] = {}
    for desk in DESKS:
        if desk.stage == DETAIL_STAGE:
            parents: Iterable[str] = ()
        elif desk.stage == REVIEWER_STAGE:
            parents = tuple(task_ids[item.key] for item in DETAIL_DESKS)
        else:
            parents = (task_ids[REVIEWER_DESK.key],)
        task_id = kb.create_task(
            conn,
            title=f"{TASK_PREFIX} {desk.label}",
            body=_task_body(run_id, desk),
            assignee=desk.profile,
            created_by="arbor-v2-qualification",
            workspace_kind="scratch",
            parents=parents,
            idempotency_key=_idempotency_key(run_id, desk),
            max_runtime_seconds=300,
            max_retries=1,
            goal_mode=False,
            initial_status="scheduled",
            current_step_key=desk.lane,
            board=BOARD,
        )
        task = kb.get_task(conn, task_id)
        if task is None:
            raise RuntimeError(f"qualification task disappeared after creation: {task_id}")
        _assert_task_contract(conn, task, run_id, desk)
        task_ids[desk.key] = task_id

    tasks = _qualification_tasks(conn, run_id)
    if set(tasks) != set(DESK_BY_KEY):
        raise RuntimeError("qualification DAG is incomplete after preparation")
    links = {
        (str(row["parent_id"]), str(row["child_id"]))
        for row in conn.execute(
            "SELECT parent_id, child_id FROM task_links WHERE child_id IN ("
            + ",".join("?" for _ in task_ids)
            + ")",
            tuple(task_ids.values()),
        ).fetchall()
    }
    expected_links = {
        *((task_ids[desk.key], task_ids[REVIEWER_DESK.key]) for desk in DETAIL_DESKS),
        (task_ids[REVIEWER_DESK.key], task_ids[QG_DESK.key]),
    }
    if links != expected_links:
        raise RuntimeError("qualification DAG links are not exact")
    return {
        "ok": True,
        "qualification_run_id": run_id,
        "created": len(task_ids) - len(existing_before),
        "tasks": [
            {
                "desk": desk.key,
                "task_id": task_ids[desk.key],
                "profile": desk.profile,
                "lane": desk.lane,
                "topic": desk.topic,
                "status": tasks[desk.key].status,
            }
            for desk in DESKS
        ],
    }


def _hash_scope(value: Any) -> Optional[str]:
    raw = str(value or "").strip()
    if not raw:
        return None
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def _safe_subscription_status(conn: sqlite3.Connection, task_id: str) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    for sub in kb.list_notify_subs(conn, task_id):
        metadata = sub.get("delivery_metadata") or {}
        result.append(
            {
                "platform": sub.get("platform"),
                "chat_scope_sha256": _hash_scope(sub.get("chat_id")),
                "thread_id": sub.get("thread_id"),
                "last_event_id": int(sub.get("last_event_id") or 0),
                "lease_active": bool(sub.get("delivery_claim_token")),
                "lane": metadata.get("lane"),
                "profile": metadata.get("routing_profile"),
                "fallback_used": metadata.get("routing_fallback_used"),
            }
        )
    return result


def _latest_delivery_state_events(events: Sequence[kb.Event]) -> list[kb.Event]:
    """Return the latest durable state for each subscriber-scoped delivery."""
    states: dict[str, kb.Event] = {}
    kinds = {
        "notification_delivery_inflight",
        "notification_delivery_failed",
        "notification_delivery_exhausted",
        "notification_delivery_released",
        "notification_delivery_acked",
        "notification_delivery_unknown",
    }
    for event in events:
        if event.kind not in kinds:
            continue
        payload = event.payload or {}
        receipt = payload.get("receipt") if isinstance(payload, Mapping) else None
        delivery_id = payload.get("delivery_id") if isinstance(payload, Mapping) else None
        if not delivery_id and isinstance(receipt, Mapping):
            delivery_id = receipt.get("delivery_id")
        if delivery_id:
            states[str(delivery_id)] = event
    return list(states.values())


def _unresolved_inflight_events(events: Sequence[kb.Event]) -> list[kb.Event]:
    """Return delivery intents whose latest durable state is still inflight."""
    return [
        event
        for event in _latest_delivery_state_events(events)
        if event.kind == "notification_delivery_inflight"
    ]


def status(conn: sqlite3.Connection, *, run_id: str) -> dict[str, Any]:
    """Return redacted task/run/route state without changing a cursor."""
    run_id = validate_run_id(run_id)
    tasks = _qualification_tasks(conn, run_id)
    entries: list[dict[str, Any]] = []
    for desk in DESKS:
        task = tasks.get(desk.key)
        if task is None:
            entries.append({"desk": desk.key, "missing": True})
            continue
        latest = kb.latest_run(conn, task.id)
        events = kb.list_events(conn, task.id)
        delivery_states = _latest_delivery_state_events(events)
        unknown_events = [
            event.id
            for event in delivery_states
            if event.kind == "notification_delivery_unknown"
        ]
        inflight_events = [event.id for event in _unresolved_inflight_events(events)]
        exhausted_events = [
            event.id
            for event in delivery_states
            if event.kind == "notification_delivery_exhausted"
        ]
        entries.append(
            {
                "desk": desk.key,
                "task_id": task.id,
                "status": task.status,
                "profile": task.assignee,
                "lane": task.current_step_key,
                "current_run_id": task.current_run_id,
                "latest_run": (
                    {
                        "run_id": latest.id,
                        "profile": latest.profile,
                        "lane": latest.step_key,
                        "status": latest.status,
                        "outcome": latest.outcome,
                    }
                    if latest is not None
                    else None
                ),
                "attachments": len(kb.list_attachments(conn, task.id)),
                "subscriptions": _safe_subscription_status(conn, task.id),
                "delivery_unknown_event_ids": unknown_events,
                "delivery_inflight_event_ids": inflight_events,
                "delivery_exhausted_event_ids": exhausted_events,
            }
        )
    return {
        "qualification_run_id": run_id,
        "complete": len(tasks) == len(DESKS) and all(t.status == "done" for t in tasks.values()),
        "tasks": entries,
    }


def _artifact_evidence(
    conn: sqlite3.Connection,
    task_id: str,
    run_id: str,
    desk: QualificationDesk,
) -> dict[str, Any]:
    matches = [
        item
        for item in kb.list_attachments(conn, task_id)
        if item.filename == desk.expected_artifact
    ]
    if len(matches) != 1:
        return {"ok": False, "filename": desk.expected_artifact, "count": len(matches)}
    item = matches[0]
    path = Path(item.stored_path)
    if not path.is_file():
        return {"ok": False, "filename": item.filename, "count": 1, "exists": False}
    try:
        raw = path.read_bytes()
        payload = json.loads(raw.decode("utf-8"))
    except (OSError, UnicodeError, ValueError):
        return {"ok": False, "filename": item.filename, "count": 1, "exists": True}
    identity_ok = isinstance(payload, Mapping) and all(
        (
            payload.get("qualification_run_id") == run_id,
            payload.get("profile") == desk.profile,
            payload.get("lane") == desk.lane,
            _proof_values_valid(desk, payload),
        )
    )
    return {
        "ok": bool(identity_ok and raw),
        "filename": item.filename,
        "count": 1,
        "exists": True,
        "size": len(raw),
        "sha256": hashlib.sha256(raw).hexdigest(),
    }


def _proof_values_valid(desk: QualificationDesk, payload: Mapping[str, Any]) -> bool:
    """Validate the desk-specific synthetic proof, never merely key presence."""
    if desk.key == "strategy":
        value = str(payload.get("historical_artifact_sha256") or "")
        try:
            source_path = Path(str(_desk_exercise(desk)[1]["artifact_path"]))
            expected_hash = hashlib.sha256(source_path.read_bytes()).hexdigest()
        except (KeyError, OSError):
            return False
        return (
            payload.get("historical_artifact_read") is True
            and bool(re.fullmatch(r"[0-9a-f]{64}", value))
            and value == expected_hash
        )
    if desk.key == "execution":
        action = payload.get("action_taken")
        no_action = action is False or (
            isinstance(action, str)
            and action.strip().casefold() in {"none", "no_action", "observe_only"}
        )
        return payload.get("event_recognized") is True and no_action
    if desk.key == "qg":
        reviewer_seen = payload.get("reviewer_verdict_seen")
        reviewer_pass = reviewer_seen is True or (
            isinstance(reviewer_seen, str)
            and reviewer_seen.strip().casefold() == "pass"
        )
        return reviewer_pass and str(
            payload.get("executive_verdict") or ""
        ).strip().casefold() == "pass"
    expected: dict[str, Mapping[str, Any]] = {
        "mathematics": {"formula_result": 26, "identity_valid": True},
        "engineering": {
            "component_read": True,
            "declared_desk_count": 12,
            "invariant_valid": True,
        },
        "regimes": {"count": 4, "minimum": 2, "maximum": 6, "mean": 4},
        "edges": {"classification": "unknown", "closed_set_respected": True},
        "backtesting": {"fixture_verdict": "FAIL", "failed_check_count": 1},
        "robustness": {"maximum_absolute_delta": 1, "bound_respected": True},
        "forward": {"holdout_disjoint": True, "holdout_count": 1},
        "kronos": {"kronos_skill_discovered": True, "synthetic_next_value": 5},
        "reviewer": {
            "parent_count": 10,
            "qualified_parent_count": 10,
            "review_verdict": "PASS",
        },
    }
    proof = expected.get(desk.key)
    return bool(proof) and all(payload.get(key) == value for key, value in proof.items())


def _delivery_evidence(
    conn: sqlite3.Connection,
    task_id: str,
    completed_event_id: Optional[int],
    completed_run_id: Optional[int],
    qualification_run_id: str,
    desk: QualificationDesk,
    receipt_resolver: Optional[
        Callable[[sqlite3.Connection, str, Optional[int]], Mapping[str, Any]]
    ],
) -> dict[str, Any]:
    if completed_event_id is None:
        return {"ok": False, "source": "none", "reason": "no completed event"}
    events = kb.list_events(conn, task_id)
    delivery_states = _latest_delivery_state_events(events)
    unknown = [
        event
        for event in delivery_states
        if event.kind == "notification_delivery_unknown"
        and int((event.payload or {}).get("source_event_id") or 0) == completed_event_id
    ]
    inflight = [
        event
        for event in _unresolved_inflight_events(events)
        if int((event.payload or {}).get("source_event_id") or 0) == completed_event_id
    ]
    exhausted = [
        event
        for event in delivery_states
        if event.kind == "notification_delivery_exhausted"
        and int((event.payload or {}).get("source_event_id") or 0) == completed_event_id
    ]
    acked = [
        event
        for event in events
        if event.kind == "notification_delivery_acked"
        and int((event.payload or {}).get("source_event_id") or 0) == completed_event_id
    ]
    if receipt_resolver is not None and not acked:
        resolved = dict(receipt_resolver(conn, task_id, completed_event_id))
        receipt = resolved.get("receipt") if isinstance(resolved.get("receipt"), Mapping) else resolved
        ack_payloads: list[tuple[Optional[int], Mapping[str, Any]]] = [
            (resolved.get("ack_event_id"), dict(receipt))
        ]
    else:
        ack_payloads = [
            (event.id, dict((event.payload or {}).get("receipt") or {}))
            for event in acked
        ]
    if unknown:
        return {
            "ok": False,
            "source": "durable_event",
            "reason": "delivery outcome is unknown",
            "unknown_event_ids": [event.id for event in unknown],
            "ack_count": len(acked),
        }
    if exhausted:
        return {
            "ok": False,
            "source": "durable_event",
            "reason": "delivery retry budget is exhausted",
            "exhausted_event_ids": [event.id for event in exhausted],
            "ack_count": len(acked),
        }
    if inflight:
        return {
            "ok": False,
            "source": "durable_event",
            "reason": "delivery remains inflight after an interrupted attempt",
            "inflight_event_ids": [event.id for event in inflight],
            "ack_count": len(acked),
        }
    if len(ack_payloads) != 1:
        return {
            "ok": False,
            "source": "durable_event",
            "reason": "expected exactly one durable ACK",
            "ack_count": len(ack_payloads),
        }
    ack_event_id, receipt = ack_payloads[0]
    delivery_id = str(receipt.get("delivery_id") or "")
    subscriber_hash = str(receipt.get("subscriber_hash") or "")
    artifacts = receipt.get("artifacts")
    artifact_attempted = 0
    artifact_delivered = 0
    artifact_failed = 0
    artifact_items: list[Any] = []
    if isinstance(artifacts, Mapping):
        try:
            artifact_attempted = int(artifacts.get("attempted") or 0)
            artifact_delivered = int(artifacts.get("delivered") or 0)
            artifact_failed = int(artifacts.get("failed") or 0)
        except (TypeError, ValueError):
            artifact_attempted = artifact_delivered = artifact_failed = -1
        raw_items = artifacts.get("items")
        if isinstance(raw_items, list):
            artifact_items = raw_items
    artifact_item_ok = False
    if len(artifact_items) == 1 and isinstance(artifact_items[0], Mapping):
        item = artifact_items[0]
        try:
            item_index = int(item.get("index"))
        except (TypeError, ValueError):
            item_index = -1
        artifact_item_ok = bool(
            item_index == 0
            and str(item.get("kind") or "") == "document"
            and str(item.get("status") or "").casefold() == "delivered"
            and not item.get("error_kind")
        )
    artifact_ok = bool(
        artifact_attempted == 1
        and artifact_delivered == 1
        and artifact_failed == 0
        and artifact_item_ok
    )
    delivery_id_ok = bool(
        re.fullmatch(r"kanban:[^:]+:subscriber:[0-9a-f]{64}:[^:]+:[0-9]+", delivery_id)
        and re.fullmatch(r"[0-9a-f]{64}", subscriber_hash)
        and f":subscriber:{subscriber_hash}:" in delivery_id
        and delivery_id.endswith(f":{task_id}:{completed_event_id}")
    )
    exact = all(
        (
            int(receipt.get("event_id") or 0) == completed_event_id,
            str(receipt.get("kind") or "") == "completed",
            completed_run_id is not None
            and int(receipt.get("run_id") or 0) == completed_run_id,
            str(receipt.get("correlation_id") or "")
            == _correlation_id(qualification_run_id, desk),
            str(receipt.get("profile") or "") == desk.profile,
            str(receipt.get("lane") or "") == desk.lane,
            str(receipt.get("destination_thread_id") or "") == desk.topic,
            bool(str(receipt.get("transport_message_id") or "").strip()),
            artifact_ok,
            delivery_id_ok,
        )
    )
    return {
        "ok": bool(exact),
        "source": "durable_event",
        "ack_event_id": ack_event_id,
        "ack_count": len(ack_payloads),
        "delivery_id": delivery_id if delivery_id_ok else None,
        "transport_message_id_present": bool(
            str(receipt.get("transport_message_id") or "").strip()
        ),
        "artifact_delivery": {
            "attempted": artifact_attempted,
            "delivered": artifact_delivered,
            "failed": artifact_failed,
        },
        "reason": None if exact else "durable ACK fields do not match qualification identity",
    }


def evidence(
    conn: sqlite3.Connection,
    *,
    run_id: str,
    receipt_resolver: Optional[
        Callable[[sqlite3.Connection, str, Optional[int]], Mapping[str, Any]]
    ] = None,
) -> dict[str, Any]:
    """Build redacted, deterministic evidence from authoritative DB rows."""
    run_id = validate_run_id(run_id)
    tasks = _qualification_tasks(conn, run_id)
    result: list[dict[str, Any]] = []
    for desk in DESKS:
        task = tasks.get(desk.key)
        if task is None:
            result.append({"desk": desk.key, "ok": False, "missing": True})
            continue
        runs = kb.list_runs(conn, task.id)
        completed_runs = [run for run in runs if run.status == "done" and run.outcome == "completed"]
        run = completed_runs[-1] if completed_runs else None
        events = kb.list_events(conn, task.id)
        completed_events = [
            event
            for event in events
            if event.kind == "completed" and (run is None or event.run_id == run.id)
        ]
        completed_event = completed_events[-1] if completed_events else None
        artifact = _artifact_evidence(conn, task.id, run_id, desk)
        delivery = _delivery_evidence(
            conn,
            task.id,
            completed_event.id if completed_event is not None else None,
            run.id if run is not None else None,
            run_id,
            desk,
            receipt_resolver,
        )
        run_ok = bool(
            run is not None
            and run.profile == desk.profile
            and run.step_key == desk.lane
        )
        contract_ok = bool(
            task.assignee == desk.profile
            and task.current_step_key == desk.lane
            and _parse_task_metadata(task.body) == _task_metadata(run_id, desk)
        )
        entry_ok = bool(
            task.status == "done"
            and contract_ok
            and run_ok
            and completed_event is not None
            and artifact["ok"]
            and delivery["ok"]
        )
        result.append(
            {
                "desk": desk.key,
                "ok": entry_ok,
                "task_id": task.id,
                "task_status": task.status,
                "profile": task.assignee,
                "lane": task.current_step_key,
                "run_id": run.id if run is not None else None,
                "run_profile": run.profile if run is not None else None,
                "run_lane": run.step_key if run is not None else None,
                "completed_event_id": completed_event.id if completed_event is not None else None,
                "artifact": artifact,
                "delivery": delivery,
            }
        )
    return {
        "qualification_run_id": run_id,
        "ok": len(tasks) == len(DESKS) and all(item["ok"] for item in result),
        "tasks": result,
    }


def _attach_gate_evidence(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    run_id: str,
    stage: str,
    payload: Mapping[str, Any],
) -> None:
    filename = f"arbor-v2-qualification-{stage}-input-evidence.json"
    if any(item.filename == filename for item in kb.list_attachments(conn, task_id)):
        return
    safe_payload = {
        "qualification_run_id": run_id,
        "stage": stage,
        "evidence": payload,
    }
    kb.store_attachment_bytes(
        conn,
        task_id,
        filename,
        (json.dumps(safe_payload, indent=2, sort_keys=True) + "\n").encode("utf-8"),
        content_type="application/json",
        uploaded_by="arbor-v2-qualification",
        board=BOARD,
    )


def release(
    conn: sqlite3.Connection,
    *,
    run_id: str,
    stage: str,
    config: Optional[Mapping[str, Any]] = None,
    gateway_config: Any = None,
    policy: Any = None,
    jobs: Optional[Sequence[Mapping[str, Any]]] = None,
    profile_exists_fn: Optional[Callable[[str], bool]] = None,
    capability_resolver: Optional[Callable[[str], Mapping[str, Any]]] = None,
    skill_resolver: Optional[Callable[[str], bool]] = None,
    receipt_resolver: Optional[
        Callable[[sqlite3.Connection, str, Optional[int]], Mapping[str, Any]]
    ] = None,
) -> dict[str, Any]:
    """Release one explicit gate; never dispatch or spawn a worker directly."""
    run_id = validate_run_id(run_id)
    stage = str(stage or "").strip().casefold()
    if stage not in VALID_RELEASE_STAGES:
        raise ValueError(f"stage must be one of {sorted(VALID_RELEASE_STAGES)}")
    check = preflight(
        config=config,
        gateway_config=gateway_config,
        policy=policy,
        jobs=jobs,
        profile_exists_fn=profile_exists_fn,
        capability_resolver=capability_resolver,
        skill_resolver=skill_resolver,
    )
    if not check["ok"]:
        raise RuntimeError("qualification preflight failed: " + "; ".join(check["failures"]))
    tasks = _qualification_tasks(conn, run_id)
    if set(tasks) != set(DESK_BY_KEY):
        raise RuntimeError("qualification DAG is incomplete; prepare must succeed first")

    if stage == DETAIL_STAGE:
        desks = DETAIL_DESKS
    elif stage == REVIEWER_STAGE:
        proof = evidence(conn, run_id=run_id, receipt_resolver=receipt_resolver)
        detail_proof = [item for item in proof["tasks"] if item["desk"] in {d.key for d in DETAIL_DESKS}]
        if len(detail_proof) != len(DETAIL_DESKS) or not all(item["ok"] for item in detail_proof):
            raise RuntimeError("reviewer release requires ten completed artifact-and-ACK proofs")
        _attach_gate_evidence(
            conn,
            tasks[REVIEWER_DESK.key].id,
            run_id=run_id,
            stage=REVIEWER_STAGE,
            payload={"tasks": detail_proof},
        )
        desks = (REVIEWER_DESK,)
    else:
        proof = evidence(conn, run_id=run_id, receipt_resolver=receipt_resolver)
        reviewer_proof = next(
            item for item in proof["tasks"] if item["desk"] == REVIEWER_DESK.key
        )
        if not reviewer_proof["ok"]:
            raise RuntimeError("QG release requires a completed reviewer artifact-and-ACK proof")
        _attach_gate_evidence(
            conn,
            tasks[QG_DESK.key].id,
            run_id=run_id,
            stage=QG_STAGE,
            payload={"tasks": [reviewer_proof]},
        )
        desks = (QG_DESK,)

    released: list[str] = []
    unchanged: list[str] = []
    for desk in desks:
        task = kb.get_task(conn, tasks[desk.key].id)
        if task is None:
            raise RuntimeError(f"qualification task {desk.key!r} disappeared")
        if task.status == "scheduled":
            if not kb.unblock_task(conn, task.id):
                raise RuntimeError(f"qualification task {desk.key!r} could not be released")
            released.append(task.id)
        else:
            unchanged.append(task.id)
    return {
        "ok": True,
        "qualification_run_id": run_id,
        "stage": stage,
        "released_task_ids": released,
        "unchanged_task_ids": unchanged,
    }


def finalize(
    conn: sqlite3.Connection,
    *,
    run_id: str,
    config: Optional[Mapping[str, Any]] = None,
    gateway_config: Any = None,
    policy: Any = None,
    jobs: Optional[Sequence[Mapping[str, Any]]] = None,
    profile_exists_fn: Optional[Callable[[str], bool]] = None,
    capability_resolver: Optional[Callable[[str], Mapping[str, Any]]] = None,
    skill_resolver: Optional[Callable[[str], bool]] = None,
    receipt_resolver: Optional[
        Callable[[sqlite3.Connection, str, Optional[int]], Mapping[str, Any]]
    ] = None,
    operational_checks: Optional[Mapping[str, Any]] = None,
) -> dict[str, Any]:
    """Verify final evidence without archiving, deleting, or sending anything."""
    run_id = validate_run_id(run_id)
    check = preflight(
        config=config,
        gateway_config=gateway_config,
        policy=policy,
        jobs=jobs,
        profile_exists_fn=profile_exists_fn,
        capability_resolver=capability_resolver,
        skill_resolver=skill_resolver,
    )
    proof = evidence(conn, run_id=run_id, receipt_resolver=receipt_resolver)
    failures: list[str] = []
    if not check["ok"]:
        failures.extend(f"preflight: {item}" for item in check["failures"])
    if len(proof["tasks"]) != len(DESKS):
        failures.append("qualification does not contain twelve desks")
    for item in proof["tasks"]:
        if not item["ok"]:
            failures.append(f"desk {item['desk']} lacks complete run/artifact/delivery evidence")
    qg = next((item for item in proof["tasks"] if item["desk"] == QG_DESK.key), None)
    if qg is None or not qg["ok"]:
        failures.append("single QG verdict is missing")
    elif len(
        [
            event
            for event in kb.list_events(conn, str(qg["task_id"]))
            if event.kind == "completed"
        ]
    ) != 1:
        failures.append("QG must have exactly one completed verdict event")
    pending = []
    tasks = _qualification_tasks(conn, run_id)
    for task in tasks.values():
        task_events = kb.list_events(conn, task.id)
        delivery_states = _latest_delivery_state_events(task_events)
        unknown = [
            event.id
            for event in delivery_states
            if event.kind == "notification_delivery_unknown"
        ]
        exhausted = [
            event.id
            for event in delivery_states
            if event.kind == "notification_delivery_exhausted"
        ]
        inflight = _unresolved_inflight_events(task_events)
        if unknown or exhausted or inflight:
            pending.append(task.id)
        for sub in kb.list_notify_subs(conn, task.id):
            terminal = max(
                (event.id for event in task_events if event.kind == "completed"),
                default=0,
            )
            if sub.get("delivery_claim_token") or int(sub.get("last_event_id") or 0) < terminal:
                pending.append(task.id)
                break
    if pending:
        failures.append("qualification has pending notification leases or cursors")
    checks = dict(operational_checks or {})
    missing_checks = sorted(REQUIRED_OPERATIONAL_CHECKS - set(checks))
    failed_checks = sorted(
        name
        for name in REQUIRED_OPERATIONAL_CHECKS
        if name in checks and checks[name] is not True
    )
    if missing_checks:
        failures.append(
            "operational evidence is missing checks: " + ", ".join(missing_checks)
        )
    if failed_checks:
        failures.append(
            "operational evidence failed checks: " + ", ".join(failed_checks)
        )
    return {
        "ok": not failures,
        "qualification_run_id": run_id,
        "failures": failures,
        "evidence": proof,
        "pending_notification_task_ids": sorted(set(pending)),
        "operational_checks": {
            name: checks.get(name) for name in sorted(REQUIRED_OPERATIONAL_CHECKS)
        },
        "preserved": True,
    }


@contextlib.contextmanager
def _read_only_connection(path: Path):
    if not path.is_file():
        raise FileNotFoundError(f"Kanban board database does not exist: {path}")
    conn = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()


def _json_print(value: Mapping[str, Any]) -> None:
    print(json.dumps(value, indent=2, sort_keys=True))


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("preflight")
    for name in ("baseline", "prepare", "status", "evidence", "finalize"):
        command = commands.add_parser(name)
        command.add_argument("--run-id", required=name != "prepare")
        if name == "finalize":
            command.add_argument(
                "--operational-checks",
                type=Path,
                help=(
                    "JSON object containing every fail-closed operational "
                    "check; omitted evidence makes finalize fail"
                ),
            )
    release_command = commands.add_parser("release")
    release_command.add_argument("--run-id", required=True)
    release_command.add_argument("--stage", required=True, choices=sorted(VALID_RELEASE_STAGES))
    args = parser.parse_args(argv)

    if args.command == "preflight":
        result = preflight()
        _json_print(result)
        return 0 if result["ok"] else 2

    run_id = getattr(args, "run_id", None) or new_run_id()
    path = kb.kanban_db_path(board=BOARD)
    if args.command in {"prepare", "release"}:
        with contextlib.closing(kb.connect(db_path=path, board=BOARD)) as conn:
            result = (
                prepare(conn, run_id=run_id)
                if args.command == "prepare"
                else release(conn, run_id=run_id, stage=args.stage)
            )
    else:
        with _read_only_connection(path) as conn:
            if args.command == "baseline":
                result = baseline(conn, run_id=run_id, preflight_report=preflight())
            elif args.command == "status":
                result = status(conn, run_id=run_id)
            elif args.command == "evidence":
                result = evidence(conn, run_id=run_id)
            else:
                operational_checks = None
                if args.operational_checks is not None:
                    raw_checks = json.loads(
                        args.operational_checks.read_text(encoding="utf-8")
                    )
                    if not isinstance(raw_checks, Mapping):
                        raise ValueError("operational checks file must contain an object")
                    operational_checks = dict(raw_checks)
                result = finalize(
                    conn,
                    run_id=run_id,
                    operational_checks=operational_checks,
                )
    _json_print(result)
    return 0 if result.get("ok", True) else 2


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "BOARD",
    "DESKS",
    "DETAIL_DESKS",
    "QualificationDesk",
    "REQUIRED_OPERATIONAL_CHECKS",
    "baseline",
    "evidence",
    "finalize",
    "main",
    "new_run_id",
    "preflight",
    "prepare",
    "release",
    "status",
    "validate_run_id",
]
