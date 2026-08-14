"""Event-sourced Trading control-plane primitives.

The Kanban database is the only operational source of truth.  The JSON written
by this module is a deterministic, disposable projection of ``tasks``,
``task_runs``, ``task_events``, ``task_links``, attachments, and native notify
subscriptions.  It can therefore be deleted and rebuilt without losing work.

This module intentionally contains no exchange or strategy code.  Routing is
delegated to :mod:`hermes_cli.kanban_routing` through a late import so the
control plane and gateway share one board policy without an import cycle.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import tempfile
import threading
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Optional, Sequence

from hermes_constants import get_hermes_home


TRADING_BOARD = "trading-research"
PROJECTION_SCHEMA_VERSION = 2
PROJECTION_NAME = "TradingResearchLoop"
CONTROL_PLANE_METADATA_MARKERS = (
    "TRADING_CONTROL_PLANE_METADATA=",
    "TRADING_RESEARCH_LOOP_METADATA=",  # deterministic v1 compatibility
)

# Keep terminal subscriptions until the gateway notifier has ACKed every
# event kind it can deliver.  These are the native notifier kinds; checking
# only MAX(task_events.id) would retain a subscription forever behind an
# unrelated control-plane audit event.
NOTIFICATION_EVENT_KINDS = (
    "completed",
    "blocked",
    "gave_up",
    "crashed",
    "timed_out",
    "status",
    "archived",
    "unblocked",
    "block_loop_detected",
)

DEFAULT_LANES = (
    "microstructure",
    "derivatives",
    "cross_exchange",
    "statistical_arbitrage",
    "market_regimes",
    "kronos_forecasting",
    "weird_edges",
    "academic_research",
    "data_driven_discovery",
)

_CACHE_WRITE_LOCK = threading.RLock()


def _canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _stable_id(*parts: Any) -> str:
    raw = ":".join("" if part is None else str(part) for part in parts)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]


def _json_object(raw: Any) -> dict[str, Any]:
    if isinstance(raw, Mapping):
        return dict(raw)
    if not raw:
        return {}
    try:
        value = json.loads(str(raw))
    except (TypeError, ValueError, json.JSONDecodeError):
        return {}
    return dict(value) if isinstance(value, Mapping) else {}


def _metadata_from_body(body: Any) -> dict[str, Any]:
    for line in str(body or "").splitlines():
        for marker in CONTROL_PLANE_METADATA_MARKERS:
            if line.startswith(marker):
                return _json_object(line[len(marker) :])
    return {}


def _table_exists(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (table,)
    ).fetchone()
    return row is not None


def _rows(conn: sqlite3.Connection, query: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    cursor = conn.execute(query, tuple(params))
    names = [column[0] for column in cursor.description or ()]
    return [
        dict(row) if isinstance(row, sqlite3.Row) else dict(zip(names, row))
        for row in cursor.fetchall()
    ]


def default_projection_path() -> Path:
    return get_hermes_home() / "loops" / TRADING_BOARD / "control-plane-v2" / "state.json"


def _atomic_json_if_changed(path: Path, value: Mapping[str, Any]) -> bool:
    """Atomically write *value* only when canonical contents changed."""
    path = Path(path)
    rendered = json.dumps(value, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    # Windows refuses os.replace while another thread has the destination
    # open for its equality read. Serialize in-process readers/writers while
    # retaining unique temp names and atomic replace across processes.
    with _CACHE_WRITE_LOCK:
        try:
            if path.read_text(encoding="utf-8") == rendered:
                return False
        except FileNotFoundError:
            pass
        path.parent.mkdir(parents=True, exist_ok=True)
        descriptor, raw_temporary = tempfile.mkstemp(
            prefix=f".{path.name}.{os.getpid()}.", suffix=".tmp", dir=path.parent
        )
        temporary = Path(raw_temporary)
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
                stream.write(rendered)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, path)
        finally:
            try:
                temporary.unlink()
            except FileNotFoundError:
                pass
        return True


@dataclass(frozen=True)
class TradingEvent:
    """Common immutable envelope preserving work identity end-to-end."""

    event_type: str
    board: str
    task_id: str
    run_id: Optional[int | str]
    correlation_id: str
    profile: str
    lane: str
    source_thread_id: Optional[int | str] = None
    destination_thread_id: Optional[int | str] = None
    parent_task_id: Optional[str] = None
    dependency_ids: tuple[str, ...] = ()
    status: Optional[str] = None
    summary: str = ""
    artifacts: tuple[Mapping[str, Any], ...] = ()
    timestamp: int = 0
    event_id: Optional[int | str] = None
    originating_chat_id: Optional[int | str] = None
    error: Optional[str] = None
    retry_metadata: Mapping[str, Any] = field(default_factory=dict)
    fallback_used: bool = False
    route_reason: Optional[str] = None
    executive_route: bool = False

    def __post_init__(self) -> None:
        if not self.event_type.strip():
            raise ValueError("event_type is required")
        if not self.board.strip() or not self.task_id.strip():
            raise ValueError("board and task_id are required")
        if not self.correlation_id.strip():
            raise ValueError("correlation_id is required")
        if not self.profile.strip() or not self.lane.strip():
            raise ValueError("profile and lane are required")
        object.__setattr__(self, "dependency_ids", tuple(sorted(set(self.dependency_ids))))
        object.__setattr__(self, "artifacts", tuple(dict(item) for item in self.artifacts))
        object.__setattr__(self, "retry_metadata", dict(self.retry_metadata))
        object.__setattr__(self, "timestamp", int(self.timestamp))

    @property
    def dedupe_key(self) -> str:
        identity = self.event_id if self.event_id is not None else self.event_type
        return f"{self.board}:{self.task_id}:{self.run_id or ''}:{identity}"

    @property
    def is_executive_summary(self) -> bool:
        return self.executive_route

    def to_dict(self) -> dict[str, Any]:
        value = asdict(self)
        value["dependency_ids"] = list(self.dependency_ids)
        value["artifacts"] = [dict(item) for item in self.artifacts]
        return value

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "TradingEvent":
        data = dict(value)
        data["dependency_ids"] = tuple(data.get("dependency_ids") or ())
        data["artifacts"] = tuple(data.get("artifacts") or ())
        return cls(**data)

    def routed(self, policy: Any) -> "TradingEvent":
        """Return an envelope routed by the shared board policy."""
        decision = policy.resolve_outbound(
            lane=self.lane, event_type=self.event_type, profile=self.profile
        )
        value = self.to_dict()
        value.update(
            destination_thread_id=getattr(decision, "thread_id", None),
            profile=str(getattr(decision, "profile", None) or self.profile),
            lane=str(getattr(decision, "lane", None) or self.lane),
            fallback_used=bool(getattr(decision, "fallback_used", False)),
            route_reason=str(getattr(decision, "reason", "") or "") or None,
            executive_route=bool(
                getattr(policy, "is_executive", lambda _decision: False)(decision)
            ),
        )
        return TradingEvent.from_dict(value)


@dataclass(frozen=True)
class WorkflowNode:
    key: str
    profile: str
    lane: str
    parents: tuple[str, ...] = ()
    executable: bool = False
    skills: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "profile": self.profile,
            "lane": self.lane,
            "parents": list(self.parents),
            "executable": self.executable,
            "skills": list(self.skills),
        }


def _validate_dag(nodes: Sequence[WorkflowNode]) -> None:
    keys = {node.key for node in nodes}
    if len(keys) != len(nodes):
        raise ValueError("workflow node keys must be unique")
    for node in nodes:
        unknown = set(node.parents) - keys
        if unknown:
            raise ValueError(f"workflow node {node.key!r} has unknown parents: {sorted(unknown)}")
        if node.key in node.parents:
            raise ValueError(f"workflow node {node.key!r} cannot depend on itself")
    visiting: set[str] = set()
    visited: set[str] = set()
    by_key = {node.key: node for node in nodes}

    def visit(key: str) -> None:
        if key in visiting:
            raise ValueError("workflow graph contains a cycle")
        if key in visited:
            return
        visiting.add(key)
        for parent in by_key[key].parents:
            visit(parent)
        visiting.remove(key)
        visited.add(key)

    for key in sorted(keys):
        visit(key)


def plan_workflow_dag(
    experiment: Mapping[str, Any],
    *,
    lane_configs: Optional[Mapping[str, Any]] = None,
    policy: Any = None,
) -> list[WorkflowNode]:
    """Build a configurable DAG, inserting developer only for executable work.

    ``lane_configs`` may define ``{lane: {nodes: [...]}}``.  Each explicit node
    accepts ``key``, ``profile``, ``lane``, ``parents``, ``executable`` and
    ``skills``.  Without an explicit template a small evidence DAG is built;
    documentary work bypasses developer while executable work cannot.
    """
    lane = str(experiment.get("lane") or "data_driven_discovery").strip()
    template = (lane_configs or {}).get(lane, {})
    raw_nodes = template.get("nodes") if isinstance(template, Mapping) else None
    nodes: list[WorkflowNode]
    if isinstance(raw_nodes, Sequence) and not isinstance(raw_nodes, (str, bytes)):
        nodes = []
        for raw in raw_nodes:
            if not isinstance(raw, Mapping):
                raise ValueError("workflow nodes must be mappings")
            nodes.append(
                WorkflowNode(
                    key=str(raw.get("key") or "").strip(),
                    profile=str(raw.get("profile") or "").strip(),
                    lane=str(raw.get("lane") or lane).strip(),
                    parents=tuple(str(item) for item in raw.get("parents") or ()),
                    executable=bool(raw.get("executable", False)),
                    skills=tuple(str(item) for item in raw.get("skills") or ()),
                )
            )
    else:
        executable_required = bool(experiment.get("executable_required", False))
        include_kronos = bool(
            experiment.get("kronos_required", False) or lane == "kronos_forecasting"
        )
        research_parents: tuple[str, ...] = ()
        nodes = []
        if include_kronos:
            nodes.append(
                WorkflowNode(
                    "kronos",
                    "kronos",
                    "kronos_forecasting",
                    skills=("kronos-forecasting",),
                )
            )
            if bool(experiment.get("kronos_first", True)):
                research_parents = ("kronos",)
        nodes.append(WorkflowNode("research", "researcher", lane, research_parents))
        evidence_parent = "research"
        if executable_required:
            nodes.append(
                WorkflowNode(
                    "development",
                    "developer",
                    "strategy_engineering",
                    ("research",),
                    executable=True,
                )
            )
            evidence_parent = "development"
        if bool(experiment.get("validation_required", executable_required)):
            nodes.append(
                WorkflowNode("backtest", "tester", "backtesting", (evidence_parent,), executable=True)
            )
            evidence_parent = "backtest"
        if bool(experiment.get("robustness_required", False)):
            nodes.append(
                WorkflowNode("robustness", "developer", "robustness", (evidence_parent,), executable=True)
            )
            evidence_parent = "robustness"
        nodes.append(
            WorkflowNode("review", "reviewer", "independent_review", (evidence_parent,))
        )
    if any(not node.key or not node.profile or not node.lane for node in nodes):
        raise ValueError("workflow nodes require key, profile, and lane")
    if bool(experiment.get("executable_required", False)) and not any(
        node.profile == "developer" and node.executable for node in nodes
    ):
        raise ValueError("executable workflows require a developer node")
    for node in nodes:
        if policy is not None:
            policy.validate_profile(node.profile)
    _validate_dag(nodes)
    return nodes


def plan_concurrent_lanes(
    experiments: Iterable[Mapping[str, Any]],
    *,
    lane_configs: Optional[Mapping[str, Any]] = None,
    policy: Any = None,
) -> dict[str, list[WorkflowNode]]:
    """Plan independent lane DAGs without imposing a global serial chain."""
    planned: dict[str, list[WorkflowNode]] = {}
    for experiment in experiments:
        lane = str(experiment.get("lane") or "data_driven_discovery")
        if lane in planned:
            raise ValueError(f"duplicate concurrently-active lane: {lane}")
        planned[lane] = plan_workflow_dag(
            experiment, lane_configs=lane_configs, policy=policy
        )
    return planned


def _redacted_capability_config(value: Any) -> Any:
    """Return only non-secret capability metadata from a config value."""
    secret = re.compile(r"(token|secret|password|api[_-]?key|authorization|credential)", re.I)
    if isinstance(value, Mapping):
        return {
            str(key): "<redacted>" if secret.search(str(key)) else _redacted_capability_config(item)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_redacted_capability_config(item) for item in value]
    return value


def _load_yaml_mapping(path: Path) -> dict[str, Any]:
    try:
        import yaml

        value = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except (ImportError, OSError, TypeError, ValueError):
        return {}
    return dict(value) if isinstance(value, Mapping) else {}


def discover_profile_capabilities(
    profile: str,
    *,
    profile_home: Optional[Path] = None,
    config: Optional[Mapping[str, Any]] = None,
    platform: str = "cli",
    toolset_resolver: Optional[Callable[[Mapping[str, Any], str], Iterable[str]]] = None,
    mcp_status: Optional[Iterable[Mapping[str, Any]]] = None,
) -> dict[str, Any]:
    """Discover installed skills, enabled native tools, and MCPs for a profile.

    Discovery reads the profile's actual filesystem/config.  The returned MCP
    inventory intentionally excludes command lines, environment variables,
    headers, URLs, and auth material.
    """
    from hermes_cli.profiles import (
        _get_profiles_root,
        normalize_profile_name,
        validate_profile_name,
    )

    normalized = normalize_profile_name(str(profile))
    validate_profile_name(normalized)
    if profile_home is None:
        if normalized == "default":
            home = get_hermes_home().expanduser().resolve(strict=False)
        else:
            profiles_root = _get_profiles_root().expanduser().resolve(strict=False)
            home = (profiles_root / normalized).resolve(strict=False)
            try:
                home.relative_to(profiles_root)
            except ValueError as exc:  # defence in depth beyond name validation
                raise ValueError("profile path escapes the Hermes profiles root") from exc
    else:
        home = Path(profile_home).expanduser().resolve(strict=False)
    if home.exists() and not home.is_dir():
        raise ValueError(f"profile home is not a directory: {home}")
    raw_config = dict(config) if config is not None else _load_yaml_mapping(home / "config.yaml")

    skill_roots = [home / "skills"]
    external = raw_config.get("skills", {}).get("external_dirs", []) if isinstance(raw_config.get("skills"), Mapping) else []
    if isinstance(external, (str, os.PathLike)):
        external = [external]
    if isinstance(external, Sequence) and not isinstance(external, (str, bytes)):
        skill_roots.extend(Path(str(item)).expanduser() for item in external)
    skills: set[str] = set()
    for root in skill_roots:
        if not root.is_dir():
            continue
        for manifest in root.rglob("SKILL.md"):
            name = manifest.parent.name
            try:
                head = manifest.read_text(encoding="utf-8", errors="replace")[:4096]
                match = re.search(r"(?m)^name:\s*[\"']?([^\n\"']+)", head)
                if match:
                    name = match.group(1).strip()
            except OSError:
                pass
            if name and not name.startswith("."):
                skills.add(name)

    if toolset_resolver is None:
        try:
            from hermes_cli.tools_config import _get_platform_tools

            enabled_toolsets = set(_get_platform_tools(raw_config, platform))
        except (ImportError, KeyError, TypeError, ValueError):
            enabled_toolsets = set()
    else:
        enabled_toolsets = {str(item) for item in toolset_resolver(raw_config, platform)}
    native_tools: set[str] = set()
    try:
        from toolsets import resolve_toolset

        for toolset in enabled_toolsets:
            try:
                native_tools.update(resolve_toolset(toolset))
            except (KeyError, TypeError, ValueError):
                continue
    except ImportError:
        pass

    statuses = {str(item.get("name")): dict(item) for item in (mcp_status or ()) if item.get("name")}
    mcp_servers: list[dict[str, Any]] = []
    configured_mcp = raw_config.get("mcp_servers", {})
    if isinstance(configured_mcp, Mapping):
        for name, raw in sorted(configured_mcp.items(), key=lambda item: str(item[0])):
            entry = dict(raw) if isinstance(raw, Mapping) else {}
            status = statuses.get(str(name), {})
            enabled = bool(entry.get("enabled", True))
            mcp_servers.append(
                {
                    "name": str(name),
                    "enabled": enabled,
                    "connected": bool(status.get("connected", False)),
                    "status": str(status.get("status") or ("configured" if enabled else "disabled")),
                    "transport": str(status.get("transport") or ("http" if "url" in entry else "stdio")),
                    "tools": int(status.get("tools") or 0),
                }
            )
    return {
        "profile": normalized,
        "profile_home": str(home.resolve()),
        "skills": sorted(skills),
        "toolsets": sorted(enabled_toolsets),
        "tools": sorted(native_tools),
        "mcp_servers": mcp_servers,
        "security": _redacted_capability_config(raw_config.get("security", {})),
    }


def _resolve_policy(config: Mapping[str, Any], board: str) -> Any:
    from hermes_cli.kanban_routing import load_board_policy

    return load_board_policy(config, board)


def _policy_indexes(policy: Any) -> dict[str, dict[str, str]]:
    """Derive lookup indexes from the shared route table, never local copies."""
    profiles: dict[str, str] = {}
    events: dict[str, str] = {}
    lane_profiles: dict[str, str] = {}
    for route in getattr(policy, "routes", ()):
        lane = str(getattr(route, "lane", "") or "")
        profile = str(getattr(route, "profile", "") or "")
        if not lane or not profile:
            continue
        lane_profiles[lane] = profile
        if bool(getattr(route, "profile_default", False)):
            profiles[profile] = lane
        for event_type in getattr(route, "event_types", ()):
            events[str(event_type).strip().casefold()] = lane
    return {"profiles": profiles, "events": events, "lane_profiles": lane_profiles}


class TradingResearchLoopV2:
    """Rebuildable Kanban projection and disposable JSON cache."""

    def __init__(
        self,
        conn: sqlite3.Connection,
        *,
        board: str = TRADING_BOARD,
        cache_path: Optional[Path] = None,
        policy: Any = None,
    ):
        self.conn = conn
        self.board = str(board)
        self.cache_path = Path(cache_path) if cache_path is not None else default_projection_path()
        if policy is None:
            try:
                policy = _resolve_policy({}, self.board)
            except ImportError:
                policy = None
        self.policy = policy

    def _facts(self) -> dict[str, list[dict[str, Any]]]:
        required = ("tasks", "task_runs", "task_events", "task_links")
        missing = [table for table in required if not _table_exists(self.conn, table)]
        if missing:
            raise ValueError(f"Kanban connection is missing source tables: {missing}")
        facts = {
            "tasks": _rows(self.conn, "SELECT * FROM tasks ORDER BY created_at, id"),
            "runs": _rows(self.conn, "SELECT * FROM task_runs ORDER BY started_at, id"),
            "events": _rows(self.conn, "SELECT * FROM task_events ORDER BY created_at, id"),
            "links": _rows(self.conn, "SELECT * FROM task_links ORDER BY child_id, parent_id"),
            "attachments": [],
            "subscriptions": [],
        }
        if _table_exists(self.conn, "task_attachments"):
            facts["attachments"] = _rows(
                self.conn, "SELECT * FROM task_attachments ORDER BY task_id, created_at, id"
            )
        if _table_exists(self.conn, "kanban_notify_subs"):
            facts["subscriptions"] = _rows(
                self.conn,
                "SELECT * FROM kanban_notify_subs ORDER BY task_id, platform, chat_id, thread_id",
            )
        return facts

    def rebuild(self, *, persist: bool = True) -> dict[str, Any]:
        facts = self._facts()
        route_indexes = _policy_indexes(self.policy) if self.policy is not None else {
            "profiles": {}, "events": {}, "lane_profiles": {}
        }
        task_ids = {str(row["id"]) for row in facts["tasks"]}
        runs_by_task: dict[str, list[dict[str, Any]]] = {task_id: [] for task_id in task_ids}
        events_by_task: dict[str, list[dict[str, Any]]] = {task_id: [] for task_id in task_ids}
        parents_by_task: dict[str, list[str]] = {task_id: [] for task_id in task_ids}
        artifacts_by_task: dict[str, list[dict[str, Any]]] = {task_id: [] for task_id in task_ids}
        subs_by_task: dict[str, list[dict[str, Any]]] = {task_id: [] for task_id in task_ids}
        for run in facts["runs"]:
            if str(run.get("task_id")) in runs_by_task:
                runs_by_task[str(run["task_id"])].append(run)
        for event in facts["events"]:
            if str(event.get("task_id")) in events_by_task:
                events_by_task[str(event["task_id"])].append(event)
        for link in facts["links"]:
            child = str(link.get("child_id"))
            if child in parents_by_task:
                parents_by_task[child].append(str(link.get("parent_id")))
        for attachment in facts["attachments"]:
            task_id = str(attachment.get("task_id"))
            if task_id in artifacts_by_task:
                artifacts_by_task[task_id].append(
                    {
                        "id": attachment.get("id"),
                        "filename": attachment.get("filename"),
                        "path": attachment.get("stored_path"),
                        "content_type": attachment.get("content_type"),
                        "size": attachment.get("size", 0),
                        "created_at": attachment.get("created_at"),
                    }
                )
        for subscription in facts["subscriptions"]:
            task_id = str(subscription.get("task_id"))
            if task_id in subs_by_task:
                decoded = dict(subscription)
                decoded["delivery_metadata"] = _json_object(
                    subscription.get("delivery_metadata")
                )
                subs_by_task[task_id].append(decoded)

        tasks: dict[str, dict[str, Any]] = {}
        envelopes: list[dict[str, Any]] = []
        workers: dict[str, dict[str, Any]] = {}
        clocks: list[int] = []
        for raw_task in facts["tasks"]:
            task_id = str(raw_task["id"])
            metadata = _metadata_from_body(raw_task.get("body"))
            task_runs = runs_by_task[task_id]
            latest_run = task_runs[-1] if task_runs else {}
            run_metadata = _json_object(latest_run.get("metadata"))
            task_events = events_by_task[task_id]
            event_payloads = [_json_object(event.get("payload")) for event in task_events]
            blocking_fact = next(
                (
                    (event, payload)
                    for event, payload in reversed(list(zip(task_events, event_payloads)))
                    if str(event.get("kind") or "")
                    in {"blocked", "dependency_wait", "block_loop_detected"}
                ),
                ({}, {}),
            )
            subscriptions = subs_by_task[task_id]
            # Prefer the canonical routed identity, not whichever subscription
            # sorts first by destination. Multiple destinations may coexist
            # briefly during recovery/reroute.
            origin = max(
                subscriptions,
                key=lambda item: (
                    int(
                        isinstance(item.get("delivery_metadata"), Mapping)
                        and item["delivery_metadata"].get("routing_origin") == "kanban"
                    ),
                    int(
                        isinstance(item.get("delivery_metadata"), Mapping)
                        and bool(item["delivery_metadata"].get("originating_chat_id"))
                    ),
                    -int(item.get("created_at") or 0),
                ),
                default={},
            )
            delivery = (
                origin.get("delivery_metadata")
                if isinstance(origin.get("delivery_metadata"), Mapping)
                else {}
            )
            profile = str(
                latest_run.get("profile")
                or metadata.get("profile")
                or metadata.get("role")
                or delivery.get("routing_profile")
                or raw_task.get("assignee")
                or "unassigned"
            )
            if profile == "backtester":
                profile = "tester"
            lane = str(
                run_metadata.get("lane")
                or raw_task.get("current_step_key")
                or metadata.get("lane")
                or delivery.get("lane")
                or route_indexes["profiles"].get(profile)
                or "unclassified"
            )
            correlation_id = str(
                run_metadata.get("correlation_id")
                or metadata.get("correlation_id")
                or delivery.get("correlation_id")
                or next((payload.get("correlation_id") for payload in event_payloads if payload.get("correlation_id")), "")
                or _stable_id(self.board, task_id)
            )
            originating_chat_id = (
                delivery.get("originating_chat_id")
                or delivery.get("source_chat_id")
                or metadata.get("originating_chat_id")
                or origin.get("chat_id")
            )
            originating_thread_id = (
                delivery.get("originating_thread_id")
                or delivery.get("source_thread_id")
                or delivery.get("origin_thread_id")
                or metadata.get("originating_thread_id")
                or origin.get("thread_id")
                or None
            )
            destination_thread_id = (
                metadata.get("destination_thread_id")
                or delivery.get("destination_thread_id")
            )
            route_fallback = False
            route_reason: Optional[str] = None
            if self.policy is not None:
                decision = self.policy.resolve_outbound(lane=lane, event_type=None, profile=profile)
                destination_thread_id = getattr(decision, "thread_id", destination_thread_id)
                route_fallback = bool(getattr(decision, "fallback_used", False))
                route_reason = getattr(decision, "reason", None)
            dependencies = sorted(set(parents_by_task[task_id]))
            task = {
                "board_id": self.board,
                "task_id": task_id,
                "run_id": latest_run.get("id") or raw_task.get("current_run_id"),
                "parent_task_id": dependencies[0] if dependencies else None,
                "dependency_ids": dependencies,
                "profile": profile,
                "lane": lane,
                "status": str(raw_task.get("status") or "unknown"),
                "created_at": raw_task.get("created_at"),
                "started_at": latest_run.get("started_at") or raw_task.get("started_at"),
                "ended_at": latest_run.get("ended_at") or raw_task.get("completed_at"),
                "current_iteration": int(
                    run_metadata.get("current_iteration")
                    or metadata.get("current_iteration")
                    or len(task_runs)
                ),
                "verdict": run_metadata.get("verdict") or latest_run.get("outcome") or raw_task.get("result"),
                "artifacts": artifacts_by_task[task_id],
                "originating_chat_id": originating_chat_id,
                "originating_thread_id": originating_thread_id,
                "destination_thread_id": destination_thread_id,
                "correlation_id": correlation_id,
                "error": latest_run.get("error") or raw_task.get("last_failure_error"),
                "block_kind": raw_task.get("block_kind") or blocking_fact[1].get("kind"),
                "block_reason": (
                    blocking_fact[1].get("reason")
                    or (
                        latest_run.get("summary")
                        if str(latest_run.get("outcome") or "") == "blocked"
                        else None
                    )
                ),
                "retry_metadata": {
                    "attempts": len(task_runs),
                    "consecutive_failures": int(raw_task.get("consecutive_failures") or 0),
                    "max_retries": raw_task.get("max_retries"),
                },
                "last_heartbeat_at": latest_run.get("last_heartbeat_at") or raw_task.get("last_heartbeat_at"),
                "claim_expires": latest_run.get("claim_expires") or raw_task.get("claim_expires"),
                "worker_pid": latest_run.get("worker_pid") or raw_task.get("worker_pid"),
                "route_fallback_used": route_fallback,
                "route_reason": route_reason,
            }
            tasks[task_id] = task
            for timestamp_key in ("created_at", "started_at", "ended_at", "last_heartbeat_at"):
                if task.get(timestamp_key) is not None:
                    clocks.append(int(task[timestamp_key]))
            for run in task_runs:
                workers[str(run["id"])] = {
                    "profile": str(run.get("profile") or profile),
                    "task_id": task_id,
                    "run_id": run.get("id"),
                    "heartbeat": run.get("last_heartbeat_at"),
                    "status": run.get("status"),
                    "started_at": run.get("started_at"),
                    "ended_at": run.get("ended_at"),
                    "worker_pid": run.get("worker_pid"),
                }
            run_by_id = {str(run.get("id")): run for run in task_runs}
            run_ordinals = {
                str(run.get("id")): ordinal
                for ordinal, run in enumerate(task_runs, start=1)
            }
            for raw_event, payload in zip(task_events, event_payloads):
                raw_event_type = str(
                    payload.get("event_type") or raw_event.get("kind") or "unknown"
                )
                event_type = (
                    raw_event_type
                    if "." in raw_event_type
                    else f"task.{raw_event_type}"
                )
                event_run_id = raw_event.get("run_id") or payload.get("run_id")
                event_run = run_by_id.get(str(event_run_id), {})
                event_run_metadata = _json_object(event_run.get("metadata"))
                indexed_lane = (
                    route_indexes["events"].get(raw_event_type.casefold())
                    or route_indexes["events"].get(event_type.casefold())
                )
                event_lane = str(
                    payload.get("lane")
                    or event_run_metadata.get("lane")
                    or indexed_lane
                    or lane
                )
                event_profile = str(
                    payload.get("profile")
                    or event_run.get("profile")
                    or route_indexes["lane_profiles"].get(event_lane)
                    or profile
                )
                if event_profile == "backtester":
                    event_profile = "tester"
                event_timestamp = int(raw_event.get("created_at") or 0)
                payload_artifacts = payload.get("artifacts")
                if isinstance(payload_artifacts, Sequence) and not isinstance(
                    payload_artifacts, (str, bytes)
                ):
                    historical_artifacts = tuple(
                        dict(item)
                        for item in payload_artifacts
                        if isinstance(item, Mapping)
                    )
                else:
                    historical_artifacts = tuple(
                        artifact
                        for artifact in task["artifacts"]
                        if artifact.get("created_at") is not None
                        and int(artifact["created_at"]) <= event_timestamp
                    )
                payload_retry = payload.get("retry_metadata")
                historical_retry = (
                    dict(payload_retry)
                    if isinstance(payload_retry, Mapping)
                    else {
                        key: payload[key]
                        for key in (
                            "attempt", "attempts", "consecutive_failures",
                            "max_retries", "recurrences",
                        )
                        if key in payload
                    }
                )
                if event_run_id is not None:
                    historical_retry.setdefault(
                        "attempt", run_ordinals.get(str(event_run_id))
                    )
                event_status = payload.get("status")
                if event_status is None:
                    event_status = {
                        "completed": "done",
                        "blocked": "blocked",
                        "dependency_wait": "todo",
                        "block_loop_detected": "triage",
                        "archived": "archived",
                        "unblocked": "ready",
                    }.get(str(raw_event.get("kind") or ""))
                payload_dependencies = payload.get("dependency_ids")
                historical_dependencies = (
                    tuple(str(item) for item in payload_dependencies)
                    if isinstance(payload_dependencies, Sequence)
                    and not isinstance(payload_dependencies, (str, bytes))
                    else ()
                )
                envelope = TradingEvent(
                    event_type=event_type,
                    board=self.board,
                    task_id=task_id,
                    run_id=event_run_id,
                    correlation_id=str(payload.get("correlation_id") or correlation_id),
                    profile=event_profile,
                    lane=event_lane,
                    source_thread_id=(
                        payload.get("source_thread_id")
                        or payload.get("originating_thread_id")
                        or event_run_metadata.get("source_thread_id")
                        or event_run_metadata.get("originating_thread_id")
                    ),
                    destination_thread_id=(
                        payload.get("destination_thread_id")
                        or event_run_metadata.get("destination_thread_id")
                    ),
                    parent_task_id=payload.get("parent_task_id"),
                    dependency_ids=historical_dependencies,
                    status=str(event_status) if event_status is not None else None,
                    summary=str(
                        payload.get("summary")
                        or payload.get("reason")
                        or event_run.get("summary")
                        or ""
                    ),
                    artifacts=historical_artifacts,
                    timestamp=event_timestamp,
                    event_id=raw_event.get("id"),
                    originating_chat_id=(
                        payload.get("originating_chat_id")
                        or event_run_metadata.get("originating_chat_id")
                    ),
                    error=payload.get("error") or event_run.get("error"),
                    retry_metadata=historical_retry,
                )
                if self.policy is not None:
                    envelope = envelope.routed(self.policy)
                envelopes.append(envelope.to_dict() | {"dedupe_key": envelope.dedupe_key})
                clocks.append(envelope.timestamp)

        lanes: dict[str, dict[str, Any]] = {}
        for task in tasks.values():
            lane = task["lane"]
            entry = lanes.setdefault(lane, {"tasks": [], "active_tasks": [], "profiles": []})
            entry["tasks"].append(task["task_id"])
            if task["status"] not in {"done", "archived", "blocked"}:
                entry["active_tasks"].append(task["task_id"])
            if task["profile"] not in entry["profiles"]:
                entry["profiles"].append(task["profile"])
        for entry in lanes.values():
            entry["tasks"].sort()
            entry["active_tasks"].sort()
            entry["profiles"].sort()

        blockers = [
            {
                "task_id": task["task_id"],
                "kind": task.get("block_kind"),
                "reason": task.get("block_reason") or task.get("error"),
                "retry": task["retry_metadata"],
            }
            for task in tasks.values()
            if task["status"] == "blocked"
        ]
        recovery_audit = [
            {
                **_json_object(event.get("payload")),
                "event_id": event.get("id"),
                "task_id": event.get("task_id"),
                "run_id": event.get("run_id"),
                "created_at": event.get("created_at"),
            }
            for event in facts["events"]
            if event.get("kind") == "control_plane_recovery"
        ]
        recovery_audit.sort(key=lambda item: int(item.get("event_id") or 0))
        def event_order(item: Mapping[str, Any]) -> tuple[Any, ...]:
            try:
                # task_events.id is the board-global causal cursor. Numeric
                # ordering avoids the lexical 1,10,2 bug at equal timestamps.
                return (0, int(item.get("event_id")), str(item.get("task_id")))
            except (TypeError, ValueError):
                return (
                    1,
                    int(item.get("timestamp") or 0),
                    str(item.get("event_id") or ""),
                    str(item.get("task_id") or ""),
                )

        envelopes.sort(key=event_order)
        source_digest = hashlib.sha256(_canonical_json(facts).encode("utf-8")).hexdigest()
        projection = {
            "schema_version": PROJECTION_SCHEMA_VERSION,
            "projection": PROJECTION_NAME,
            "source_of_truth": "kanban",
            "board_id": self.board,
            "revision": source_digest,
            "generated_at": max(clocks, default=0),
            "last_event_id": envelopes[-1]["event_id"] if envelopes else None,
            "last_event": envelopes[-1] if envelopes else None,
            "active_lanes": sorted(lane for lane, item in lanes.items() if item["active_tasks"]),
            "lanes": dict(sorted(lanes.items())),
            "tasks": dict(sorted(tasks.items())),
            "workers": dict(sorted(workers.items(), key=lambda item: int(item[0]))),
            "events": envelopes,
            "blockers": blockers,
            "recovery_audit": recovery_audit,
            "routing": {
                task_id: {
                    "profile": task["profile"],
                    "lane": task["lane"],
                    "destination_thread_id": task["destination_thread_id"],
                    "fallback_used": task["route_fallback_used"],
                    "reason": task["route_reason"],
                }
                for task_id, task in sorted(tasks.items())
            },
        }
        if persist:
            _atomic_json_if_changed(self.cache_path, projection)
        return projection

    def load_cache(self) -> dict[str, Any]:
        value = json.loads(self.cache_path.read_text(encoding="utf-8"))
        if not isinstance(value, Mapping) or value.get("schema_version") != PROJECTION_SCHEMA_VERSION:
            raise ValueError("unsupported TradingResearchLoop projection cache")
        return dict(value)


def rebuild_trading_research_loop(
    conn: sqlite3.Connection,
    *,
    board: str = TRADING_BOARD,
    cache_path: Optional[Path] = None,
    policy: Any = None,
    persist: bool = True,
) -> dict[str, Any]:
    return TradingResearchLoopV2(
        conn, board=board, cache_path=cache_path, policy=policy
    ).rebuild(persist=persist)


def _validated_legacy_annotations(source: Mapping[str, Any]) -> dict[str, Any]:
    nested = source.get("migration")
    if isinstance(nested, Mapping) and isinstance(
        nested.get("legacy_annotations"), Mapping
    ):
        source = nested["legacy_annotations"]
    annotations: dict[str, Any] = {}
    loop_id = source.get("loop_id")
    if isinstance(loop_id, str) and re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", loop_id
    ):
        annotations["loop_id"] = loop_id
    goal = source.get("goal")
    if isinstance(goal, str) and goal.strip():
        annotations["goal"] = goal[:10_000]

    secret_key = re.compile(
        r"(token|secret|password|api[_-]?key|authorization|credential)", re.I
    )

    def safe_json(value: Any, *, depth: int = 0) -> Any:
        if depth > 8:
            return None
        if value is None or isinstance(value, (str, int, float, bool)):
            return value
        if isinstance(value, Mapping):
            return {
                str(key): safe_json(item, depth=depth + 1)
                for key, item in value.items()
                if not secret_key.search(str(key))
            }
        if isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
            return [safe_json(item, depth=depth + 1) for item in value]
        return None

    if isinstance(source.get("scope"), Mapping):
        annotations["scope"] = safe_json(source["scope"])
    if isinstance(source.get("hypotheses"), Sequence) and not isinstance(
        source.get("hypotheses"), (str, bytes)
    ):
        annotations["hypotheses"] = safe_json(source["hypotheses"])
    if isinstance(source.get("limits"), Mapping):
        limits = {
            str(key): value
            for key, value in source["limits"].items()
            if isinstance(value, (int, float)) and not isinstance(value, bool)
        }
        if limits:
            annotations["limits"] = limits
    return annotations


def migrate_v1_state(
    legacy_state: Mapping[str, Any], projection: Mapping[str, Any]
) -> dict[str, Any]:
    """Deterministically annotate a fresh v2 projection with legacy provenance.

    Operational status/counters are never copied: they remain derived from
    Kanban facts.  Only non-authoritative goal/scope/hypothesis annotations are
    retained for audit and a content hash makes repeated migration identical.
    Even a supplied schema-v2 cache is treated as untrusted annotation input;
    it can never replace fresh Kanban-derived state.
    """
    source_version = int(legacy_state.get("schema_version") or 1)
    if source_version not in {1, PROJECTION_SCHEMA_VERSION}:
        raise ValueError("only TradingResearchLoop v1/v2 annotations can be migrated")
    migrated = json.loads(_canonical_json(projection))
    if migrated.get("schema_version") != PROJECTION_SCHEMA_VERSION:
        raise ValueError("migration target must be a rebuilt v2 projection")
    annotations = _validated_legacy_annotations(legacy_state)
    migrated["migration"] = {
        "from_schema_version": source_version,
        "source_sha256": hashlib.sha256(_canonical_json(legacy_state).encode("utf-8")).hexdigest(),
        "legacy_annotations": annotations,
        "operational_state_imported": False,
    }
    return migrated


def migrate_v1_cache(
    legacy_path: Path,
    projection: Mapping[str, Any],
    *,
    output_path: Optional[Path] = None,
) -> dict[str, Any]:
    legacy_path = Path(legacy_path)
    legacy = json.loads(legacy_path.read_text(encoding="utf-8"))
    if not isinstance(legacy, Mapping):
        raise ValueError("legacy state must contain a JSON object")
    migrated = migrate_v1_state(legacy, projection)
    destination = Path(output_path) if output_path is not None else default_projection_path()
    _atomic_json_if_changed(destination, migrated)
    return migrated


@dataclass(frozen=True)
class RecoveryDecision:
    task_id: str
    run_id: Optional[int | str]
    action: str
    reason: str
    attempt: int
    retry_budget: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @property
    def decision_id(self) -> str:
        """Stable across projection revisions caused by unrelated events."""
        return _stable_id(
            self.task_id,
            self.run_id,
            self.action,
            self.reason,
            self.attempt,
            self.retry_budget,
        )


def plan_recovery(
    projection: Mapping[str, Any],
    *,
    now: Optional[int] = None,
    stale_after_seconds: int = 3600,
    default_retry_budget: int = 2,
    max_actions: int = 20,
    process_alive: Optional[Callable[[int], bool]] = None,
) -> list[RecoveryDecision]:
    """Return a deterministic, bounded recovery plan without mutating Kanban."""
    if max_actions < 0 or default_retry_budget < 0 or stale_after_seconds < 0:
        raise ValueError("recovery bounds must be non-negative")
    current_time = int(time.time() if now is None else now)
    tasks = projection.get("tasks", {})
    if not isinstance(tasks, Mapping):
        raise ValueError("projection.tasks must be a mapping")
    decisions: list[RecoveryDecision] = []
    for task_id, raw in sorted(tasks.items(), key=lambda item: str(item[0])):
        if len(decisions) >= max_actions:
            break
        if not isinstance(raw, Mapping):
            continue
        status = str(raw.get("status") or "")
        # Terminal facts are immutable outcomes, even when their historical
        # run metadata still carries an error such as "iteration budget
        # exhausted".  Planning recovery for them makes an otherwise-idle
        # pulse noisy and can only produce audit no-ops.
        if status in {"done", "archived"}:
            continue
        retry = raw.get("retry_metadata") if isinstance(raw.get("retry_metadata"), Mapping) else {}
        attempts = int(retry.get("attempts") or 0)
        failures = int(retry.get("consecutive_failures") or 0)
        configured_budget = retry.get("max_retries")
        budget = default_retry_budget if configured_budget is None else max(0, int(configured_budget))
        run_id = raw.get("run_id")
        dependencies = raw.get("dependency_ids") or ()
        archived_parent = next(
            (
                str(parent)
                for parent in dependencies
                if isinstance(tasks.get(str(parent)), Mapping)
                and tasks[str(parent)].get("status") == "archived"
            ),
            None,
        )
        if archived_parent and status not in {"done", "archived"}:
            decisions.append(
                RecoveryDecision(str(task_id), run_id, "repair_dependency", f"dependency {archived_parent} is archived", attempts, budget)
            )
            continue
        error = str(raw.get("error") or "")
        block_kind = str(raw.get("block_kind") or "")
        block_reason = str(raw.get("block_reason") or "").strip()
        if block_kind in {"needs_input", "capability"} and status in {"blocked", "triage"}:
            reason = block_reason or f"task is blocked for {block_kind}"
            decisions.append(
                RecoveryDecision(str(task_id), run_id, "arbitrate", reason, attempts, budget)
            )
            continue
        if "iteration" in error.casefold() and ("exhaust" in error.casefold() or "budget" in error.casefold()):
            decisions.append(
                RecoveryDecision(str(task_id), run_id, "block", "iteration budget exhausted", attempts, budget)
            )
            continue
        if block_kind == "transient" and status == "blocked":
            action = "retry" if failures < budget else "block"
            reason = block_reason or "transient blocker"
            decisions.append(
                RecoveryDecision(str(task_id), run_id, action, reason, attempts, budget)
            )
            continue
        if status == "running":
            heartbeat = raw.get("last_heartbeat_at") or raw.get("started_at") or raw.get("created_at") or 0
            stale = stale_after_seconds > 0 and current_time - int(heartbeat) > stale_after_seconds
            pid = raw.get("worker_pid")
            dead = bool(pid is not None and process_alive is not None and not process_alive(int(pid)))
            if stale or dead:
                reason = "worker process is dead" if dead else "worker heartbeat is stale"
                action = "retry" if failures < budget else "block"
                decisions.append(RecoveryDecision(str(task_id), run_id, action, reason, attempts, budget))
            continue
        if status in {"failed", "crashed", "timed_out", "retryable"}:
            action = "retry" if failures < budget else "block"
            decisions.append(
                RecoveryDecision(str(task_id), run_id, action, f"task status is {status}", attempts, budget)
            )
    return decisions


def _existing_recovery_result(
    conn: sqlite3.Connection, decision: RecoveryDecision
) -> Optional[dict[str, Any]]:
    rows = _rows(
        conn,
        "SELECT id, payload FROM task_events "
        "WHERE task_id = ? AND kind = 'control_plane_recovery' ORDER BY id DESC",
        (decision.task_id,),
    )
    for row in rows:
        payload = _json_object(row.get("payload"))
        if payload.get("decision_id") == decision.decision_id and payload.get("outcome") != "failed":
            return {
                **payload,
                "event_id": row.get("id"),
                "idempotent_replay": True,
            }
    return None


def _record_recovery_result(
    conn: sqlite3.Connection,
    decision: RecoveryDecision,
    *,
    outcome: str,
    mutated: bool,
    detail: Optional[str] = None,
) -> dict[str, Any]:
    from hermes_cli import kanban_db as kb

    try:
        audit_run_id = int(decision.run_id) if decision.run_id is not None else None
    except (TypeError, ValueError):
        audit_run_id = None

    payload = {
        "decision_id": decision.decision_id,
        "action": decision.action,
        "reason": decision.reason,
        "attempt": decision.attempt,
        "retry_budget": decision.retry_budget,
        "outcome": outcome,
        "mutated": bool(mutated),
        "detail": detail,
        "planner": "trading_control_plane",
    }
    with kb.write_txn(conn):
        kb._append_event(  # native event journal; intentionally no second store
            conn,
            decision.task_id,
            "control_plane_recovery",
            payload,
            run_id=audit_run_id,
        )
        event_id = conn.execute("SELECT last_insert_rowid()").fetchone()[0]
    return {**payload, "event_id": event_id, "idempotent_replay": False}


def _latest_recovery_run_id(
    conn: sqlite3.Connection, task_id: str
) -> Optional[int]:
    """Return the run identity a freshly planned recovery would observe."""
    task_row = conn.execute(
        "SELECT current_run_id FROM tasks WHERE id = ?", (task_id,)
    ).fetchone()
    if task_row is None:
        return None
    current_run_id = task_row["current_run_id"]
    if current_run_id is not None:
        return int(current_run_id)
    latest_run = conn.execute(
        "SELECT id FROM task_runs WHERE task_id = ? ORDER BY id DESC LIMIT 1",
        (task_id,),
    ).fetchone()
    return int(latest_run["id"]) if latest_run is not None else None


def apply_recovery_plan(
    conn: sqlite3.Connection,
    decisions: Sequence[RecoveryDecision],
) -> list[dict[str, Any]]:
    """Apply a bounded plan through native Kanban transitions.

    The dispatcher remains the sole owner of running-worker retry/reclaim and
    dispatch.  For a running stale/dead task, ``retry`` is recorded as
    ``delegated_to_dispatcher``; this pulse never spawns or reclaims beside the
    dispatcher.  Mutations are limited to native idempotent transitions:
    ``unblock_task`` for an already-blocked retry, ``block_task`` for a ready
    task whose retry cap is exhausted, and ``unlink_tasks`` for an archived
    dependency.  A running task is always audit-only so its claim and worker
    remain under the dispatcher's ownership, including at the retry cap.
    Every decision is journaled in ``task_events`` with a stable decision id.
    """
    from hermes_cli import kanban_db as kb

    results: list[dict[str, Any]] = []
    for decision in decisions:
        existing = _existing_recovery_result(conn, decision)
        if existing is not None:
            results.append(existing)
            continue
        task = kb.get_task(conn, decision.task_id)
        if task is None:
            results.append(
                _record_recovery_result(
                    conn, decision, outcome="noop", mutated=False, detail="task_missing"
                )
            )
            continue
        if decision.run_id is not None:
            latest_run_id = _latest_recovery_run_id(conn, decision.task_id)
            if str(decision.run_id) != str(latest_run_id):
                results.append(
                    _record_recovery_result(
                        conn,
                        decision,
                        outcome="stale_decision",
                        mutated=False,
                        detail=(
                            f"planned_run_id={decision.run_id}; "
                            f"latest_run_id={latest_run_id}"
                        ),
                    )
                )
                continue
        try:
            mutated = False
            outcome = "noop"
            detail: Optional[str] = None
            if decision.action == "arbitrate":
                outcome = "awaiting_human_arbitration"
                detail = task.block_kind or "needs_input"
            elif decision.action == "repair_dependency":
                match = re.search(r"dependency\s+([^\s]+)\s+is archived", decision.reason)
                parent_id = match.group(1) if match else ""
                expected_run_id = (
                    int(decision.run_id)
                    if decision.run_id is not None
                    else None
                )
                mutated = bool(
                    parent_id
                    and kb.unlink_tasks(
                        conn,
                        parent_id,
                        decision.task_id,
                        expected_latest_run_id=expected_run_id,
                    )
                )
                if mutated:
                    outcome = "dependency_repaired"
                elif expected_run_id is not None and str(
                    _latest_recovery_run_id(conn, decision.task_id)
                ) != str(expected_run_id):
                    outcome = "stale_decision"
                    detail = (
                        f"planned_run_id={decision.run_id}; latest_run_id="
                        f"{_latest_recovery_run_id(conn, decision.task_id)}"
                    )
                else:
                    outcome = "noop"
                if detail is None:
                    detail = parent_id or "archived_dependency_not_identified"
            elif decision.action == "retry":
                if task.status in {"blocked", "scheduled"}:
                    expected_run_id = (
                        int(decision.run_id)
                        if decision.run_id is not None
                        else None
                    )
                    mutated = kb.unblock_task(
                        conn,
                        decision.task_id,
                        expected_latest_run_id=expected_run_id,
                    )
                    if mutated:
                        outcome = "released_to_dispatcher"
                    elif expected_run_id is not None:
                        latest_run_id = _latest_recovery_run_id(
                            conn, decision.task_id
                        )
                        outcome = "stale_decision"
                        detail = (
                            f"planned_run_id={decision.run_id}; "
                            f"latest_run_id={latest_run_id}"
                        )
                    else:
                        outcome = "noop"
                elif task.status == "running":
                    # release_stale_claims/dispatcher owns termination and the
                    # subsequent claim; never create a parallel retry here.
                    outcome = "delegated_to_dispatcher"
                    detail = "running claim left intact"
                elif task.status in {"ready", "todo"}:
                    outcome = "delegated_to_dispatcher"
                    detail = f"task already {task.status}"
                else:
                    detail = f"status {task.status} is not retryable"
            elif decision.action == "block":
                if task.status == "running":
                    outcome = "delegated_to_dispatcher"
                    detail = "retry cap exhausted; running claim left intact"
                elif task.status == "ready":
                    mutated = kb.block_task(
                        conn,
                        decision.task_id,
                        reason=decision.reason,
                        kind="transient",
                    )
                    outcome = "retry_cap_blocked" if mutated else "noop"
                elif task.status in {"blocked", "triage"}:
                    outcome = "retry_cap_blocked"
                    detail = f"task already {task.status}"
                else:
                    detail = f"status {task.status} cannot be blocked"
            else:
                raise ValueError(f"unknown recovery action: {decision.action}")
            results.append(
                _record_recovery_result(
                    conn,
                    decision,
                    outcome=outcome,
                    mutated=mutated,
                    detail=detail,
                )
            )
        except Exception as exc:
            results.append(
                _record_recovery_result(
                    conn,
                    decision,
                    outcome="failed",
                    mutated=False,
                    detail=f"{type(exc).__name__}: {exc}"[:500],
                )
            )
    return results


def _purge_delivered_terminal_subscriptions(
    conn: sqlite3.Connection,
    task_id: str,
) -> tuple[int, int]:
    """Atomically purge only terminal subscriptions with no pending delivery.

    A completion and its event are committed together by native Kanban.  The
    immediate transaction below serializes with both that writer and gateway
    lease acquisition, then rechecks the durable cursor and all lease fields
    before deleting.  Consequently a pulse cannot remove a subscription in
    the gap between a notifier read and lease/ACK.
    """
    from hermes_cli import kanban_db as kb

    removed = 0
    retained = 0
    for sub in kb.list_notify_subs(conn, task_id=task_id):
        key = (
            task_id,
            sub["platform"],
            sub["chat_id"],
            sub.get("thread_id") or "",
        )
        with kb.write_txn(conn):
            row = conn.execute(
                "SELECT delivery_claim_token, delivery_claim_expires, "
                "delivery_claim_cursor FROM kanban_notify_subs "
                "WHERE task_id = ? AND platform = ? AND chat_id = ? AND thread_id = ?",
                key,
            ).fetchone()
            if row is None:
                continue
            _cursor, unseen = kb.unseen_events_for_sub(
                conn,
                task_id=task_id,
                platform=sub["platform"],
                chat_id=sub["chat_id"],
                thread_id=sub.get("thread_id") or None,
                kinds=NOTIFICATION_EVENT_KINDS,
            )
            leased = any(
                row[name] is not None
                for name in (
                    "delivery_claim_token",
                    "delivery_claim_expires",
                    "delivery_claim_cursor",
                )
            )
            if unseen or leased:
                retained += 1
                continue
            cursor = conn.execute(
                "DELETE FROM kanban_notify_subs "
                "WHERE task_id = ? AND platform = ? AND chat_id = ? AND thread_id = ?",
                key,
            )
            removed += int(cursor.rowcount > 0)
    return removed, retained


def pulse_control_plane(
    conn: sqlite3.Connection,
    config: Mapping[str, Any],
    *,
    board: str = TRADING_BOARD,
    cache_path: Optional[Path] = None,
    policy: Any = None,
    now: Optional[int] = None,
    max_recovery_actions: int = 20,
) -> dict[str, Any]:
    """Run one bounded sync/recovery pulse without owning dispatch.

    Recovery may change Kanban task/link state through native transitions, but
    it never claims, spawns, or reclaims a running worker. Those operations
    remain exclusively owned by the existing dispatcher. The projection is
    rebuilt after mutations so the persisted cache contains the recovery audit
    event and resulting task state from the same pulse.
    """
    resolved_policy = policy if policy is not None else _resolve_policy(config, board)
    projection = rebuild_trading_research_loop(
        conn, board=board, cache_path=cache_path, policy=resolved_policy, persist=True
    )
    subscription_results: list[dict[str, Any]] = []
    try:
        from hermes_cli import kanban_db as kb
        from hermes_cli.kanban_routing import sync_task_subscription

        for task_id in sorted(projection["tasks"]):
            task = kb.get_task(conn, task_id)
            if task is None:
                continue
            if task.status in {"done", "archived"}:
                removed, retained = _purge_delivered_terminal_subscriptions(conn, task_id)
                subscription_results.append(
                    {
                        "task_id": task_id,
                        "action": (
                            "terminal_pending"
                            if retained
                            else "purged_terminal" if removed else "terminal_ignored"
                        ),
                        "removed": removed,
                    }
                )
                continue
            projected = projection["tasks"][task_id]
            # Native Task deliberately has no Trading-specific ``lane`` or
            # ``correlation_id`` columns.  Supply the derived facts as the
            # routing contract's mapping shape instead of mutating Kanban's
            # generic schema or parsing the body again in the router.
            routed_task = {
                "id": task.id,
                "assignee": projected["profile"],
                "lane": projected["lane"],
                "current_run_id": projected["run_id"],
                "correlation_id": projected["correlation_id"],
            }
            try:
                result = sync_task_subscription(conn, routed_task, resolved_policy)
            except ValueError as exc:
                subscription_results.append(
                    {"task_id": task_id, "action": "rejected", "error": str(exc)}
                )
                continue
            subscription_results.append(dict(result) if isinstance(result, Mapping) else {"task_id": task_id, "result": result})
    except ImportError as exc:
        subscription_results.append({"status": "routing_unavailable", "error": str(exc)})
    recovery_cfg = config.get("trading_control_plane", {}).get("recovery", {}) if isinstance(config.get("trading_control_plane"), Mapping) else {}
    if not isinstance(recovery_cfg, Mapping):
        raise ValueError("trading_control_plane.recovery must be a mapping")
    apply_recovery = recovery_cfg.get("apply", False)
    if not isinstance(apply_recovery, bool):
        raise ValueError("trading_control_plane.recovery.apply must be true or false")
    configured_max = max(0, int(recovery_cfg.get("max_actions", 20)))
    action_limit = min(max(0, int(max_recovery_actions)), configured_max)
    recovery = plan_recovery(
        projection,
        now=now,
        stale_after_seconds=int(recovery_cfg.get("stale_after_seconds", 3600)),
        default_retry_budget=int(recovery_cfg.get("retry_budget", 2)),
        max_actions=action_limit,
    )
    recovery_results = (
        apply_recovery_plan(conn, recovery)
        if apply_recovery
        else []
    )
    # Routing cleanup and recovery both write native facts. Rebuild once more
    # so the returned and persisted projection cannot lag the authoritative DB.
    projection = rebuild_trading_research_loop(
        conn, board=board, cache_path=cache_path, policy=resolved_policy, persist=True
    )
    return {
        "board": board,
        "revision": projection["revision"],
        "projection": projection,
        "subscriptions": subscription_results,
        "recovery_plan": [decision.to_dict() for decision in recovery],
        "recovery_results": recovery_results,
    }


# Short aliases used by operations code and downstream integrations.
sync_control_plane = pulse_control_plane
TradingResearchLoopProjection = TradingResearchLoopV2
