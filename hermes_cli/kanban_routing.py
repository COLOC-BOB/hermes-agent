"""Declarative, board-scoped Kanban routing policy.

The policy is deliberately transport agnostic.  It resolves a logical Kanban
lane/event/profile to a destination thread and emits ordinary gateway
``profile_routes`` for the inbound direction.  Telegram delivery remains in
the gateway adapter; this module only updates durable Kanban subscriptions.
"""

from __future__ import annotations

from contextlib import nullcontext
from dataclasses import dataclass
import json
import logging
import re
import sqlite3
import time
from typing import Any, Mapping, Optional


logger = logging.getLogger(__name__)


class BoardRoutingPolicyError(ValueError):
    """An enabled board policy is unsafe or structurally invalid."""


def _token(value: Any) -> str:
    """Return a stable comparison token for lanes, events, and profiles."""
    return re.sub(r"[^a-z0-9.]+", "_", str(value or "").strip().casefold()).strip("_")


@dataclass(frozen=True)
class RouteDecision:
    thread_id: Optional[str]
    profile: Optional[str]
    lane: Optional[str]
    fallback_used: bool
    reason: str


@dataclass(frozen=True)
class _DeskRoute:
    lane: str
    thread_id: str
    profile: str
    lane_aliases: tuple[str, ...] = ()
    event_types: tuple[str, ...] = ()
    profile_default: bool = False
    executive: bool = False
    inbound: bool = True
    name: str = ""


@dataclass(frozen=True)
class BoardRoutingPolicy:
    board: str
    routes: tuple[_DeskRoute, ...]
    allowed_profiles: frozenset[str]
    fallback: RouteDecision
    platform: str = "telegram"
    chat_id: Optional[str] = None
    notifier_profile: Optional[str] = None
    enabled: bool = True

    def resolve_outbound(
        self,
        lane: Optional[str] = None,
        event_type: Optional[str] = None,
        profile: Optional[str] = None,
    ) -> RouteDecision:
        """Resolve with strict lane > event type > profile > fallback priority."""
        lane_key = _token(lane)
        if lane_key:
            for route in self.routes:
                candidates = {_token(route.lane), *(_token(v) for v in route.lane_aliases)}
                if lane_key in candidates:
                    return RouteDecision(
                        route.thread_id, route.profile, route.lane, False,
                        f"lane:{lane_key}",
                    )

        event_key = _token(event_type)
        if event_key:
            for route in self.routes:
                if event_key in {_token(v) for v in route.event_types}:
                    return RouteDecision(
                        route.thread_id, route.profile, route.lane, False,
                        f"event_type:{event_key}",
                    )

        profile_key = _token(profile)
        if profile_key:
            for route in self.routes:
                if route.profile_default and _token(route.profile) == profile_key:
                    return RouteDecision(
                        route.thread_id, route.profile, route.lane, False,
                        f"profile:{profile_key}",
                    )

        return RouteDecision(
            self.fallback.thread_id,
            self.fallback.profile,
            self.fallback.lane,
            True,
            "fallback:no_matching_route",
        )

    def validate_profile(self, profile: Optional[str]) -> Optional[str]:
        """Validate a worker against this board's allowlist.

        Unassigned cards remain valid so triage/dependency staging still works.
        Once a profile is present, configured policies fail closed.
        """
        if profile is None or not str(profile).strip():
            return None
        from hermes_cli.profiles import normalize_profile_name, validate_profile_name

        normalized = normalize_profile_name(str(profile))
        validate_profile_name(normalized)
        if self.enabled and self.allowed_profiles and normalized not in self.allowed_profiles:
            raise ValueError(
                f"profile {normalized!r} is not allowed on board {self.board!r}; "
                f"allowed profiles: {', '.join(sorted(self.allowed_profiles))}"
            )
        return normalized

    def inbound_routes(self) -> list[dict[str, Any]]:
        """Generate gateway ``profile_routes`` from the same desk table."""
        result: list[dict[str, Any]] = []
        for route in self.routes:
            if not route.inbound:
                continue
            item: dict[str, Any] = {
                "name": route.name or f"{self.board}-{route.lane}",
                "platform": self.platform,
                "profile": route.profile,
                "lane": route.lane,
                "thread_id": route.thread_id,
                "enabled": self.enabled,
            }
            if self.chat_id:
                item["chat_id"] = self.chat_id
            result.append(item)
        return result

    def resolve_inbound(
        self,
        thread_id: Any,
        profile: Optional[str] = None,
    ) -> RouteDecision:
        """Resolve topic -> canonical lane/profile from the same desk table."""
        thread_key = str(thread_id or "").strip()
        profile_key = _token(profile)
        for route in self.routes:
            if route.thread_id != thread_key:
                continue
            if profile_key and _token(route.profile) != profile_key:
                continue
            return RouteDecision(
                route.thread_id,
                route.profile,
                route.lane,
                False,
                f"inbound_thread:{thread_key}",
            )
        return RouteDecision(
            self.fallback.thread_id,
            self.fallback.profile,
            self.fallback.lane,
            True,
            f"fallback:unknown_inbound_thread:{thread_key or 'missing'}",
        )

    def is_executive(self, decision: RouteDecision) -> bool:
        """Return whether a decision explicitly selected an executive desk."""
        if decision.fallback_used or not decision.reason.startswith(("lane:", "event_type:")):
            return False
        for route in self.routes:
            if route.thread_id == decision.thread_id and route.lane == decision.lane:
                return route.executive
        return False


def _board_configs(config: Mapping[str, Any]) -> Mapping[str, Any]:
    kanban = config.get("kanban") if isinstance(config, Mapping) else None
    routing = kanban.get("routing") if isinstance(kanban, Mapping) else None
    boards = routing.get("boards") if isinstance(routing, Mapping) else None
    return boards if isinstance(boards, Mapping) else {}


def configured_board_names(config: Mapping[str, Any]) -> tuple[str, ...]:
    """Return board names declared by defaults and operator overrides."""
    names = set(_board_configs(config))
    try:
        from hermes_cli.config import DEFAULT_CONFIG

        names.update(_board_configs(DEFAULT_CONFIG))
    except Exception:
        pass
    return tuple(sorted(str(name) for name in names if str(name).strip()))


def _merge_mapping(base: Mapping[str, Any], override: Mapping[str, Any]) -> dict[str, Any]:
    result = dict(base)
    for key, value in override.items():
        if isinstance(value, Mapping) and isinstance(result.get(key), Mapping):
            result[key] = _merge_mapping(result[key], value)  # type: ignore[arg-type]
        else:
            result[key] = value
    return result


def load_board_policy(config: Mapping[str, Any], board: str) -> BoardRoutingPolicy:
    """Load one generic board policy from merged/default config data."""
    board_name = str(board or "").strip()
    defaults: Mapping[str, Any] = {}
    try:
        from hermes_cli.config import DEFAULT_CONFIG

        candidate = _board_configs(DEFAULT_CONFIG).get(board_name)
        if isinstance(candidate, Mapping):
            defaults = candidate
    except Exception:
        pass
    override = _board_configs(config).get(board_name)
    if not isinstance(override, Mapping):
        override = {}
    raw = _merge_mapping(defaults, override)
    enabled = bool(raw.get("enabled", bool(raw)))

    routes: list[_DeskRoute] = []
    for item in raw.get("routes", ()) if isinstance(raw.get("routes", ()), (list, tuple)) else ():
        if not isinstance(item, Mapping):
            continue
        lane = _token(item.get("lane"))
        profile = _token(item.get("profile"))
        thread_id = str(item.get("thread_id") or "").strip()
        if not lane or not profile or not thread_id:
            if enabled:
                raise BoardRoutingPolicyError(
                    f"invalid enabled route on board {board_name!r}: {item!r}"
                )
            continue
        routes.append(
            _DeskRoute(
                lane=lane,
                thread_id=thread_id,
                profile=profile,
                lane_aliases=tuple(str(v) for v in item.get("lane_aliases", ()) if v),
                event_types=tuple(str(v) for v in item.get("event_types", ()) if v),
                profile_default=bool(item.get("profile_default", False)),
                executive=bool(item.get("executive", False)),
                inbound=bool(item.get("inbound", True)),
                name=str(item.get("name") or ""),
            )
        )

    fallback_raw = raw.get("fallback") if isinstance(raw.get("fallback"), Mapping) else {}
    fallback = RouteDecision(
        str(fallback_raw.get("thread_id") or "").strip() or None,
        _token(fallback_raw.get("profile")) or None,
        _token(fallback_raw.get("lane")) or None,
        True,
        str(fallback_raw.get("reason") or "fallback:no_matching_route"),
    )
    allowed = frozenset(
        _token(value)
        for value in raw.get("allowed_profiles", ())
        if _token(value)
    )
    if enabled:
        if not routes:
            raise BoardRoutingPolicyError(
                f"enabled board routing policy {board_name!r} has no routes"
            )
        if not allowed:
            raise BoardRoutingPolicyError(
                f"enabled board routing policy {board_name!r} has no allowed_profiles"
            )
        if not fallback.thread_id or not fallback.profile or not fallback.lane:
            raise BoardRoutingPolicyError(
                f"enabled board routing policy {board_name!r} has no explicit fallback"
            )
        lanes = [route.lane for route in routes]
        threads = [route.thread_id for route in routes]
        if len(lanes) != len(set(lanes)) or len(threads) != len(set(threads)):
            raise BoardRoutingPolicyError(
                f"enabled board routing policy {board_name!r} has duplicate lane/thread"
            )
        undeclared = {route.profile for route in routes} - allowed
        if fallback.profile not in allowed:
            undeclared.add(fallback.profile)
        if undeclared:
            raise BoardRoutingPolicyError(
                f"board routing policy {board_name!r} routes to undeclared profiles: "
                + ", ".join(sorted(undeclared))
            )
        executive_threads = {route.thread_id for route in routes if route.executive}
        if fallback.thread_id in executive_threads:
            raise BoardRoutingPolicyError(
                f"board routing policy {board_name!r} fallback cannot target executive/QG"
            )
    return BoardRoutingPolicy(
        board=board_name,
        routes=tuple(routes),
        allowed_profiles=allowed,
        fallback=fallback,
        platform=str(raw.get("platform") or "telegram").strip().casefold(),
        chat_id=str(raw.get("chat_id") or "").strip() or None,
        notifier_profile=_token(raw.get("notifier_profile")) or None,
        enabled=enabled,
    )


def _task_field(task: Any, name: str, default: Any = None) -> Any:
    if isinstance(task, Mapping):
        value = task.get(name, default)
        metadata = task.get("metadata")
    else:
        value = getattr(task, name, default)
        metadata = getattr(task, "metadata", None)
    if value is default and isinstance(metadata, Mapping):
        return metadata.get(name, default)
    return value


def _encode_metadata(metadata: Mapping[str, Any]) -> str:
    clean = {
        str(key): value
        for key, value in metadata.items()
        if value is not None and isinstance(value, (str, int, float, bool))
    }
    return json.dumps(clean, sort_keys=True, separators=(",", ":"))


def sync_task_subscription(
    conn: sqlite3.Connection,
    task: Any,
    policy: BoardRoutingPolicy,
    *,
    subscription_key: Optional[tuple[str, str, str]] = None,
) -> dict[str, Any]:
    """Atomically route a task's Telegram subscription to its specialist desk.

    The original chat remains the delivery authority, but an origin/QG thread
    is replaced by the resolved desk thread.  The operation is idempotent and
    carries task/run/correlation/lane/destination identity in delivery metadata.
    QG is created only for an explicitly selected executive route; fallback or
    profile-only selection can never turn it into a universal sink.
    """
    task_id = str(_task_field(task, "id", _task_field(task, "task_id", "")) or "").strip()
    if not task_id:
        raise ValueError("task id is required to sync a routing subscription")
    profile = policy.validate_profile(_task_field(task, "assignee", _task_field(task, "profile")))
    lane = _task_field(task, "lane", _task_field(task, "current_step_key"))
    event_type = _task_field(task, "event_type")
    decision = policy.resolve_outbound(lane=lane, event_type=event_type, profile=profile)
    result: dict[str, Any] = {
        "task_id": task_id,
        "board": policy.board,
        "thread_id": decision.thread_id,
        "profile": decision.profile,
        "lane": decision.lane,
        "fallback_used": decision.fallback_used,
        "reason": decision.reason,
        "created": 0,
        "removed": 0,
        "updated": 0,
    }
    if not policy.enabled:
        result["action"] = "policy_disabled"
        return result
    if not decision.thread_id:
        result["action"] = "no_destination"
        logger.warning("Kanban route has no destination: %s", result)
        return result

    # QG/CIO is summary-only.  A profile default (including orchestrator) or
    # fallback is insufficient authority to create an executive subscription.
    is_executive = policy.is_executive(decision)
    destination_is_executive = any(
        route.executive and route.thread_id == decision.thread_id
        for route in policy.routes
    )

    run_id = _task_field(task, "current_run_id", _task_field(task, "run_id"))
    correlation_id = _task_field(task, "correlation_id", _task_field(task, "idempotency_key")) or task_id
    identity = {
        "task_id": task_id,
        "run_id": run_id,
        "correlation_id": str(correlation_id),
        "lane": decision.lane,
        "destination_thread_id": decision.thread_id,
        "routing_reason": decision.reason,
        "routing_fallback_used": decision.fallback_used,
        "routing_origin": "kanban",
        "routing_profile": decision.profile,
    }

    # Participate in an outer write_txn/savepoint without committing it.
    # sqlite3.Connection.__exit__ commits the whole active transaction, so it
    # is only safe when this function entered with no transaction of its own.
    transaction = nullcontext(conn) if conn.in_transaction else conn
    with transaction:
        # Acquire SQLite's writer lock before sampling MAX(task_events.id).
        # This makes the cursor snapshot and destination insert one atomic
        # operation even when a worker completes concurrently.
        conn.execute(
            "UPDATE kanban_notify_subs SET last_event_id = last_event_id "
            "WHERE task_id = ? AND lower(platform) = ?",
            (task_id, policy.platform),
        )
        cursor_row = conn.execute(
            "SELECT COALESCE(MAX(id), 0) AS cursor FROM task_events WHERE task_id = ?",
            (task_id,),
        ).fetchone()
        current_event_cursor = int(cursor_row["cursor"] if cursor_row is not None else 0)
        rows = conn.execute(
            "SELECT * FROM kanban_notify_subs WHERE task_id = ? AND lower(platform) = ?",
            (task_id, policy.platform),
        ).fetchall()
        subscriptions = [dict(row) for row in rows]
        if subscription_key is not None:
            key_platform, key_chat_id, key_thread_id = subscription_key
            subscriptions = [
                sub
                for sub in subscriptions
                if str(sub.get("platform") or "").casefold()
                == str(key_platform or "").casefold()
                and str(sub.get("chat_id") or "") == str(key_chat_id or "")
                and str(sub.get("thread_id") or "") == str(key_thread_id or "")
            ]

        # Never move an actively leased row to another destination. The
        # sender may already be performing the external side effect; deleting
        # its source row would invalidate the ACK and allow an immediate
        # second send from the new destination. Expired claims are safe to
        # reconcile because their durable cursor was never advanced.
        now = int(time.time())
        if any(
            sub.get("delivery_claim_token")
            and (
                sub.get("delivery_claim_expires") is None
                or int(sub["delivery_claim_expires"]) > now
            )
            for sub in subscriptions
        ):
            result["action"] = "delivery_in_flight"
            return result

        if destination_is_executive and not is_executive:
            # Remove any origin-QG subscription so detailed output cannot leak.
            cur = conn.execute(
                "DELETE FROM kanban_notify_subs WHERE task_id = ? "
                "AND lower(platform) = ? AND thread_id = ?",
                (task_id, policy.platform, decision.thread_id),
            )
            result["removed"] = int(cur.rowcount or 0)
            result["action"] = "executive_only_skipped"
            logger.warning("Kanban QG route refused for non-executive event: %s", result)
            return result

        # With no origin row, an explicitly configured policy chat can still
        # establish the durable subscription.  It starts caught up, exactly
        # like add_notify_sub(), so historical events are never replayed.
        created_without_origin = not subscriptions and subscription_key is None
        if created_without_origin and policy.chat_id:
            subscriptions = [{
                "platform": policy.platform,
                "chat_id": policy.chat_id,
                "chat_type": "group",
                "thread_id": "",
                "user_id": None,
                "notifier_profile": policy.notifier_profile,
                "delivery_metadata": None,
                "created_at": now,
                "last_event_id": current_event_cursor,
            }]
        if not subscriptions:
            result["action"] = "no_origin_subscription"
            return result

        for sub in subscriptions:
            chat_id = str(sub.get("chat_id") or policy.chat_id or "")
            old_thread = str(sub.get("thread_id") or "")
            if not chat_id:
                continue
            raw_metadata = sub.get("delivery_metadata")
            if isinstance(raw_metadata, str):
                try:
                    metadata = json.loads(raw_metadata) or {}
                except Exception:
                    metadata = {}
            elif isinstance(raw_metadata, Mapping):
                metadata = dict(raw_metadata)
            else:
                metadata = {}
            # Capture the canonical source once.  Later desk-to-desk reroutes
            # retain these values while destination_thread_id follows the
            # current decision.
            metadata.setdefault("originating_chat_id", chat_id)
            metadata.setdefault("originating_thread_id", old_thread)
            metadata.update(identity)
            existing = conn.execute(
                "SELECT last_event_id FROM kanban_notify_subs "
                "WHERE task_id = ? AND platform = ? AND chat_id = ? AND thread_id = ?",
                (task_id, policy.platform, chat_id, decision.thread_id),
            ).fetchone()
            cursor = max(
                int(sub.get("last_event_id") or 0),
                int(existing["last_event_id"] if existing is not None else 0),
            )
            encoded_metadata = _encode_metadata(metadata)
            if existing is not None:
                # Preserve any in-flight durable delivery lease. REPLACE
                # deletes/reinserts the row and would erase its claim token,
                # allowing a second watcher to send concurrently.
                conn.execute(
                    "UPDATE kanban_notify_subs SET chat_type = COALESCE(?, chat_type), "
                    "user_id = COALESCE(?, user_id), "
                    "notifier_profile = COALESCE(?, notifier_profile), "
                    "delivery_metadata = ?, "
                    "last_event_id = CASE WHEN last_event_id < ? THEN ? ELSE last_event_id END "
                    "WHERE task_id = ? AND platform = ? AND chat_id = ? AND thread_id = ?",
                    (
                        sub.get("chat_type"), sub.get("user_id"),
                        sub.get("notifier_profile") or policy.notifier_profile,
                        encoded_metadata, cursor, cursor, task_id, policy.platform,
                        chat_id, decision.thread_id,
                    ),
                )
            else:
                conn.execute(
                    """
                    INSERT INTO kanban_notify_subs
                        (task_id, platform, chat_id, chat_type, thread_id, user_id,
                         notifier_profile, delivery_metadata, created_at, last_event_id)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        task_id, policy.platform, chat_id, sub.get("chat_type"),
                        decision.thread_id, sub.get("user_id"),
                        sub.get("notifier_profile") or policy.notifier_profile,
                        encoded_metadata, int(sub.get("created_at") or time.time()),
                        cursor,
                    ),
                )
            if old_thread != decision.thread_id:
                cur = conn.execute(
                    "DELETE FROM kanban_notify_subs WHERE task_id = ? "
                    "AND platform = ? AND chat_id = ? AND thread_id = ?",
                    (task_id, policy.platform, chat_id, old_thread),
                )
                result["removed"] += int(cur.rowcount or 0)
                result["created"] += 1
            else:
                result["updated"] += 1
    result["action"] = "routed"
    return result
