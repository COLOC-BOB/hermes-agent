"""Kanban board watcher methods for GatewayRunner.

Extracted verbatim from ``gateway/run.py`` (god-file decomposition Phase 3).
These are the background-loop methods that subscribe to kanban boards, deliver
notifications/artifacts, and drive the multi-agent dispatcher. They use only
``self`` state, so they live on a mixin that ``GatewayRunner`` inherits — the
``self._kanban_*`` call sites resolve identically via the MRO, making this a
behavior-neutral move that lifts ~1,000 LOC out of run.py.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import sqlite3
import time
from pathlib import Path
from typing import Any, Callable, Optional

from agent.i18n import t

# Match the logger run.py uses (logging.getLogger(__name__) where __name__ ==
# "gateway.run") so extracted log records keep their original logger name.
logger = logging.getLogger("gateway.run")
MAX_SEND_FAILURES = 12
_KANBAN_IMAGE_EXTS = {".png", ".jpg", ".jpeg", ".gif", ".webp"}
_KANBAN_VIDEO_EXTS = {".mp4", ".mov", ".avi", ".mkv", ".webm", ".3gp"}


def _kanban_subscriber_hash(sub: dict[str, Any]) -> str:
    """Return a stable, non-reversible notification-subscriber identity."""
    identity = "\0".join(
        (
            str(sub.get("platform") or "").casefold(),
            str(sub.get("chat_id") or ""),
            str(sub.get("thread_id") or ""),
            str(sub.get("notifier_profile") or "").casefold(),
        )
    )
    return hashlib.sha256(identity.encode("utf-8")).hexdigest()


def _kanban_subscription_route_task(
    conn: sqlite3.Connection,
    kb: Any,
    task: Any,
    subscription: dict[str, Any],
) -> dict[str, Any]:
    """Build the same durable routing identity used by the control pulse.

    Legacy tasks often have no native ``current_step_key`` and terminal or
    blocked tasks clear ``current_run_id``. Preserve the already-derived lane
    from subscription metadata and recover the latest run identity so the
    gateway watcher cannot oscillate the row against the Kanban projection.
    """
    raw_metadata = subscription.get("delivery_metadata")
    metadata = dict(raw_metadata) if isinstance(raw_metadata, dict) else {}
    run_id = getattr(task, "current_run_id", None) or metadata.get("run_id")
    if run_id is None:
        latest = kb.latest_run(conn, str(task.id))
        run_id = latest.id if latest is not None else None
    lane = getattr(task, "current_step_key", None) or metadata.get("lane")
    return {
        "id": task.id,
        "assignee": task.assignee,
        "lane": lane,
        "current_step_key": lane,
        "current_run_id": run_id,
        "idempotency_key": task.idempotency_key,
        "correlation_id": metadata.get("correlation_id"),
    }


def _kanban_delivery_receipt(
    *,
    sub: dict[str, Any],
    event: Any,
    task: Any,
    metadata: dict[str, Any],
    message_id: Any,
    sent_at: int,
    artifact_outcome: dict[str, Any],
) -> dict[str, Any]:
    """Build the redacted receipt persisted atomically by the Kanban ACK."""
    return {
        "delivery_id": str(metadata["delivery_id"]),
        "subscriber_hash": str(metadata["subscriber_hash"]),
        "event_id": int(event.id),
        "kind": str(event.kind),
        "run_id": getattr(event, "run_id", None),
        "correlation_id": str(
            metadata.get("correlation_id") or sub.get("task_id") or ""
        ),
        "profile": (
            metadata.get("routing_profile")
            or (getattr(task, "assignee", None) if task is not None else None)
            or sub.get("notifier_profile")
        ),
        "lane": metadata.get("lane"),
        "platform": str(sub.get("platform") or "").casefold(),
        "destination_thread_id": str(
            metadata.get("destination_thread_id")
            or sub.get("thread_id")
            or ""
        ),
        "transport_message_id": (
            str(message_id) if message_id is not None else None
        ),
        "sent_at": int(sent_at),
        "artifacts": artifact_outcome,
    }


def _kanban_send_result_is_ambiguous(result: Any) -> bool:
    """Return whether a failed send may already have reached the transport."""
    if getattr(result, "success", True) is not False:
        return False
    if getattr(result, "retryable", False) is True:
        return False
    marker = " ".join(
        (
            str(getattr(result, "error_kind", None) or ""),
            str(getattr(result, "error", None) or ""),
        )
    ).casefold()
    return "timeout" in marker or "timed out" in marker


def _kanban_unknown_delivery_receipt(
    *,
    sub: dict[str, Any],
    event: Any,
    task: Any,
    metadata: dict[str, Any],
    observed_at: int,
    error_kind: str,
    artifact_manifest: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    """Build a redacted, non-ACK receipt for an ambiguous send outcome."""
    receipt = _kanban_delivery_receipt(
        sub=sub,
        event=event,
        task=task,
        metadata=metadata,
        message_id=None,
        sent_at=observed_at,
        artifact_outcome=artifact_manifest or {
            "attempted": 0, "delivered": 0, "failed": 0, "items": [],
        },
    )
    receipt.pop("sent_at", None)
    receipt.update(
        {
            "status": "delivery_unknown",
            "observed_at": int(observed_at),
            "error_kind": str(error_kind),
            "retryable": False,
        }
    )
    return receipt


def _kanban_inflight_delivery_receipt(
    *,
    sub: dict[str, Any],
    event: Any,
    task: Any,
    metadata: dict[str, Any],
    observed_at: int,
    artifact_manifest: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    """Build the durable delivery intent persisted before transport I/O."""
    receipt = _kanban_delivery_receipt(
        sub=sub,
        event=event,
        task=task,
        metadata=metadata,
        message_id=None,
        sent_at=observed_at,
        artifact_outcome=artifact_manifest or {
            "attempted": 0, "delivered": 0, "failed": 0, "items": [],
        },
    )
    receipt.pop("sent_at", None)
    receipt.update(
        {
            "status": "delivery_inflight",
            "observed_at": int(observed_at),
        }
    )
    return receipt


def _kanban_artifact_admission(
    adapter: Any,
    event_payload: Optional[dict[str, Any]],
    task: Any,
) -> tuple[list[str], dict[str, Any], set[int]]:
    """Resolve delivery candidates and tombstone rejected declarations.

    Paths explicitly declared on the completion event are an input contract:
    missing or unsafe files remain represented by redacted ``index``/``kind``
    identities and fail admission. Paths merely discovered in prose keep the
    legacy best-effort skip behavior.
    """
    candidates: list[str] = []
    seen_safe_paths: set[str] = set()
    manifest_items: list[dict[str, Any]] = []
    declared_indices: set[int] = set()
    extract_local_files = getattr(adapter, "extract_local_files", None)
    from gateway.platforms.base import BasePlatformAdapter

    def kind_for(path: str) -> str:
        try:
            ext = Path(path).suffix.lower()
        except (OSError, RuntimeError, ValueError):
            ext = ""
        return (
            "image"
            if ext in _KANBAN_IMAGE_EXTS
            else "video" if ext in _KANBAN_VIDEO_EXTS else "document"
        )

    def reject(*, kind: str, error_kind: str) -> None:
        index = len(manifest_items)
        declared_indices.add(index)
        manifest_items.append(
            {
                "index": index,
                "kind": kind,
                "status": "rejected",
                "error_kind": error_kind,
            }
        )

    def add(path: str, *, declared: bool) -> None:
        try:
            expanded = os.path.expanduser(path) if path else ""
        except (OSError, RuntimeError, ValueError):
            expanded = ""
            if declared:
                reject(kind=kind_for(path), error_kind="artifact_not_allowed")
            return
        if not expanded:
            if declared:
                reject(kind="document", error_kind="artifact_invalid")
            return
        kind = kind_for(expanded)
        if not os.path.isfile(expanded):
            if declared:
                reject(kind=kind, error_kind="artifact_missing")
            return
        safe_path = BasePlatformAdapter.validate_media_delivery_path(expanded)
        if not safe_path:
            if declared:
                reject(kind=kind, error_kind="artifact_not_allowed")
            return
        canonical_key = os.path.normcase(os.path.realpath(safe_path))
        if canonical_key in seen_safe_paths:
            return
        seen_safe_paths.add(canonical_key)
        index = len(manifest_items)
        candidates.append(safe_path)
        manifest_items.append({"index": index, "kind": kind, "status": "pending"})
        if declared:
            declared_indices.add(index)

    def add_embedded(value: Any) -> None:
        if not isinstance(value, str) or not value or not callable(extract_local_files):
            return
        try:
            paths = extract_local_files(value)[0]
        except (TypeError, ValueError):
            return
        if isinstance(paths, (list, tuple)):
            for path in paths:
                if isinstance(path, str):
                    add(path, declared=False)

    if isinstance(event_payload, dict):
        raw = event_payload.get("artifacts")
        if isinstance(raw, (list, tuple)):
            for item in raw:
                if isinstance(item, str):
                    add(item, declared=True)
                else:
                    reject(kind="document", error_kind="artifact_invalid")
        elif raw is not None:
            reject(kind="document", error_kind="artifact_invalid")
        prose_raw = event_payload.get("prose_artifacts")
        if isinstance(prose_raw, (list, tuple)):
            for item in prose_raw:
                if isinstance(item, str):
                    add(item, declared=False)
        add_embedded(event_payload.get("summary"))
    if task is not None:
        add_embedded(getattr(task, "result", None))

    failed = sum(1 for item in manifest_items if item["status"] == "rejected")
    return (
        candidates,
        {
            "attempted": len(manifest_items),
            "delivered": 0,
            "failed": failed,
            "items": manifest_items,
        },
        declared_indices,
    )


def _kanban_artifact_candidates(
    adapter: Any,
    event_payload: Optional[dict[str, Any]],
    task: Any,
) -> list[str]:
    """Resolve safe candidates for direct legacy artifact-delivery callers."""
    candidates, manifest, _declared_indices = _kanban_artifact_admission(
        adapter, event_payload, task
    )
    return [] if int(manifest.get("failed") or 0) > 0 else candidates


def _kanban_artifact_manifest(candidates: list[str]) -> dict[str, Any]:
    """Return a redacted pre-send manifest with stable item identities."""
    items = []
    for index, path in enumerate(candidates):
        ext = Path(path).suffix.lower()
        kind = (
            "image"
            if ext in _KANBAN_IMAGE_EXTS
            else "video" if ext in _KANBAN_VIDEO_EXTS else "document"
        )
        items.append({"index": index, "kind": kind, "status": "pending"})
    return {
        "attempted": len(items),
        "delivered": 0,
        "failed": 0,
        "items": items,
    }


def _resolve_auto_decompose_settings(
    load_config: Callable[[], Any],
) -> "tuple[bool, int]":
    """Resolve the live (enabled, per_tick) auto-decompose settings.

    Read fresh from config on every dispatcher tick (#49638) so that flipping
    ``kanban.auto_decompose: false`` to STOP runaway fan-out takes effect on the
    next tick instead of requiring a gateway restart. Auto-decompose is a
    safety toggle — a user who sees it create and launch tasks they didn't
    intend reaches for this flag to halt it, and a stale boot-captured value
    silently ignoring that change is the bug reported in #49638.

    Fails **safe**: if the config read raises, return ``(False, 3)`` — a
    transient read error must never re-enable a feature the user turned off,
    nor fall back to the burst-prone default-on behaviour. ``per_tick`` is
    clamped to ``>= 1``.
    """
    try:
        cfg = load_config()
    except Exception:
        return False, 3
    kcfg = cfg.get("kanban", {}) if isinstance(cfg, dict) else {}
    enabled = bool(kcfg.get("auto_decompose", True))
    try:
        per_tick = int(kcfg.get("auto_decompose_per_tick", 3) or 3)
    except (TypeError, ValueError):
        per_tick = 3
    if per_tick < 1:
        per_tick = 1
    return enabled, per_tick


def _acquire_singleton_lock(lock_path) -> "tuple[Optional[object], str]":
    """Take an exclusive, non-blocking advisory lock for the sole dispatcher.

    Only one gateway process machine-wide may run the embedded kanban
    dispatcher: concurrent dispatchers double the reclaim frequency (each
    runs its own ``release_stale_claims`` → promote → dispatch loop), double
    claim-attempt events in the event log, and — with ``wal_autocheckpoint=0`` —
    concurrent manual WAL checkpoints can corrupt index pages. The
    ``dispatch_in_gateway`` config flag is the primary control; this lock is the
    backstop that survives config drift and same-profile restart races.

    Delegates to :func:`gateway.status._try_acquire_file_lock` (``fcntl`` on
    POSIX, ``msvcrt`` on Windows) so the guard is cross-platform.

    Returns ``(handle, "held")`` on success — the caller keeps the file handle
    for the process lifetime and **must** release it via
    :func:`_release_singleton_lock` when done. ``(None, "contended")`` when
    another process holds the lock (caller must NOT dispatch). ``(None,
    "unavailable")`` when locking cannot be performed (non-POSIX filesystem
    without flock, or the status.py helpers are unimportable) — caller falls
    back to config-only control.
    """
    try:
        from gateway.status import _try_acquire_file_lock  # deferred; same package
    except ImportError:
        return None, "unavailable"
    try:
        Path(lock_path).parent.mkdir(parents=True, exist_ok=True)
        handle = open(str(lock_path), "a+", encoding="utf-8")
    except OSError:
        return None, "unavailable"
    if not _try_acquire_file_lock(handle):
        handle.close()
        return None, "contended"
    return handle, "held"


def _release_singleton_lock(handle) -> None:
    """Release a dispatcher singleton lock acquired via :func:`_acquire_singleton_lock`."""
    if handle is None:
        return
    try:
        from gateway.status import _release_file_lock
        _release_file_lock(handle)
    except Exception:
        pass
    try:
        handle.close()
    except Exception:
        pass


class GatewayKanbanWatchersMixin:
    """Kanban watcher / notifier / dispatcher loops for GatewayRunner."""

    async def _kanban_notifier_watcher(self, interval: float = 5.0) -> None:
        """Poll ``kanban_notify_subs`` and deliver terminal events to users.

        For each subscription row, fetches ``task_events`` newer than the
        stored cursor with kind in the terminal set (``completed``,
        ``blocked``, ``gave_up``, ``crashed``, ``timed_out``). Sends one
        message per new event to ``(platform, chat_id, thread_id)``,
        then advances the cursor. When a task reaches a terminal state
        (``completed`` / ``archived``), the subscription is removed.

        Runs in the gateway event loop; all SQLite work is pushed to a
        thread via ``asyncio.to_thread`` so the loop never blocks on the
        WAL lock. Failures in one tick don't stop subsequent ticks.

        **Multi-board:** iterates every board discovered on disk per
        tick. Subscriptions live inside each board's own DB and cannot
        cross boards, so delivery semantics are unchanged — this is
        purely a fan-out of the single-DB poll.
        """
        # Gate: only the dispatch-owning gateway opens kanban DBs for notifier polling.
        # Non-dispatch gateways have no subscriptions to deliver — all kanban state lives
        # in the dispatch owner's per-board DBs. This prevents N-gateway -shm contention.
        # TODO: gate per-board when per-board dispatcher_owner tracking lands.
        try:
            from hermes_cli.config import load_config as _load_config
        except Exception:
            logger.warning("kanban notifier: config loader unavailable; disabled")
            return
        env_override = os.environ.get("HERMES_KANBAN_DISPATCH_IN_GATEWAY", "").strip().lower()
        if env_override in {"0", "false", "no", "off"}:
            logger.info("kanban notifier: disabled via HERMES_KANBAN_DISPATCH_IN_GATEWAY env")
            return
        try:
            cfg = _load_config()
        except Exception as exc:
            logger.warning("kanban notifier: cannot load config (%s); disabled", exc)
            return
        kanban_cfg = cfg.get("kanban", {}) if isinstance(cfg, dict) else {}
        if not kanban_cfg.get("dispatch_in_gateway", True):
            logger.info(
                "kanban notifier: disabled via config kanban.dispatch_in_gateway=false"
            )
            return
        from gateway.config import Platform as _Platform
        try:
            from hermes_cli import kanban_db as _kb
            from hermes_cli.kanban_routing import (
                load_board_policy as _load_board_policy,
                sync_task_subscription as _sync_task_subscription,
            )
        except Exception:
            logger.warning("kanban notifier: kanban_db not importable; notifier disabled")
            return

        # "status" covers dashboard drag-drop and `_set_status_direct()`
        # writes — surface those transitions to subscribers too.
        TERMINAL_KINDS = ("completed", "blocked", "gave_up", "crashed", "timed_out", "status", "archived", "unblocked", "block_loop_detected")
        DELIVERY_LEASE_SECONDS = 120
        DELIVERY_SEND_TIMEOUT_SECONDS = 45
        # Subscriptions are removed only when the task reaches a truly final
        # status (done / archived). We used to also unsub on any terminal
        # event kind (gave_up / crashed / timed_out / blocked), but that
        # silently dropped the user out of the loop whenever the dispatcher
        # respawned the task: a worker that crashes, gets reclaimed, runs
        # again, and crashes a second time would only notify on the first
        # crash because the subscription was deleted after the first event.
        # Same shape as the reblock-after-unblock cycle that PR #22941
        # fixed for `blocked`. Keeping the subscription alive until the
        # task is genuinely done lets the cursor (advanced atomically by
        # claim_unseen_events_for_sub) handle dedup, and any retry-loop
        # event reaches the user.
        # The in-memory counter is diagnostic only. The authoritative retry
        # count is append-only in task_events and survives gateway restarts;
        # at the threshold the subscription is retained with a non-expiring
        # claim so the failure is visible without an infinite resend loop.
        # Raised from 3 to 12 (~60s at the 5s tick cadence): now that a
        # reported SendResult(success=False) also lands here (see the
        # delivery loop below), a transient Telegram/API outage of a few
        # ticks must NOT prematurely quarantine a live review-gate channel.
        sub_fail_counts: dict[tuple, int] = getattr(
            self, "_kanban_sub_fail_counts", {}
        )
        self._kanban_sub_fail_counts = sub_fail_counts
        notifier_profile = getattr(self, "_kanban_notifier_profile", None)
        if not notifier_profile:
            notifier_profile = self._active_profile_name()
            self._kanban_notifier_profile = notifier_profile

        # Initial delay so the gateway can finish wiring adapters.
        await asyncio.sleep(5)

        while self._running:
            try:
                def _collect():
                    deliveries: list[dict] = []
                    active_platforms = {
                        getattr(platform, "value", str(platform)).lower()
                        for platform in self.adapters.keys()
                    }
                    # Widen to every platform any secondary profile has live,
                    # not just the default profile's. This is only a coarse
                    # pre-filter to skip claiming events for subs nobody can
                    # possibly deliver — the precise per-profile check (via
                    # gateway/authz_mixin.py::_authorization_adapter, which
                    # forbids default-profile fallback) still runs at delivery
                    # time below, rewinding the claim if it resolves to None.
                    # Without this, a subscription owned by a secondary
                    # profile on a platform the DEFAULT profile never
                    # connected (e.g. beta owns discord, default doesn't) was
                    # dropped here before ever being claimed — no rewind
                    # applies to an unclaimed event, so it silently never
                    # retries.
                    for _profile_adapter_map in getattr(self, "_profile_adapters", {}).values():
                        active_platforms.update(
                            getattr(platform, "value", str(platform)).lower()
                            for platform in _profile_adapter_map.keys()
                        )
                    if not active_platforms:
                        logger.debug("kanban notifier: no connected adapters; skipping tick")
                        return deliveries

                    # Enumerate every board on disk, but poll each resolved DB
                    # path once. Multiple slugs can point at the same DB when
                    # HERMES_KANBAN_DB pins the board path; without this guard
                    # one gateway could collect the same subscription/event
                    # more than once before advancing the cursor.
                    try:
                        boards = _kb.list_boards(include_archived=False)
                    except Exception:
                        boards = [_kb.read_board_metadata(_kb.DEFAULT_BOARD)]
                    seen_db_paths: set[str] = set()
                    for board_meta in boards:
                        slug = board_meta.get("slug") or _kb.DEFAULT_BOARD
                        db_path = board_meta.get("db_path")
                        try:
                            resolved_db_path = str(Path(db_path).expanduser().resolve()) if db_path else str(_kb.kanban_db_path(slug).resolve())
                        except Exception:
                            resolved_db_path = f"slug:{slug}"
                        if resolved_db_path in seen_db_paths:
                            logger.debug(
                                "kanban notifier: skipping duplicate board slug %s for DB %s",
                                slug, resolved_db_path,
                            )
                            continue
                        seen_db_paths.add(resolved_db_path)
                        # Zero-subscription early exit: probe the board with a
                        # cheap read-only connection BEFORE the writable
                        # `connect()`. A board with no subscriptions has
                        # nothing to notify, and the writable open (schema
                        # init/migration on first open, WAL/-shm sidecars,
                        # checkpoint traffic) is exactly the per-tick cost
                        # this skip avoids.
                        try:
                            if _kb.count_notify_subs(board=slug) == 0:
                                logger.debug(
                                    "kanban notifier: board %s has no subscriptions; skipping open",
                                    slug,
                                )
                                continue
                        except Exception as exc:
                            logger.debug(
                                "kanban notifier: read-only subscription probe failed "
                                "for board %s (%s); falling back to writable open",
                                slug, exc,
                            )
                        try:
                            conn = _kb.connect(board=slug)
                        except Exception as exc:
                            logger.debug("kanban notifier: cannot open board %s: %s", slug, exc)
                            continue
                        try:
                            # `connect()` runs the schema + idempotent migration
                            # on first open per process, so an explicit
                            # `init_db()` here would be redundant. Worse:
                            # `init_db()` deliberately busts the per-process
                            # cache and re-runs the migration on a *second*
                            # connection, which races the first and used to
                            # log a benign but noisy `duplicate column name`
                            # traceback (and intermittent "database is locked"
                            # — issue #21378) on every gateway start against
                            # a legacy DB. `_add_column_if_missing` now
                            # tolerates that race, but we still skip the
                            # redundant call to avoid the wasted work.
                            subs = _kb.list_notify_subs(conn)
                            # Trading and any future configured board use a
                            # durable specialist subscription rather than the
                            # task creator's origin/QG thread.  Re-run on each
                            # tick: sync_task_subscription is idempotent, and
                            # this also repairs legacy rows without a separate
                            # migration process.
                            board_policy = _load_board_policy(cfg, slug)
                            if board_policy.enabled and board_policy.routes:
                                for route_sub in subs:
                                    _route_task_id = str(route_sub["task_id"])
                                    _route_platform = str(
                                        route_sub.get("platform") or ""
                                    ).casefold()
                                    if (
                                        _route_platform != board_policy.platform
                                        or _route_platform not in active_platforms
                                    ):
                                        continue
                                    route_task = _kb.get_task(conn, _route_task_id)
                                    if route_task is None:
                                        continue
                                    try:
                                        _event_type = None
                                        _next_cursor, _next_events = _kb.unseen_events_for_sub(
                                            conn,
                                            task_id=_route_task_id,
                                            platform=route_sub["platform"],
                                            chat_id=route_sub["chat_id"],
                                            thread_id=route_sub.get("thread_id") or "",
                                            kinds=TERMINAL_KINDS,
                                        )
                                        if _next_events:
                                            _next_event = _next_events[0]
                                            if isinstance(_next_event.payload, dict) and _next_event.payload.get("event_type"):
                                                _event_type = str(_next_event.payload["event_type"])
                                        _route_identity = _kanban_subscription_route_task(
                                            conn, _kb, route_task, route_sub
                                        )
                                        if (
                                            _event_type is not None
                                            and route_task.current_step_key is None
                                        ):
                                            # A metadata lane is the previous
                                            # destination, not a native task
                                            # override. Let the subscriber's
                                            # own next event_type reroute it;
                                            # an explicit current_step_key
                                            # still retains lane priority.
                                            _route_identity["lane"] = None
                                            _route_identity["current_step_key"] = None
                                        _route_identity["event_type"] = _event_type
                                        _sync_task_subscription(
                                            conn,
                                            _route_identity,
                                            board_policy,
                                            subscription_key=(
                                                route_sub["platform"],
                                                route_sub["chat_id"],
                                                route_sub.get("thread_id") or "",
                                            ),
                                        )
                                    except ValueError as route_exc:
                                        logger.warning(
                                            "kanban notifier: board policy refused task %s on %s: %s",
                                            _route_task_id, slug, route_exc,
                                        )
                                # The origin row may have been replaced, so
                                # claim only from the refreshed destination.
                                subs = _kb.list_notify_subs(conn)
                            if not subs:
                                logger.debug("kanban notifier: board %s has no subscriptions", slug)
                            for sub in subs:
                                try:
                                    owner_profile = sub.get("notifier_profile") or None
                                    if owner_profile and owner_profile != notifier_profile:
                                        _owner_adapters = getattr(self, "_profile_adapters", {}).get(owner_profile)
                                        if not _owner_adapters:
                                            logger.debug(
                                                "kanban notifier: subscription for %s owned by profile %s; current profile %s has no adapter for it, skipping",
                                                sub.get("task_id"), owner_profile, notifier_profile,
                                            )
                                            continue
                                    platform = (sub.get("platform") or "").lower()
                                    if platform not in active_platforms:
                                        logger.debug(
                                            "kanban notifier: subscription for %s on %s skipped; adapter not connected",
                                            sub.get("task_id"), platform or "<missing>",
                                        )
                                        continue
                                    claim_token, old_cursor, cursor, events = _kb.lease_notify_events_for_sub(
                                        conn,
                                        task_id=sub["task_id"],
                                        platform=sub["platform"],
                                        chat_id=sub["chat_id"],
                                        thread_id=sub.get("thread_id") or "",
                                        kinds=TERMINAL_KINDS,
                                        lease_seconds=DELIVERY_LEASE_SECONDS,
                                    )
                                    if not events:
                                        continue
                                    task = _kb.get_task(conn, sub["task_id"])
                                    logger.debug(
                                        "kanban notifier: claimed %d event(s) for %s on board %s cursor %s→%s",
                                        len(events), sub["task_id"], slug, old_cursor, cursor,
                                    )
                                    deliveries.append({
                                        "sub": sub,
                                        "old_cursor": old_cursor,
                                        "cursor": cursor,
                                        "claim_token": claim_token,
                                        "events": events,
                                        "task": task,
                                        "board": slug,
                                    })
                                except Exception as sub_exc:
                                    # Isolate per-subscription failures so one
                                    # bad subscription cannot block delivery for
                                    # all other subscriptions in this tick.
                                    logger.warning(
                                        "kanban notifier: subscription for %s on board %s failed: %s",
                                        sub.get("task_id"), slug, sub_exc,
                                    )
                        finally:
                            conn.close()
                    return deliveries

                deliveries = await asyncio.to_thread(_collect)
                for d in deliveries:
                    sub = d["sub"]
                    task = d["task"]
                    board_slug = d.get("board")
                    platform_str = (sub["platform"] or "").lower()
                    try:
                        plat = _Platform(platform_str)
                    except ValueError:
                        # An unknown transport cannot deliver. Keep the event
                        # durable for operator repair instead of ACKing and
                        # silently losing it.
                        logger.warning(
                            "kanban notifier: unknown platform %r for %s; retaining lease",
                            platform_str, sub["task_id"],
                        )
                        await asyncio.to_thread(
                            self._kanban_rewind, sub, d["cursor"],
                            d.get("old_cursor", 0), board_slug,
                            d.get("claim_token"),
                        )
                        continue
                    sub_profile = sub.get("notifier_profile") or ""
                    # Route via the SAME chokepoint the authorization path uses
                    # (gateway/authz_mixin.py::_authorization_adapter): a stamped
                    # profile with its own adapter-registry entry must be served
                    # by THAT profile's same-platform adapter and must NOT silently
                    # fall back to the default profile's adapter — otherwise a
                    # secondary profile's task notification is delivered by the
                    # wrong bot (the cross-profile mis-delivery this whole change
                    # exists to fix). The helper returns None only when the profile
                    # (or default) genuinely has no adapter for the platform.
                    adapter = self._authorization_adapter(plat, sub_profile or None)
                    if adapter is None:
                        logger.debug(
                            "kanban notifier: adapter %s disconnected before delivery for %s; rewinding claim",
                            platform_str, sub["task_id"],
                        )
                        await asyncio.to_thread(
                            self._kanban_rewind,
                            sub,
                            d["cursor"],
                            d.get("old_cursor", 0),
                            board_slug,
                            d.get("claim_token"),
                        )
                        continue
                    title = (task.title if task else sub["task_id"])[:120]
                    board_tag = f"[{board_slug}] " if board_slug else ""
                    # Per-subscription failure-counter key. Hoisted out of the
                    # event loop: the wake self-post path (in the loop's
                    # ``else`` clause) needs it even when every event in the
                    # claim was skipped before reaching the send site.
                    sub_key = (
                        sub["task_id"], sub["platform"],
                        sub["chat_id"], sub.get("thread_id") or "",
                    )
                    delivery_receipt: Optional[dict[str, Any]] = None
                    for ev in d["events"]:
                        kind = ev.kind
                        # Identity prefix: attribute terminal pings to the
                        # worker that did the work. Makes fleets (where one
                        # chat subscribes to many tasks) legible at a glance.
                        who = (task.assignee if task and task.assignee else None)
                        tag = f"@{who} " if who else ""
                        if kind == "completed":
                            # Prefer the run's summary (the worker's
                            # intentional human-facing handoff, carried
                            # in the event payload), then fall back to
                            # task.result for legacy rows written before
                            # runs shipped.
                            handoff = ""
                            payload_summary = None
                            if ev.payload and ev.payload.get("summary"):
                                payload_summary = str(ev.payload["summary"])
                            if payload_summary:
                                lines = payload_summary.strip().splitlines()
                                h = lines[0][:200] if lines else payload_summary[:200]
                                handoff = f"\n{h}"
                            elif task and task.result:
                                lines = task.result.strip().splitlines()
                                r = lines[0][:160] if lines else task.result[:160]
                                handoff = f"\n{r}"
                            msg = (
                                f"✔ {board_tag}{tag}Kanban {sub['task_id']} done"
                                f" — {title}{handoff}"
                            )
                        elif kind == "blocked":
                            reason = ""
                            if ev.payload and ev.payload.get("reason"):
                                reason = f": {str(ev.payload['reason'])[:160]}"
                            msg = f"⏸ {board_tag}{tag}Kanban {sub['task_id']} blocked{reason}"
                        elif kind == "gave_up":
                            err = ""
                            if ev.payload and ev.payload.get("error"):
                                err = f"\n{str(ev.payload['error'])[:200]}"
                            msg = (
                                f"✖ {board_tag}{tag}Kanban {sub['task_id']} gave up "
                                f"after repeated spawn failures{err}"
                            )
                        elif kind == "crashed":
                            msg = (
                                f"✖ {board_tag}{tag}Kanban {sub['task_id']} worker crashed "
                                f"(pid gone); dispatcher will retry"
                            )
                        elif kind == "timed_out":
                            limit = 0
                            if ev.payload and ev.payload.get("limit_seconds"):
                                limit = int(ev.payload["limit_seconds"])
                            msg = (
                                f"⏱ {board_tag}{tag}Kanban {sub['task_id']} timed out "
                                f"(max_runtime={limit}s); will retry"
                            )
                        elif kind == "status":
                            new_status = ""
                            if ev.payload and ev.payload.get("status"):
                                new_status = str(ev.payload["status"])
                            msg = f"🔄 {board_tag}{tag}Kanban {sub['task_id']} → {new_status}"
                        elif kind == "block_loop_detected":
                            # A task re-blocked for the same cause past the
                            # recurrence limit and was routed to `triage` for a
                            # human decision. This is the ONE transition that
                            # exists to force human attention, yet it emits no
                            # `blocked`/`status` event — so before adding it to
                            # TERMINAL_KINDS it produced zero notification and
                            # the task stalled in triage silently. Ping loudly.
                            reason = ""
                            recurrences = None
                            if ev.payload:
                                if ev.payload.get("reason"):
                                    reason = f": {str(ev.payload['reason'])[:160]}"
                                recurrences = ev.payload.get("recurrences")
                            rc = f" (blocked {recurrences}x for the same cause)" if recurrences else ""
                            msg = (
                                f"🛑 {board_tag}{tag}Kanban {sub['task_id']} routed to TRIAGE"
                                f" — needs a human decision{rc}{reason}"
                            )
                        else:
                            # archived / unblocked are claimed by TERMINAL_KINDS
                            # (so the cursor advances past them and they can't
                            # wedge a later completed/blocked event behind an
                            # unclaimed row) but are intentionally SILENT: an
                            # archive needs no user ping, and unblocked is an
                            # internal transition. They are also excluded from
                            # _WAKE_KINDS below, so they never wake the creator.
                            continue
                        delivery_metadata = sub.get("delivery_metadata")
                        metadata: dict[str, Any] = (
                            dict(delivery_metadata)
                            if isinstance(delivery_metadata, dict)
                            else {}
                        )
                        if sub.get("thread_id") and not metadata.get("thread_id"):
                            metadata["thread_id"] = sub["thread_id"]
                        subscriber_hash = _kanban_subscriber_hash(sub)
                        metadata["subscriber_hash"] = subscriber_hash
                        # A logical delivery belongs to one event AND one
                        # subscriber. Keep task/event as the suffix for
                        # operator legibility while preventing two authorized
                        # subscribers from sharing an idempotency identity.
                        metadata["delivery_id"] = (
                            f"kanban:{board_slug or 'default'}:"
                            f"subscriber:{subscriber_hash}:"
                            f"{sub['task_id']}:{ev.id}"
                        )
                        metadata.setdefault(
                            "correlation_id", sub["task_id"]
                        )
                        metadata.setdefault(
                            "destination_thread_id", sub.get("thread_id") or ""
                        )
                        if metadata.get("routing_origin") == "kanban":
                            # Event identity is transport metadata, not only
                            # presentation text.  The event's run_id is more
                            # authoritative than a task pointer cleared on
                            # completion, so it wins when present.
                            metadata["task_id"] = sub["task_id"]
                            if getattr(ev, "run_id", None) is not None:
                                metadata["run_id"] = ev.run_id
                            identity = [f"task={metadata['task_id']}"]
                            if metadata.get("run_id") is not None:
                                identity.append(f"run={metadata['run_id']}")
                            if metadata.get("correlation_id"):
                                identity.append(f"corr={metadata['correlation_id']}")
                            if metadata.get("lane"):
                                identity.append(f"lane={metadata['lane']}")
                            identity.append(f"dest={metadata['destination_thread_id']}")
                            msg = f"{msg}\n↳ {' '.join(identity)}"
                        # Adapters with no push channel (the API server —
                        # ``supports_async_delivery = False``) can NEVER
                        # satisfy a text-send: ``send()`` always reports
                        # SendResult(success=False) by design (see
                        # ApiServerAdapter.send()). Treating that as a
                        # delivery failure would rewind/drop the subscription
                        # forever and — because the wake dispatch below lives
                        # in this loop's ``else`` clause — would also make the
                        # wake-on-completion path (the actual fix for the
                        # api_server wrong-session bug) unreachable. So for
                        # non-push adapters, skip the doomed send attempt
                        # entirely: there is nothing to text-notify, the
                        # creator is woken via the self-post below instead.
                        from gateway.wake import adapter_supports_push

                        push_supported = adapter_supports_push(adapter)
                        artifact_candidates: list[str] = []
                        artifact_manifest = _kanban_artifact_manifest([])
                        declared_artifact_indices: set[int] = set()
                        if kind == "completed":
                            (
                                artifact_candidates,
                                artifact_manifest,
                                declared_artifact_indices,
                            ) = _kanban_artifact_admission(
                                adapter, getattr(ev, "payload", None), task
                            )
                        unsupported_declared = bool(
                            not push_supported
                            and any(
                                item.get("index") in declared_artifact_indices
                                and item.get("status") == "pending"
                                for item in artifact_manifest["items"]
                            )
                        )
                        if unsupported_declared:
                            for item in artifact_manifest["items"]:
                                if (
                                    item.get("index") in declared_artifact_indices
                                    and item.get("status") == "pending"
                                ):
                                    item.update(
                                        {
                                            "status": "rejected",
                                            "error_kind": "artifact_transport_unsupported",
                                        }
                                    )
                            artifact_manifest["failed"] = sum(
                                1
                                for item in artifact_manifest["items"]
                                if item.get("status") == "rejected"
                            )
                        if int(artifact_manifest.get("failed") or 0) > 0:
                            # An explicit deliverable is part of the completion
                            # contract. Persist its redacted tombstone and make
                            # the lease non-reclaimable before any text send or
                            # wake self-post can misrepresent text-only success.
                            admission_intent = _kanban_inflight_delivery_receipt(
                                sub=sub,
                                event=ev,
                                task=task,
                                metadata=metadata,
                                observed_at=int(time.time()),
                                artifact_manifest=artifact_manifest,
                            )
                            try:
                                intent_persisted = await asyncio.to_thread(
                                    self._kanban_mark_inflight,
                                    sub,
                                    ev.id,
                                    board_slug,
                                    d.get("claim_token"),
                                    admission_intent,
                                )
                            except Exception as intent_exc:
                                intent_persisted = False
                                logger.warning(
                                    "kanban notifier: failed to persist artifact admission "
                                    "intent for %s error_type=%s; transport not called",
                                    sub["task_id"],
                                    type(intent_exc).__name__,
                                )
                                await asyncio.to_thread(
                                    self._kanban_rewind,
                                    sub,
                                    d["cursor"],
                                    d.get("old_cursor", 0),
                                    board_slug,
                                    d.get("claim_token"),
                                )
                            if not intent_persisted:
                                break
                            rejected_receipt = dict(admission_intent)
                            rejected_receipt.update(
                                {
                                    "status": "delivery_incomplete",
                                    "observed_at": int(time.time()),
                                    "error_kind": (
                                        "artifact_transport_unsupported"
                                        if unsupported_declared
                                        else "artifact_admission_failed"
                                    ),
                                }
                            )
                            try:
                                quarantined = await asyncio.to_thread(
                                    self._kanban_mark_unknown,
                                    sub,
                                    ev.id,
                                    board_slug,
                                    d.get("claim_token"),
                                    rejected_receipt,
                                )
                            except Exception as quarantine_exc:
                                quarantined = False
                                logger.warning(
                                    "kanban notifier: failed to persist rejected artifact "
                                    "state for %s error_type=%s; inflight retained",
                                    sub["task_id"],
                                    type(quarantine_exc).__name__,
                                )
                            logger.warning(
                                "kanban notifier: explicit artifact admission failed for "
                                "%s rejected=%d; transport blocked quarantined=%s",
                                sub["task_id"],
                                int(artifact_manifest.get("failed") or 0),
                                quarantined,
                            )
                            break
                        if not push_supported:
                            logger.debug(
                                "kanban notifier: adapter %s has no push "
                                "channel; skipping text ping for %s, relying "
                                "on wake self-post instead",
                                platform_str, sub["task_id"],
                            )
                            # Do NOT reset the failure counter here: on this
                            # path the wake self-post below IS the delivery,
                            # so the counter is resolved (reset or bumped) by
                            # the self-post outcome, not by skipping the send.
                            continue
                        intent_receipt = _kanban_inflight_delivery_receipt(
                            sub=sub,
                            event=ev,
                            task=task,
                            metadata=metadata,
                            observed_at=int(time.time()),
                            artifact_manifest=artifact_manifest,
                        )
                        try:
                            intent_persisted = await asyncio.to_thread(
                                self._kanban_mark_inflight,
                                sub,
                                ev.id,
                                board_slug,
                                d.get("claim_token"),
                                intent_receipt,
                            )
                        except Exception as intent_exc:
                            intent_persisted = False
                            logger.warning(
                                "kanban notifier: failed to persist delivery intent for "
                                "%s error_type=%s; transport not called",
                                sub["task_id"],
                                type(intent_exc).__name__,
                            )
                            # If the transaction failed before commit this
                            # releases the finite lease. If commit succeeded but
                            # its result was lost, ordinary release refuses the
                            # now non-expiring inflight claim, preserving safety.
                            await asyncio.to_thread(
                                self._kanban_rewind,
                                sub,
                                d["cursor"],
                                d.get("old_cursor", 0),
                                board_slug,
                                d.get("claim_token"),
                            )
                        if not intent_persisted:
                            break
                        try:
                            _send_res = await asyncio.wait_for(
                                adapter.send(sub["chat_id"], msg, metadata=metadata),
                                timeout=DELIVERY_SEND_TIMEOUT_SECONDS,
                            )
                            # A SendResult(success=False) without an exception
                            # (returned by push-capable adapters on a genuine
                            # transient failure) must count as a FAILED
                            # delivery — otherwise the cursor advances and the
                            # event is permanently lost. Adapters returning
                            # None (or anything non-SendResult shaped) keep
                            # the legacy "no exception == delivered" contract.
                            if getattr(_send_res, "success", True) is False:
                                if _kanban_send_result_is_ambiguous(_send_res):
                                    unknown_receipt = _kanban_unknown_delivery_receipt(
                                        sub=sub,
                                        event=ev,
                                        task=task,
                                        metadata=metadata,
                                        observed_at=int(time.time()),
                                        error_kind=(
                                            getattr(_send_res, "error_kind", None)
                                            or "ambiguous_timeout"
                                        ),
                                        artifact_manifest=artifact_manifest,
                                    )
                                    try:
                                        quarantined = await asyncio.to_thread(
                                            self._kanban_mark_unknown,
                                            sub,
                                            ev.id,
                                            board_slug,
                                            d.get("claim_token"),
                                            unknown_receipt,
                                        )
                                    except Exception as quarantine_exc:
                                        quarantined = False
                                        logger.warning(
                                            "kanban notifier: failed to persist ambiguous "
                                            "delivery state for %s error_type=%s; lease retained",
                                            sub["task_id"], type(quarantine_exc).__name__,
                                        )
                                    logger.warning(
                                        "kanban notifier: ambiguous transport outcome for %s; "
                                        "automatic retry quarantined=%s",
                                        sub["task_id"], quarantined,
                                    )
                                    # Never release an ambiguous lease: the
                                    # transport may already have accepted the
                                    # message. The durable unknown state blocks
                                    # automatic replay pending reconciliation.
                                    break
                                raise RuntimeError(
                                    "adapter send() reported failure: "
                                    f"{getattr(_send_res, 'error', None) or 'unknown error'}"
                                )
                            sent_at = int(time.time())
                            logger.debug(
                                "kanban notifier: delivered %s event for %s to %s/%s on board %s",
                                kind, sub["task_id"], platform_str, sub["chat_id"], board_slug,
                            )
                            # After delivering the text notification, surface
                            # any artifact paths the worker referenced in
                            # ``kanban_complete(summary=..., artifacts=[...])``
                            # (or the legacy ``result`` field) as native
                            # uploads. ``extract_local_files`` finds bare
                            # absolute paths in the summary;
                            # ``send_document`` / ``send_image_file`` uploads
                            # them. Only fires on the ``completed`` event so
                            # we never spam attachments on retries.
                            artifact_outcome: dict[str, Any] = {
                                "attempted": 0,
                                "delivered": 0,
                                "failed": 0,
                                "items": [],
                            }
                            if kind == "completed":
                                try:
                                    artifact_outcome = await asyncio.wait_for(
                                        self._deliver_kanban_artifacts(
                                            adapter=adapter,
                                            chat_id=sub["chat_id"],
                                            metadata=metadata,
                                            event_payload=getattr(ev, "payload", None),
                                            task=task,
                                            candidates=artifact_candidates,
                                        ),
                                        timeout=30,
                                    )
                                except Exception as art_exc:
                                    # The text send succeeded, so do not retry
                                    # the whole event and duplicate it. Persist
                                    # a redacted incomplete/unknown outcome so
                                    # qualification cannot mistake a missing
                                    # attachment for an ACKed success.
                                    artifact_items = [
                                        {
                                            **item,
                                            "status": "failed",
                                            "error_kind": type(art_exc).__name__,
                                        }
                                        for item in artifact_manifest["items"]
                                    ]
                                    artifact_outcome = {
                                        "attempted": len(artifact_items),
                                        "delivered": 0,
                                        "failed": len(artifact_items),
                                        "items": artifact_items,
                                    }
                                    logger.warning(
                                        "kanban notifier: artifact delivery for %s failed "
                                        "error_type=%s",
                                        sub["task_id"], type(art_exc).__name__,
                                    )
                            if int(artifact_outcome.get("failed") or 0) > 0:
                                # The text notification is already known to
                                # have succeeded, but the completed event is
                                # not fully delivered until every declared
                                # artifact succeeds. Never ACK (and therefore
                                # never terminal-clean) this partial outcome.
                                # Quarantine it durably instead of rewinding:
                                # a blind retry would duplicate the text and
                                # any artifact parts that did succeed.
                                incomplete_receipt = _kanban_delivery_receipt(
                                    sub=sub,
                                    event=ev,
                                    task=task,
                                    metadata=metadata,
                                    message_id=getattr(
                                        _send_res, "message_id", None
                                    ),
                                    sent_at=sent_at,
                                    artifact_outcome=artifact_outcome,
                                )
                                incomplete_receipt.update(
                                    {
                                        "status": "delivery_incomplete",
                                        "observed_at": int(time.time()),
                                        "error_kind": "artifact_delivery_failed",
                                        "retryable": False,
                                    }
                                )
                                try:
                                    quarantined = await asyncio.to_thread(
                                        self._kanban_mark_unknown,
                                        sub,
                                        ev.id,
                                        board_slug,
                                        d.get("claim_token"),
                                        incomplete_receipt,
                                    )
                                except Exception as quarantine_exc:
                                    quarantined = False
                                    logger.warning(
                                        "kanban notifier: failed to persist incomplete "
                                        "artifact delivery for %s error_type=%s",
                                        sub["task_id"],
                                        type(quarantine_exc).__name__,
                                    )
                                logger.warning(
                                    "kanban notifier: incomplete artifact delivery for "
                                    "%s quarantined=%s; event not ACKed",
                                    sub["task_id"],
                                    quarantined,
                                )
                                # Keep the claimed cursor and subscription.
                                # mark_notify_event_lease_unknown makes the
                                # lease non-reclaimable when persistence won.
                                break
                            delivery_receipt = _kanban_delivery_receipt(
                                sub=sub,
                                event=ev,
                                task=task,
                                metadata=metadata,
                                message_id=getattr(_send_res, "message_id", None),
                                sent_at=sent_at,
                                artifact_outcome=artifact_outcome,
                            )
                            # Reset the failure counter on success.
                            sub_fail_counts.pop(sub_key, None)
                        except asyncio.TimeoutError:
                            unknown_receipt = _kanban_unknown_delivery_receipt(
                                sub=sub,
                                event=ev,
                                task=task,
                                metadata=metadata,
                                observed_at=int(time.time()),
                                error_kind="ambiguous_timeout",
                                artifact_manifest=artifact_manifest,
                            )
                            try:
                                quarantined = await asyncio.to_thread(
                                    self._kanban_mark_unknown,
                                    sub,
                                    ev.id,
                                    board_slug,
                                    d.get("claim_token"),
                                    unknown_receipt,
                                )
                            except Exception as quarantine_exc:
                                quarantined = False
                                logger.warning(
                                    "kanban notifier: failed to persist timeout state "
                                    "for %s error_type=%s; lease retained",
                                    sub["task_id"], type(quarantine_exc).__name__,
                                )
                            logger.warning(
                                "kanban notifier: send timed out ambiguously for %s; "
                                "automatic retry quarantined=%s",
                                sub["task_id"], quarantined,
                            )
                            break
                        except Exception as exc:
                            failed_receipt = dict(intent_receipt)
                            failed_receipt.update(
                                {
                                    "status": "delivery_failed",
                                    "observed_at": int(time.time()),
                                    "error_kind": type(exc).__name__,
                                }
                            )
                            try:
                                failure_state, fails = await asyncio.to_thread(
                                    self._kanban_record_failure,
                                    sub,
                                    ev.id,
                                    board_slug,
                                    d.get("claim_token"),
                                    failed_receipt,
                                    MAX_SEND_FAILURES,
                                )
                            except Exception as release_exc:
                                failure_state = "stale"
                                fails = sub_fail_counts.get(sub_key, 0) + 1
                                logger.warning(
                                    "kanban notifier: failed to record definite delivery "
                                    "failure for %s error_type=%s; inflight retained",
                                    sub["task_id"],
                                    type(release_exc).__name__,
                                )
                            sub_fail_counts[sub_key] = fails
                            logger.warning(
                                "kanban notifier: send failed for %s on %s "
                                "(durable attempt %d/%d): %s",
                                sub["task_id"], platform_str, fails,
                                MAX_SEND_FAILURES, exc,
                            )
                            if failure_state == "exhausted":
                                logger.warning(
                                    "kanban notifier: durable delivery %s on %s "
                                    "exhausted after %d failures; subscription and "
                                    "non-expiring claim retained for recovery",
                                    sub["task_id"], platform_str, fails,
                                )
                            elif failure_state != "released":
                                logger.warning(
                                    "kanban notifier: delivery intent for %s remains "
                                    "non-reclaimable pending reconciliation",
                                    sub["task_id"],
                                )
                            # Never delete a failed delivery. A later tick can
                            # retry only after the definite failure transition
                            # released the exact inflight intent.
                            break
                    else:
                        # All text pings delivered (or intentionally skipped
                        # for non-push adapters, whose delivery is the wake
                        # self-post below). Whether the cursor may advance now
                        # depends on the adapter class:
                        #
                        # * push-capable: the text send WAS the delivery, so
                        #   advance immediately (pre-existing behavior); the
                        #   wake injection below stays best-effort.
                        # * non-push (api_server): the wake self-post IS the
                        #   delivery. Advancing first would let a failed /
                        #   retry-exhausted self-post (swallowed by the
                        #   best-effort except) permanently lose the event.
                        #   So the self-post runs FIRST and the cursor only
                        #   advances after it succeeds — a failure rewinds the
                        #   claim exactly like a failed send() above, so the
                        #   next tick retries.
                        task_terminal = task and task.status in {"done", "archived"}
                        _WAKE_KINDS = ("completed", "gave_up", "crashed", "timed_out", "blocked")
                        _wake_kinds = {ev.kind for ev in d["events"] if ev.kind in _WAKE_KINDS}
                        from gateway.wake import adapter_supports_push as _adapter_push_ok

                        _is_push_adapter = _adapter_push_ok(adapter)
                        _session_key = ""
                        _synth = ""
                        if _wake_kinds:
                            _session_key = getattr(task, "session_id", None) or ""
                        if _wake_kinds and _session_key:
                            _title = (task.title if task else sub["task_id"])[:120]
                            _assignee = task.assignee if task else ""
                            _parts = []
                            if "completed" in _wake_kinds: _parts.append(t("gateway.kanban.wake.completed"))
                            if "gave_up" in _wake_kinds: _parts.append(t("gateway.kanban.wake.gave_up"))
                            if "crashed" in _wake_kinds: _parts.append(t("gateway.kanban.wake.crashed"))
                            if "timed_out" in _wake_kinds: _parts.append(t("gateway.kanban.wake.timed_out"))
                            if "blocked" in _wake_kinds: _parts.append(t("gateway.kanban.wake.blocked"))
                            _status = t("gateway.kanban.wake.status_joiner").join(_parts) or t("gateway.kanban.wake.status_default")
                            _synth = t(
                                "gateway.kanban.wake.message",
                                task_id=sub["task_id"],
                                status=_status,
                                title=_title,
                                assignee=_assignee,
                                board=board_slug,
                            )

                        if not _is_push_adapter and _wake_kinds and _session_key:
                            # Wake self-post IS the delivery on this path —
                            # persist the same non-reclaimable intent used by
                            # push sends before the external self-post.
                            from gateway.wake import deliver_wake

                            wake_intent_receipt = _kanban_inflight_delivery_receipt(
                                sub=sub,
                                event=ev,
                                task=task,
                                metadata=metadata,
                                observed_at=int(time.time()),
                            )
                            try:
                                wake_intent_persisted = await asyncio.to_thread(
                                    self._kanban_mark_inflight,
                                    sub,
                                    ev.id,
                                    board_slug,
                                    d.get("claim_token"),
                                    wake_intent_receipt,
                                )
                            except Exception as intent_exc:
                                wake_intent_persisted = False
                                logger.warning(
                                    "kanban notifier: failed to persist wake intent for "
                                    "%s error_type=%s; self-post not called",
                                    sub["task_id"],
                                    type(intent_exc).__name__,
                                )
                                await asyncio.to_thread(
                                    self._kanban_rewind,
                                    sub,
                                    d["cursor"],
                                    d.get("old_cursor", 0),
                                    board_slug,
                                    d.get("claim_token"),
                                )
                            if not wake_intent_persisted:
                                continue
                            try:
                                await asyncio.wait_for(
                                    deliver_wake(
                                        adapter,
                                        text=_synth,
                                        session_id=_session_key,
                                    ),
                                    timeout=DELIVERY_SEND_TIMEOUT_SECONDS,
                                )
                                logger.info(
                                    "kanban notifier: woke agent for %s on %s/%s profile=%s events=%s",
                                    sub["task_id"], platform_str, sub["chat_id"], sub_profile or "default", _wake_kinds,
                                )
                                delivery_receipt = _kanban_delivery_receipt(
                                    sub=sub,
                                    event=ev,
                                    task=task,
                                    metadata=metadata,
                                    message_id=f"session-wake:{ev.id}",
                                    sent_at=int(time.time()),
                                    artifact_outcome={
                                        "attempted": 0,
                                        "delivered": 0,
                                        "failed": 0,
                                        "items": [],
                                    },
                                )
                                sub_fail_counts.pop(sub_key, None)
                            except asyncio.TimeoutError:
                                unknown_receipt = dict(wake_intent_receipt)
                                unknown_receipt.update(
                                    {
                                        "status": "delivery_unknown",
                                        "observed_at": int(time.time()),
                                        "error_kind": "wake_timeout",
                                    }
                                )
                                try:
                                    quarantined = await asyncio.to_thread(
                                        self._kanban_mark_unknown,
                                        sub,
                                        ev.id,
                                        board_slug,
                                        d.get("claim_token"),
                                        unknown_receipt,
                                    )
                                except Exception as quarantine_exc:
                                    quarantined = False
                                    logger.warning(
                                        "kanban notifier: failed to persist ambiguous "
                                        "wake timeout for %s error_type=%s; intent retained",
                                        sub["task_id"],
                                        type(quarantine_exc).__name__,
                                    )
                                logger.warning(
                                    "kanban notifier: wake timed out ambiguously for %s; "
                                    "automatic retry quarantined=%s",
                                    sub["task_id"], quarantined,
                                )
                                continue
                            except Exception as _wk_err:
                                failed_receipt = dict(wake_intent_receipt)
                                failed_receipt.update(
                                    {
                                        "status": "delivery_failed",
                                        "observed_at": int(time.time()),
                                        "error_kind": type(_wk_err).__name__,
                                    }
                                )
                                try:
                                    failure_state, fails = await asyncio.to_thread(
                                        self._kanban_record_failure,
                                        sub,
                                        ev.id,
                                        board_slug,
                                        d.get("claim_token"),
                                        failed_receipt,
                                        MAX_SEND_FAILURES,
                                    )
                                except Exception as failure_exc:
                                    failure_state = "stale"
                                    fails = sub_fail_counts.get(sub_key, 0) + 1
                                    logger.warning(
                                        "kanban notifier: failed to record wake failure "
                                        "for %s error_type=%s; inflight retained",
                                        sub["task_id"],
                                        type(failure_exc).__name__,
                                    )
                                sub_fail_counts[sub_key] = fails
                                logger.warning(
                                    "kanban notifier: wake self-post failed for %s "
                                    "(durable attempt %d/%d): %s",
                                    sub["task_id"], fails,
                                    MAX_SEND_FAILURES, _wk_err, exc_info=True,
                                )
                                if failure_state == "exhausted":
                                    logger.warning(
                                        "kanban notifier: durable wake %s on %s exhausted "
                                        "after %d failures; non-expiring claim retained",
                                        sub["task_id"], platform_str, fails,
                                    )
                                continue

                        # Delivery complete (text ping for push adapters, wake
                        # self-post for non-push): advance cursor. The cursor
                        # is the dedup mechanism — it prevents re-delivery
                        # of the same event on subsequent ticks.
                        try:
                            acknowledged = await asyncio.to_thread(
                                self._kanban_advance, sub, d["cursor"], board_slug,
                                d.get("claim_token"), delivery_receipt,
                            )
                        except Exception as ack_exc:
                            acknowledged = False
                            logger.warning(
                                "kanban notifier: local ACK raised after send for %s "
                                "error_type=%s; attempting durable quarantine",
                                sub["task_id"],
                                type(ack_exc).__name__,
                            )
                        if not acknowledged:
                            # The lease may have expired or changed owner while
                            # the external send was in flight. Never remove the
                            # row in that case: the current owner must retain
                            # authority to ACK/recover it.
                            logger.warning(
                                "kanban notifier: delivery sent but lease ACK lost for %s; "
                                "subscription retained (delivery_id remains stable)",
                                sub["task_id"],
                            )
                            # A successful external send followed by a lost
                            # local ACK has an ambiguous overall outcome. Try
                            # to convert the still-owned lease into a durable,
                            # non-reclaimable quarantine so expiry cannot
                            # blindly repost the same Telegram message.
                            ack_failed_receipt = dict(delivery_receipt or {})
                            ack_failed_receipt.update(
                                {
                                    "status": "delivery_unknown",
                                    "observed_at": int(time.time()),
                                    "error_kind": "local_ack_failed",
                                    "retryable": False,
                                }
                            )
                            try:
                                quarantined = await asyncio.to_thread(
                                    self._kanban_mark_unknown,
                                    sub,
                                    ev.id,
                                    board_slug,
                                    d.get("claim_token"),
                                    ack_failed_receipt,
                                )
                            except Exception as quarantine_exc:
                                quarantined = False
                                logger.warning(
                                    "kanban notifier: failed to quarantine lost ACK "
                                    "for %s error_type=%s",
                                    sub["task_id"],
                                    type(quarantine_exc).__name__,
                                )
                            logger.warning(
                                "kanban notifier: lost ACK quarantine for %s persisted=%s",
                                sub["task_id"],
                                quarantined,
                            )
                            continue
                        if not _is_push_adapter:
                            # Nothing left to deliver on this path (the wake,
                            # if any, already succeeded above).
                            sub_fail_counts.pop(sub_key, None)
                        # Unsubscribe only when the task has reached a truly
                        # final status (done / archived). For blocked /
                        # gave_up / crashed / timed_out the subscription is
                        # kept alive so the user gets notified again if the
                        # dispatcher respawns the task and it cycles into the
                        # same state. See the longer comment on TERMINAL_KINDS
                        # above for the failure mode this prevents.
                        if _is_push_adapter and _wake_kinds and _session_key:
                            try:
                                from gateway.session import SessionSource
                                from gateway.wake import deliver_wake
                                # Rebuild the creator's real session scope from
                                # the chat_type persisted on the subscription
                                # row (#56580). build_session_key() keys DMs
                                # (":dm:<chat_id>") on a wholly different shape
                                # from group/thread, so the old hardcoded
                                # "group" mis-routed DM/thread creators into a
                                # fresh session. Legacy rows written before the
                                # column existed may still carry chat_type in
                                # delivery_metadata (#60600 rows) — fall back
                                # to that, then to "group" (the historical
                                # default that suits the dashboard/group flows).
                                # handle_message() get_or_create_session's the
                                # target, so a mismatch only ever degrades to a
                                # fresh session, never an exception.
                                _chat_type = str(sub.get("chat_type") or "").strip()
                                if not _chat_type:
                                    _delivery_meta = sub.get("delivery_metadata")
                                    if isinstance(_delivery_meta, dict):
                                        _chat_type = str(
                                            _delivery_meta.get("chat_type") or ""
                                        ).strip()
                                _chat_type = _chat_type or "group"
                                _source = SessionSource(
                                    platform=plat,
                                    chat_id=sub["chat_id"],
                                    chat_type=_chat_type,
                                    thread_id=sub.get("thread_id") or None,
                                    user_id=sub.get("user_id"),
                                    profile=sub_profile or None,
                                )
                                # deliver_wake preserves the synthetic
                                # MessageEvent/handle_message path for
                                # push-capable adapters (the non-push /
                                # self-post branch is handled BEFORE the
                                # cursor advance above).
                                await deliver_wake(
                                    adapter,
                                    text=_synth,
                                    session_id=_session_key,
                                    source=_source,
                                )
                                logger.info(
                                    "kanban notifier: woke agent for %s on %s/%s profile=%s events=%s",
                                    sub["task_id"], platform_str, sub["chat_id"], sub_profile or "default", _wake_kinds,
                                )
                            except Exception as _wk_err:
                                # Best-effort: the notification itself already
                                # delivered and the cursor has advanced, so a
                                # broken wake path must not wedge the tick — but
                                # log at WARNING with a traceback rather than
                                # DEBUG so a persistently-failing wake is visible
                                # in normal logs instead of silently no-op'ing.
                                logger.warning(
                                    "kanban notifier: wakeup injection failed for %s: %s",
                                    sub["task_id"], _wk_err, exc_info=True,
                                )
                        if task_terminal:
                            removed = await asyncio.to_thread(
                                self._kanban_unsub,
                                sub,
                                d["cursor"],
                                TERMINAL_KINDS,
                                board_slug,
                            )
                            if not removed:
                                logger.info(
                                    "kanban notifier: terminal cleanup CAS retained "
                                    "subscription for %s",
                                    sub["task_id"],
                                )
            except Exception as exc:
                logger.warning("kanban notifier tick failed: %s", exc)
            # Sleep with cancellation checks.
            for _ in range(int(max(1, interval))):
                if not self._running:
                    return
                await asyncio.sleep(1)

    def _kanban_advance(
        self, sub: dict, cursor: int, board: Optional[str] = None,
        claim_token: Optional[str] = None,
        receipt: Optional[dict[str, Any]] = None,
    ) -> bool:
        """Sync helper: advance a subscription's cursor. Runs in to_thread.

        ``board`` scopes the DB connection to the board that owns this
        subscription. Unsub cursors in one board can't touch another's.
        """
        from hermes_cli import kanban_db as _kb
        conn = _kb.connect(board=board)
        try:
            if claim_token:
                return _kb.ack_notify_event_lease(
                    conn,
                    task_id=sub["task_id"],
                    platform=sub["platform"],
                    chat_id=sub["chat_id"],
                    thread_id=sub.get("thread_id") or "",
                    claim_token=claim_token,
                    new_cursor=cursor,
                    receipt=receipt,
                )
            else:
                _kb.advance_notify_cursor(
                    conn,
                    task_id=sub["task_id"],
                    platform=sub["platform"],
                    chat_id=sub["chat_id"],
                    thread_id=sub.get("thread_id") or "",
                    new_cursor=cursor,
                )
                return True
        finally:
            conn.close()

    def _kanban_mark_unknown(
        self,
        sub: dict,
        event_id: int,
        board: Optional[str] = None,
        claim_token: Optional[str] = None,
        receipt: Optional[dict[str, Any]] = None,
    ) -> bool:
        """Persist an ambiguous external send without ACKing or releasing it."""
        if not claim_token:
            return False
        from hermes_cli import kanban_db as _kb

        conn = _kb.connect(board=board)
        try:
            return _kb.mark_notify_event_lease_unknown(
                conn,
                task_id=sub["task_id"],
                platform=sub["platform"],
                chat_id=sub["chat_id"],
                thread_id=sub.get("thread_id") or "",
                claim_token=claim_token,
                event_id=event_id,
                receipt=receipt,
            )
        finally:
            conn.close()

    def _kanban_mark_inflight(
        self,
        sub: dict,
        event_id: int,
        board: Optional[str] = None,
        claim_token: Optional[str] = None,
        receipt: Optional[dict[str, Any]] = None,
    ) -> bool:
        """Persist a non-expiring delivery intent before transport I/O."""
        if not claim_token or receipt is None:
            return False
        from hermes_cli import kanban_db as _kb

        conn = _kb.connect(board=board)
        try:
            return _kb.mark_notify_event_lease_inflight(
                conn,
                task_id=sub["task_id"],
                platform=sub["platform"],
                chat_id=sub["chat_id"],
                thread_id=sub.get("thread_id") or "",
                claim_token=claim_token,
                event_id=event_id,
                receipt=receipt,
            )
        finally:
            conn.close()

    def _kanban_release_inflight(
        self,
        sub: dict,
        event_id: int,
        board: Optional[str] = None,
        claim_token: Optional[str] = None,
        receipt: Optional[dict[str, Any]] = None,
    ) -> bool:
        """Resolve a durable intent after a definite transport failure."""
        if not claim_token or receipt is None:
            return False
        from hermes_cli import kanban_db as _kb

        conn = _kb.connect(board=board)
        try:
            return _kb.release_notify_event_lease_inflight(
                conn,
                task_id=sub["task_id"],
                platform=sub["platform"],
                chat_id=sub["chat_id"],
                thread_id=sub.get("thread_id") or "",
                claim_token=claim_token,
                event_id=event_id,
                receipt=receipt,
            )
        finally:
            conn.close()

    def _kanban_record_failure(
        self,
        sub: dict,
        event_id: int,
        board: Optional[str] = None,
        claim_token: Optional[str] = None,
        receipt: Optional[dict[str, Any]] = None,
        max_failures: int = MAX_SEND_FAILURES,
    ) -> tuple[str, int]:
        """Count one definite failure durably and release or exhaust it."""
        if not claim_token or receipt is None:
            return "stale", 0
        from hermes_cli import kanban_db as _kb

        conn = _kb.connect(board=board)
        try:
            return _kb.record_notify_event_lease_failure(
                conn,
                task_id=sub["task_id"],
                platform=sub["platform"],
                chat_id=sub["chat_id"],
                thread_id=sub.get("thread_id") or "",
                claim_token=claim_token,
                event_id=event_id,
                receipt=receipt,
                max_failures=max_failures,
            )
        finally:
            conn.close()

    def _kanban_unsub(
        self,
        sub: dict,
        expected_cursor: int,
        kinds: tuple[str, ...],
        board: Optional[str] = None,
    ) -> bool:
        """Remove a terminal sub only if its ACKed state is still unchanged."""
        from hermes_cli import kanban_db as _kb
        conn = _kb.connect(board=board)
        try:
            return _kb.remove_notify_sub_if_delivered(
                conn,
                task_id=sub["task_id"],
                platform=sub["platform"],
                chat_id=sub["chat_id"],
                thread_id=sub.get("thread_id") or "",
                expected_cursor=expected_cursor,
                kinds=kinds,
            )
        finally:
            conn.close()

    def _kanban_rewind(
        self,
        sub: dict,
        claimed_cursor: int,
        old_cursor: int,
        board: Optional[str] = None,
        claim_token: Optional[str] = None,
    ) -> None:
        """Sync helper: undo a claimed notification cursor after send failure."""
        from hermes_cli import kanban_db as _kb
        conn = _kb.connect(board=board)
        try:
            if claim_token:
                _kb.release_notify_event_lease(
                    conn,
                    task_id=sub["task_id"],
                    platform=sub["platform"],
                    chat_id=sub["chat_id"],
                    thread_id=sub.get("thread_id") or "",
                    claim_token=claim_token,
                )
            else:
                _kb.rewind_notify_cursor(
                    conn,
                    task_id=sub["task_id"],
                    platform=sub["platform"],
                    chat_id=sub["chat_id"],
                    thread_id=sub.get("thread_id") or "",
                    claimed_cursor=claimed_cursor,
                    old_cursor=old_cursor,
                )
        finally:
            conn.close()

    async def _deliver_kanban_artifacts(
        self,
        *,
        adapter,
        chat_id: str,
        metadata: dict,
        event_payload: Optional[dict],
        task,
        candidates: Optional[list[str]] = None,
    ) -> dict[str, Any]:
        """Upload artifact files referenced by a completed kanban task.

        Workers passing ``kanban_complete(artifacts=[...])`` ship absolute
        file paths through the completion event so downstream humans get
        the deliverable as a native upload instead of a path printed in
        chat.

        Sources scanned, in priority order:
          1. ``event_payload['artifacts']`` (explicit list — preferred)
          2. ``event_payload['summary']`` (truncated first line)
          3. ``task.result`` (legacy fallback)

        Files are deduplicated and missing files are silently skipped (the
        path may have been mentioned for reference only). The returned
        outcome deliberately contains no local path or user-controlled error
        text; it is safe to persist in a durable notification receipt.
        """
        from pathlib import Path as _Path

        outcome: dict[str, Any] = {
            "attempted": 0,
            "delivered": 0,
            "failed": 0,
            "items": [],
        }
        if candidates is None:
            candidates = _kanban_artifact_candidates(adapter, event_payload, task)
        else:
            # Freeze the exact pre-send snapshot whose redacted identities were
            # persisted in the inflight intent. Re-resolving here could drift
            # after the text send and invalidate operator reconciliation.
            candidates = list(candidates)
        if not candidates:
            return outcome

        from urllib.parse import quote as _quote

        # Partition images so they ride a single send_multiple_images call on
        # platforms that support batch uploads. Indexes, not paths, are the
        # durable identities exposed in the receipt.
        indexed = list(enumerate(candidates))
        image_items = [
            (index, path)
            for index, path in indexed
            if _Path(path).suffix.lower() in _KANBAN_IMAGE_EXTS
        ]
        other_items = [
            (index, path)
            for index, path in indexed
            if _Path(path).suffix.lower() not in _KANBAN_IMAGE_EXTS
        ]

        def _record(
            *,
            indexes: list[int],
            kind: str,
            result: Any = None,
            error: Optional[BaseException] = None,
        ) -> None:
            success = error is None and getattr(result, "success", True) is not False
            message_id = getattr(result, "message_id", None) if success else None
            if error is not None:
                error_kind = type(error).__name__
            elif success:
                error_kind = None
            else:
                error_kind = getattr(result, "error_kind", None) or "send_failed"
            outcome["attempted"] += len(indexes)
            outcome["delivered" if success else "failed"] += len(indexes)
            for index in indexes:
                item: dict[str, Any] = {
                    "index": int(index),
                    "kind": kind,
                    "status": "delivered" if success else "failed",
                }
                if message_id is not None:
                    item["transport_message_id"] = str(message_id)
                if error_kind is not None:
                    item["error_kind"] = str(error_kind)
                outcome["items"].append(item)

        if image_items:
            try:
                batch = [(f"file://{_quote(path)}", "") for _, path in image_items]
                result = await adapter.send_multiple_images(
                    chat_id=chat_id, images=batch, metadata=metadata,
                )
                _record(
                    indexes=[index for index, _ in image_items],
                    kind="image",
                    result=result,
                )
                if getattr(result, "success", True) is False:
                    logger.warning(
                        "kanban notifier: image batch upload reported failure "
                        "error_kind=%s",
                        getattr(result, "error_kind", None) or "send_failed",
                    )
            except Exception as exc:
                _record(
                    indexes=[index for index, _ in image_items],
                    kind="image",
                    error=exc,
                )
                logger.warning(
                    "kanban notifier: image batch upload failed error_type=%s",
                    type(exc).__name__,
                )

        for index, path in other_items:
            ext = _Path(path).suffix.lower()
            kind = "video" if ext in _KANBAN_VIDEO_EXTS else "document"
            try:
                if ext in _KANBAN_VIDEO_EXTS:
                    result = await adapter.send_video(
                        chat_id=chat_id, video_path=path, metadata=metadata,
                    )
                else:
                    result = await adapter.send_document(
                        chat_id=chat_id, file_path=path, metadata=metadata,
                    )
                _record(indexes=[index], kind=kind, result=result)
                if getattr(result, "success", True) is False:
                    logger.warning(
                        "kanban notifier: artifact upload reported failure "
                        "index=%d kind=%s error_kind=%s",
                        index, kind,
                        getattr(result, "error_kind", None) or "send_failed",
                    )
            except Exception as exc:
                _record(indexes=[index], kind=kind, error=exc)
                logger.warning(
                    "kanban notifier: artifact upload failed "
                    "index=%d kind=%s error_type=%s",
                    index, kind, type(exc).__name__,
                )
        return outcome

    async def _kanban_dispatcher_watcher(self) -> None:
        """Embedded kanban dispatcher — one tick every `dispatch_interval_seconds`.

        Gated by `kanban.dispatch_in_gateway` in config.yaml (default True).
        When true, the gateway hosts the single dispatcher for this profile:
        no separate `hermes kanban daemon` process needed. When false, the
        loop exits immediately and an external daemon is expected.

        Each tick calls :func:`kanban_db.dispatch_once` inside
        ``asyncio.to_thread`` so the SQLite WAL lock never blocks the
        event loop. Failures in one tick don't stop subsequent ticks —
        same pattern as `_kanban_notifier_watcher`.

        Shutdown: the loop checks ``self._running`` between ticks; gateway
        stop() flips it to False and cancels pending tasks, and the
        in-flight ``to_thread`` returns on its own after the current
        ``dispatch_once`` call finishes (typically <1ms on an idle board).
        """
        # Read config once at boot. If the user flips the flag later, they
        # restart the gateway; same pattern as every other background
        # watcher here. Honours HERMES_KANBAN_DISPATCH_IN_GATEWAY env var
        # as an escape hatch (false-y value disables without editing YAML).
        try:
            from hermes_cli.config import load_config as _load_config
        except Exception:
            logger.warning("kanban dispatcher: config loader unavailable; disabled")
            return
        env_override = os.environ.get("HERMES_KANBAN_DISPATCH_IN_GATEWAY", "").strip().lower()
        if env_override in {"0", "false", "no", "off"}:
            logger.info("kanban dispatcher: disabled via HERMES_KANBAN_DISPATCH_IN_GATEWAY env")
            return

        try:
            cfg = _load_config()
        except Exception as exc:
            logger.warning("kanban dispatcher: cannot load config (%s); disabled", exc)
            return
        kanban_cfg = cfg.get("kanban", {}) if isinstance(cfg, dict) else {}
        if not kanban_cfg.get("dispatch_in_gateway", True):
            logger.info(
                "kanban dispatcher: disabled via config kanban.dispatch_in_gateway=false"
            )
            return

        try:
            from hermes_cli import kanban_db as _kb
        except Exception:
            logger.warning("kanban dispatcher: kanban_db not importable; dispatcher disabled")
            return

        # Single-dispatcher backstop. dispatch_in_gateway defaults to true, so a
        # new profile gateway (or a same-profile restart race) can silently
        # start a second dispatcher; concurrent dispatchers double reclaim
        # frequency, double claim-attempt events, and — with
        # wal_autocheckpoint=0 — concurrent manual WAL checkpoints can corrupt
        # index pages. The lock lives at the machine-global kanban root
        # (shared across profiles by design), so it serialises ALL gateways.
        self._kanban_dispatcher_lock_handle = None
        _lock_path = _kb.kanban_home() / "kanban" / ".dispatcher.lock"
        _lock_handle, _lock_state = _acquire_singleton_lock(_lock_path)
        if _lock_state == "contended":
            logger.info(
                "kanban dispatcher: another gateway already holds the dispatcher "
                "lock (%s); this gateway will NOT dispatch.", _lock_path,
            )
            return
        if _lock_state == "held":
            self._kanban_dispatcher_lock_handle = _lock_handle  # hold for process lifetime
            logger.info("kanban dispatcher: holding singleton dispatcher lock (%s)", _lock_path)
        else:
            logger.warning(
                "kanban dispatcher: advisory lock unavailable at %s; proceeding "
                "on config control alone.", _lock_path,
            )

        try:
            interval = float(kanban_cfg.get("dispatch_interval_seconds", 60) or 60)
        except (ValueError, TypeError):
            logger.warning(
                "kanban dispatcher: invalid dispatch_interval_seconds=%r, using default 60",
                kanban_cfg.get("dispatch_interval_seconds"),
            )
            interval = 60.0
        interval = max(interval, 1.0)  # sanity floor — tighter than this is a footgun

        # Read max_spawn config to limit concurrent kanban tasks
        max_spawn = kanban_cfg.get("max_spawn", None)
        if max_spawn is not None:
            logger.info(f"kanban dispatcher: max_spawn={max_spawn}")

        # Cap the number of simultaneously running tasks so slow workers
        # (local LLMs, resource-constrained hosts) don't pile up and time
        # out. When set, the dispatcher skips spawning when the board
        # already has this many tasks in 'running' status.
        raw_max_in_progress = kanban_cfg.get("max_in_progress", None)
        max_in_progress = None
        if raw_max_in_progress is not None:
            try:
                max_in_progress = int(raw_max_in_progress)
            except (TypeError, ValueError):
                logger.warning(
                    "kanban dispatcher: invalid kanban.max_in_progress=%r; ignoring",
                    raw_max_in_progress,
                )
                max_in_progress = None
            else:
                if max_in_progress < 1:
                    logger.warning(
                        "kanban dispatcher: kanban.max_in_progress=%r is below 1; ignoring",
                        raw_max_in_progress,
                    )
                    max_in_progress = None
                else:
                    logger.info(f"kanban dispatcher: max_in_progress={max_in_progress}")

        raw_failure_limit = kanban_cfg.get("failure_limit", _kb.DEFAULT_FAILURE_LIMIT)
        try:
            failure_limit = int(raw_failure_limit)
        except (TypeError, ValueError):
            logger.warning(
                "kanban dispatcher: invalid kanban.failure_limit=%r; using default %d",
                raw_failure_limit,
                _kb.DEFAULT_FAILURE_LIMIT,
            )
            failure_limit = _kb.DEFAULT_FAILURE_LIMIT
        if failure_limit < 1:
            logger.warning(
                "kanban dispatcher: kanban.failure_limit=%r is below 1; using default %d",
                raw_failure_limit,
                _kb.DEFAULT_FAILURE_LIMIT,
            )
            failure_limit = _kb.DEFAULT_FAILURE_LIMIT

        # Read stale_timeout_seconds — 0 disables stale detection.
        raw_stale = kanban_cfg.get("dispatch_stale_timeout_seconds", 0)
        try:
            stale_timeout_seconds = int(raw_stale or 0)
        except (TypeError, ValueError):
            logger.warning(
                "kanban dispatcher: invalid kanban.dispatch_stale_timeout_seconds=%r; "
                "disabling stale detection",
                raw_stale,
            )
            stale_timeout_seconds = 0

        # Read kanban.default_assignee — fallback profile for tasks
        # created without an explicit assignee (e.g. via the dashboard).
        # When set, the dispatcher applies it to unassigned ready tasks
        # instead of skipping them indefinitely (#27145). Empty string
        # (the schema default) means "no fallback, keep skipping" —
        # backward-compatible with existing installs.
        default_assignee = (kanban_cfg.get("default_assignee") or "").strip() or None
        if default_assignee:
            logger.info(
                "kanban dispatcher: default_assignee=%r (unassigned ready tasks "
                "will route to this profile)",
                default_assignee,
            )

        # Read kanban.max_in_progress_per_profile — per-profile concurrency
        # cap (#21582). When set, no single profile gets more than N
        # workers running at once, even if the global max_in_progress
        # would allow it. Prevents one profile's local model / API quota
        # / browser pool from being overwhelmed by a fan-out.
        raw_per_profile = kanban_cfg.get("max_in_progress_per_profile", None)
        max_in_progress_per_profile = None
        if raw_per_profile is not None:
            try:
                max_in_progress_per_profile = int(raw_per_profile)
            except (TypeError, ValueError):
                logger.warning(
                    "kanban dispatcher: invalid kanban.max_in_progress_per_profile=%r; ignoring",
                    raw_per_profile,
                )
                max_in_progress_per_profile = None
            else:
                if max_in_progress_per_profile < 1:
                    logger.warning(
                        "kanban dispatcher: kanban.max_in_progress_per_profile=%r is below 1; ignoring",
                        raw_per_profile,
                    )
                    max_in_progress_per_profile = None
                else:
                    logger.info(
                        "kanban dispatcher: max_in_progress_per_profile=%d",
                        max_in_progress_per_profile,
                    )

        # Initial delay so the gateway finishes wiring adapters before the
        # dispatcher spawns workers (those workers may hit gateway notify
        # subscriptions etc.). Matches the notifier watcher's delay.
        await asyncio.sleep(5)

        # Health telemetry mirrored from `_cmd_daemon`: warn when ready
        # queue is non-empty but spawns are 0 for N consecutive ticks —
        # usually means broken PATH, missing venv, or credential loss.
        HEALTH_WINDOW = 6
        bad_ticks = 0
        last_warn_at = 0
        # Avoid hot-looping corrupt-looking board DBs, but do not suppress
        # same-fingerprint retries forever: transient WAL/open races can
        # surface as "database disk image is malformed" for one tick.
        CORRUPT_BOARD_RETRY_AFTER_SECONDS = 300
        disabled_corrupt_boards: dict[
            str, tuple[tuple[str, int | None, int | None], float]
        ] = {}

        def _board_db_fingerprint(slug: str) -> tuple[str, int | None, int | None]:
            path = _kb.kanban_db_path(slug)
            try:
                resolved = str(path.expanduser().resolve())
            except Exception:
                resolved = str(path)
            try:
                stat = path.stat()
            except OSError:
                return (resolved, None, None)
            return (resolved, stat.st_mtime_ns, stat.st_size)

        def _is_corrupt_board_db_error(exc: Exception) -> bool:
            corrupt_guard_error = getattr(_kb, "KanbanDbCorruptError", None)
            if corrupt_guard_error is not None and isinstance(exc, corrupt_guard_error):
                return True
            if not isinstance(exc, sqlite3.DatabaseError):
                return False
            msg = str(exc).lower()
            return (
                "file is not a database" in msg
                or "database disk image is malformed" in msg
            )

        def _tick_once_for_board(slug: str) -> "Optional[object]":
            """Run one dispatch_once for a specific board.

            Runs in a worker thread via `asyncio.to_thread`. `board=slug`
            is passed through `dispatch_once` so `resolve_workspace` and
            `_default_spawn` see the right paths. The per-board DB is
            opened explicitly so concurrent boards never share a
            connection handle or accidentally claim across each other.
            """
            conn = None
            fingerprint = _board_db_fingerprint(slug)
            disabled_entry = disabled_corrupt_boards.get(slug)
            if disabled_entry is not None:
                disabled_fingerprint, disabled_at = disabled_entry
                age = time.monotonic() - disabled_at
                if (
                    disabled_fingerprint == fingerprint
                    and age < CORRUPT_BOARD_RETRY_AFTER_SECONDS
                ):
                    return None
                if disabled_fingerprint == fingerprint:
                    logger.info(
                        "kanban dispatcher: board %s database fingerprint unchanged "
                        "after %.0fs quarantine; retrying dispatch",
                        slug,
                        age,
                    )
                else:
                    logger.info(
                        "kanban dispatcher: board %s database changed; retrying dispatch",
                        slug,
                    )
                disabled_corrupt_boards.pop(slug, None)
            try:
                conn = _kb.connect(board=slug)
                # `connect()` runs the schema + idempotent migration on
                # first open per process; the previous explicit
                # `init_db()` call here busted the per-process cache and
                # re-ran the migration on a second connection, racing
                # the first. See the matching comment in
                # `_kanban_notifier_watcher` and issue #21378.
                return _kb.dispatch_once(
                    conn,
                    board=slug,
                    max_spawn=max_spawn,
                    max_in_progress=max_in_progress,
                    failure_limit=failure_limit,
                    stale_timeout_seconds=stale_timeout_seconds,
                    default_assignee=default_assignee,
                    max_in_progress_per_profile=max_in_progress_per_profile,
                )
            except sqlite3.DatabaseError as exc:
                if _is_corrupt_board_db_error(exc):
                    disabled_corrupt_boards[slug] = (fingerprint, time.monotonic())
                    logger.error(
                        "kanban dispatcher: board %s database %s is not a valid "
                        "SQLite database; pausing dispatch for this board until "
                        "the file changes, the gateway restarts, or the "
                        "quarantine timer expires. Move or restore the file, "
                        "then run `hermes kanban init` if you need a fresh board.",
                        slug,
                        fingerprint[0],
                    )
                    return None
                logger.exception("kanban dispatcher: tick failed on board %s", slug)
                return None
            except Exception as exc:
                if _is_corrupt_board_db_error(exc):
                    disabled_corrupt_boards[slug] = (fingerprint, time.monotonic())
                    logger.error(
                        "kanban dispatcher: board %s database %s is not a valid "
                        "SQLite database; pausing dispatch for this board until "
                        "the file changes, the gateway restarts, or the "
                        "quarantine timer expires. Move or restore the file, "
                        "then run `hermes kanban init` if you need a fresh board.",
                        slug,
                        fingerprint[0],
                    )
                    return None
                logger.exception("kanban dispatcher: tick failed on board %s", slug)
                return None
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass

        def _tick_once() -> "list[tuple[str, Optional[object]]]":
            """Run one dispatch_once per board. Returns (slug, result) pairs.

            Enumerating boards on every tick keeps the dispatcher honest
            when users create a new board mid-run: no restart required,
            the next tick picks it up automatically.
            """
            try:
                boards = _kb.list_boards(include_archived=False)
            except Exception:
                boards = [_kb.read_board_metadata(_kb.DEFAULT_BOARD)]
            out: list[tuple[str, "Optional[object]"]] = []
            for b in boards:
                slug = b.get("slug") or _kb.DEFAULT_BOARD
                out.append((slug, _tick_once_for_board(slug)))
            return out

        def _ready_nonempty() -> bool:
            """Cheap probe: is there at least one ready+assigned+unclaimed
            task on ANY board whose assignee maps to a real Hermes profile
            (i.e. one the dispatcher would actually spawn for)?

            Tasks assigned to control-plane lanes (e.g. ``orion-cc``,
            ``orion-research``) are pulled by terminals via
            ``claim_task`` directly and never spawnable, so a queue full
            of those is "correctly idle", not "stuck". Filtering them out
            here keeps the stuck-warn fire only on real failures (broken
            PATH, missing venv, credential loss for a real Hermes profile).
            """
            try:
                boards = _kb.list_boards(include_archived=False)
            except Exception:
                boards = [_kb.read_board_metadata(_kb.DEFAULT_BOARD)]
            for b in boards:
                slug = b.get("slug") or _kb.DEFAULT_BOARD
                conn = None
                try:
                    conn = _kb.connect(board=slug)
                    if _kb.has_spawnable_ready(conn):
                        return True
                    if _kb.has_spawnable_review(conn):
                        return True
                except Exception:
                    continue
                finally:
                    if conn is not None:
                        try:
                            conn.close()
                        except Exception:
                            pass
            return False

        # Auto-decompose: turn fresh triage tasks into ready workgraphs
        # before the dispatcher fans out workers. Gated by
        # ``kanban.auto_decompose`` (default True). Capped by
        # ``kanban.auto_decompose_per_tick`` (default 3) so a bulk-load
        # of triage tasks doesn't burst-spend the aux LLM in one tick;
        # remainder defers to subsequent ticks.
        #
        # The flag is re-read from config EVERY tick (#49638) rather than
        # captured once at boot. Auto-decompose is a safety toggle: a user who
        # sees it fan out and run tasks they didn't intend reaches for
        # ``kanban.auto_decompose: false`` to STOP it — and that must take
        # effect on the next tick, not require a gateway restart. (Reported:
        # auto-decompose created and launched destructive tasks while the user
        # was still typing the task description, and the flag "couldn't be
        # disabled" because the gateway had captured its boot-time value.)
        def _read_auto_decompose_settings() -> tuple[bool, int]:
            """Re-resolve (enabled, per_tick) from current config each tick."""
            return _resolve_auto_decompose_settings(_load_config)

        def _auto_decompose_tick(auto_decompose_per_tick: int) -> int:
            """Run the auto-decomposer for up to N triage tasks across all
            boards. Returns the number of triage tasks that were
            successfully decomposed or specified this tick.
            """
            try:
                from hermes_cli import kanban_decompose as _decomp
            except Exception as exc:  # pragma: no cover
                logger.warning(
                    "kanban auto-decompose: import failed (%s); skipping", exc,
                )
                return 0
            try:
                boards = _kb.list_boards(include_archived=False)
            except Exception:
                boards = [_kb.read_board_metadata(_kb.DEFAULT_BOARD)]
            attempted = 0
            successes = 0
            for b in boards:
                slug = b.get("slug") or _kb.DEFAULT_BOARD
                if attempted >= auto_decompose_per_tick:
                    break
                # Pin this board for the duration of the call — same
                # pattern as the dashboard specify endpoint. The
                # decomposer module connects with no board kwarg and
                # relies on the env var.
                prev_env = os.environ.get("HERMES_KANBAN_BOARD")
                try:
                    os.environ["HERMES_KANBAN_BOARD"] = slug
                    try:
                        triage_ids = _decomp.list_triage_ids()
                    except Exception as exc:
                        logger.debug(
                            "kanban auto-decompose: list_triage_ids failed on board %s (%s)",
                            slug, exc,
                        )
                        triage_ids = []
                    for tid in triage_ids:
                        if attempted >= auto_decompose_per_tick:
                            break
                        attempted += 1
                        try:
                            outcome = _decomp.decompose_task(
                                tid, author="auto-decomposer",
                            )
                        except Exception:
                            logger.exception(
                                "kanban auto-decompose: decompose_task crashed on %s",
                                tid,
                            )
                            continue
                        if outcome.ok:
                            successes += 1
                            if outcome.fanout and outcome.child_ids:
                                logger.info(
                                    "kanban auto-decompose [%s]: %s → %d children",
                                    slug, tid, len(outcome.child_ids),
                                )
                            else:
                                logger.info(
                                    "kanban auto-decompose [%s]: %s → single task (no fanout)",
                                    slug, tid,
                                )
                        else:
                            # Common no-op reasons (no aux client configured) shouldn't
                            # spam logs every tick. Log at debug.
                            logger.debug(
                                "kanban auto-decompose [%s]: %s skipped: %s",
                                slug, tid, outcome.reason,
                            )
                finally:
                    if prev_env is None:
                        os.environ.pop("HERMES_KANBAN_BOARD", None)
                    else:
                        os.environ["HERMES_KANBAN_BOARD"] = prev_env
            return successes

        logger.info(
            "kanban dispatcher: embedded in gateway (interval=%.1fs)", interval
        )
        while self._running:
            try:
                # Reap zombie children before per-board work so a board DB
                # failure cannot block cleanup of unrelated workers.
                pids = await asyncio.to_thread(_kb.reap_worker_zombies)
                if pids:
                    logger.info(
                        "kanban dispatcher: reaped %d zombie worker(s), pids=%s",
                        len(pids),
                        pids,
                    )
            except Exception:
                logger.exception("kanban dispatcher: zombie reaper failed")

            try:
                # Re-read the auto-decompose toggle live each tick so a user
                # flipping kanban.auto_decompose=false to STOP runaway fan-out
                # takes effect on the next tick, not on gateway restart (#49638).
                _ad_enabled, _ad_per_tick = _read_auto_decompose_settings()
                if _ad_enabled:
                    await asyncio.to_thread(_auto_decompose_tick, _ad_per_tick)
                results = await asyncio.to_thread(_tick_once)
                any_spawned = False
                for slug, res in (results or []):
                    if res is not None and getattr(res, "spawned", None):
                        any_spawned = True
                        # Quiet by default — only log when something actually
                        # happened, so an idle gateway stays silent.
                        logger.info(
                            "kanban dispatcher [%s]: spawned=%d reclaimed=%d "
                            "crashed=%d timed_out=%d promoted=%d auto_blocked=%d",
                            slug,
                            len(res.spawned),
                            res.reclaimed,
                            len(res.crashed) if hasattr(res.crashed, "__len__") else 0,
                            len(res.timed_out) if hasattr(res.timed_out, "__len__") else 0,
                            res.promoted,
                            len(res.auto_blocked) if hasattr(res.auto_blocked, "__len__") else 0,
                        )
                # Health telemetry (aggregate across boards)
                ready_pending = await asyncio.to_thread(_ready_nonempty)
                if ready_pending and not any_spawned:
                    bad_ticks += 1
                else:
                    bad_ticks = 0
                if bad_ticks >= HEALTH_WINDOW:
                    now = int(time.time())
                    if now - last_warn_at >= 300:
                        logger.warning(
                            "kanban dispatcher stuck: ready queue non-empty for "
                            "%d consecutive ticks but 0 workers spawned. Check "
                            "profile health (venv, PATH, credentials) and "
                            "`hermes kanban list --status ready`.",
                            bad_ticks,
                        )
                        last_warn_at = now
            except asyncio.CancelledError:
                logger.debug("kanban dispatcher: cancelled")
                _release_singleton_lock(self._kanban_dispatcher_lock_handle)
                self._kanban_dispatcher_lock_handle = None
                raise
            except Exception:
                logger.exception("kanban dispatcher: unexpected watcher error")

            # Sleep in 1s slices so shutdown is snappy — otherwise a stop()
            # waits up to `interval` seconds for the current sleep to finish.
            slept = 0.0
            while slept < interval and self._running:
                await asyncio.sleep(min(1.0, interval - slept))
                slept += 1.0

        _release_singleton_lock(self._kanban_dispatcher_lock_handle)
        self._kanban_dispatcher_lock_handle = None
