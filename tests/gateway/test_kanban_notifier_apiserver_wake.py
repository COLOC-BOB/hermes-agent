"""Kanban notifier behavior on stateless (api_server) subscriptions.

Covers the wrong-session-wake / silent-loss fixes:
* a SendResult(success=False) return (the API server's send() stub) rewinds
  the cursor instead of advancing past a never-delivered event;
* api_server subscriptions wake the creator's REAL session via the
  /v1/chat/completions self-post (raw task.session_id), never via
  handle_message (which would run under a build_session_key()-derived key
  that never matches the raw X-Hermes-Session-Id session real turns use).
"""

import asyncio
import json

from gateway.config import Platform
from gateway.platforms.base import SendResult
from gateway.run import GatewayRunner
from hermes_cli import kanban_db as kb


class SoftFailAdapter:
    """Push-capable adapter whose send() returns SendResult(success=False)
    WITHOUT raising — previously treated as delivered (event lost)."""

    def __init__(self):
        self.attempts = 0

    async def send(self, chat_id, text, metadata=None):
        self.attempts += 1
        return SendResult(success=False, error="soft failure")


class ApiServerLikeAdapter:
    supports_async_delivery = False

    def __init__(self):
        self._host = "127.0.0.1"
        self._port = 8642
        self._api_key = "k"
        self._model_name = "hermes"
        self.handle_message_calls = []
        self.send_calls = 0

    async def send(self, chat_id, text, metadata=None):
        self.send_calls += 1
        return SendResult(
            success=False,
            error="API server uses HTTP request/response, not send()",
        )

    async def handle_message(self, event):
        self.handle_message_calls.append(event)


async def _run_one_notifier_tick(monkeypatch, runner):
    real_sleep = asyncio.sleep

    async def fake_sleep(delay):
        if delay == 5:
            return None
        runner._running = False
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    await runner._kanban_notifier_watcher(interval=1)


def _make_runner(adapters):
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    runner.adapters = adapters
    runner._kanban_sub_fail_counts = {}
    return runner


def _create_completed_subscription(platform, chat_id, session_id=None):
    conn = kb.connect()
    try:
        tid = kb.create_task(
            conn, title="notify once", assignee="worker", session_id=session_id,
        )
        kb.add_notify_sub(conn, task_id=tid, platform=platform, chat_id=chat_id)
        kb.complete_task(conn, tid, summary="done once")
        return tid
    finally:
        conn.close()


def _unseen_terminal_events(tid, platform, chat_id):
    conn = kb.connect()
    try:
        _, events = kb.unseen_events_for_sub(
            conn,
            task_id=tid,
            platform=platform,
            chat_id=chat_id,
            kinds=["completed", "blocked", "gave_up", "crashed", "timed_out"],
        )
        return events
    finally:
        conn.close()


def test_sendresult_failure_rewinds_cursor(tmp_path, monkeypatch):
    """SendResult(success=False) without an exception must count as a failed
    delivery — cursor rewound, event retried on the next tick. Previously the
    cursor advanced and the event was permanently lost."""
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "softfail.db"))
    kb.init_db()
    tid = _create_completed_subscription("telegram", "chat-1")

    adapter = SoftFailAdapter()
    runner = _make_runner({Platform.TELEGRAM: adapter})
    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert adapter.attempts >= 1
    assert [ev.kind for ev in _unseen_terminal_events(tid, "telegram", "chat-1")] == [
        "completed"
    ]


def test_apiserver_sub_wakes_real_session_via_self_post(tmp_path, monkeypatch):
    """An api_server subscription wakes the creator's REAL session by
    self-posting with the task's raw session_id — never handle_message (which
    would run the wake under a build_session_key()-derived key that can't
    match the raw X-Hermes-Session-Id session)."""
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "apiserver.db"))
    kb.init_db()
    tid = _create_completed_subscription(
        "api_server", "raw-sid-123", session_id="raw-sid-123",
    )

    posts = []

    async def fake_self_post(adapter, *, text, session_id):
        posts.append({"text": text, "session_id": session_id})

    import gateway.wake as wake_mod

    monkeypatch.setattr(wake_mod, "_self_post_chat_completion", fake_self_post)

    adapter = ApiServerLikeAdapter()
    runner = _make_runner({Platform.API_SERVER: adapter})
    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert adapter.handle_message_calls == [], (
        "api_server wake must not go through handle_message (wrong-session bug)"
    )
    assert len(posts) == 1
    assert posts[0]["session_id"] == "raw-sid-123"
    assert tid in posts[0]["text"]
    # The wake self-post IS the delivery on this path (no separate text-ping
    # fallback is attempted for stateless api_server subs) — cursor advances
    # once the wake succeeds.
    assert _unseen_terminal_events(tid, "api_server", "raw-sid-123") == []


def test_apiserver_missing_declared_artifact_blocks_wake_before_transport(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "missing-artifact.db"))
    kb.init_db()
    conn = kb.connect()
    try:
        tid = kb.create_task(
            conn,
            title="missing artifact",
            assignee="worker",
            session_id="raw-sid-artifact",
        )
        kb.add_notify_sub(
            conn,
            task_id=tid,
            platform="api_server",
            chat_id="raw-sid-artifact",
        )
        assert kb.complete_task(
            conn,
            tid,
            summary="done with missing deliverable",
            metadata={"artifacts": [str(tmp_path / "missing.pdf")]},
        )
    finally:
        conn.close()

    posts = []

    async def fake_self_post(adapter, *, text, session_id):
        posts.append({"text": text, "session_id": session_id})

    import gateway.wake as wake_mod

    monkeypatch.setattr(wake_mod, "_self_post_chat_completion", fake_self_post)
    adapter = ApiServerLikeAdapter()
    asyncio.run(
        _run_one_notifier_tick(
            monkeypatch, _make_runner({Platform.API_SERVER: adapter})
        )
    )

    assert posts == []
    assert adapter.send_calls == 0
    assert adapter.handle_message_calls == []
    conn = kb.connect()
    try:
        [sub] = kb.list_notify_subs(conn, task_id=tid)
        assert sub["delivery_claim_token"]
        assert sub["delivery_claim_expires"] is None
        kinds = [
            row["kind"]
            for row in conn.execute(
                "SELECT kind FROM task_events WHERE task_id = ? ORDER BY id", (tid,)
            ).fetchall()
        ]
    finally:
        conn.close()
    assert kinds.count("notification_delivery_unknown") == 1
    assert "notification_delivery_acked" not in kinds


def test_apiserver_valid_declared_artifact_is_unsupported_and_blocks_wake(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "valid-artifact.db"))
    monkeypatch.setenv("HERMES_KANBAN_WORKSPACES_ROOT", str(tmp_path / "workspaces"))
    monkeypatch.setenv("HERMES_KANBAN_ATTACHMENTS_ROOT", str(tmp_path / "attachments"))
    monkeypatch.setenv("HERMES_MEDIA_ALLOW_DIRS", str(tmp_path))
    kb.init_db()
    conn = kb.connect()
    try:
        tid = kb.create_task(
            conn,
            title="valid unsupported artifact",
            assignee="worker",
            session_id="raw-sid-valid-artifact",
        )
        task = kb.get_task(conn, tid)
        workspace = kb.resolve_workspace(task)
        kb.set_workspace_path(conn, tid, workspace)
        document = workspace / "valid.pdf"
        document.write_bytes(b"valid")
        kb.add_notify_sub(
            conn,
            task_id=tid,
            platform="api_server",
            chat_id="raw-sid-valid-artifact",
        )
        assert kb.complete_task(
            conn,
            tid,
            summary="done with valid deliverable",
            metadata={"artifacts": [str(document)]},
        )
        completed = [
            event for event in kb.list_events(conn, tid) if event.kind == "completed"
        ][-1]
    finally:
        conn.close()

    posts = []

    async def fake_self_post(adapter, *, text, session_id):
        posts.append({"text": text, "session_id": session_id})

    import gateway.wake as wake_mod

    monkeypatch.setattr(wake_mod, "_self_post_chat_completion", fake_self_post)
    adapter = ApiServerLikeAdapter()
    asyncio.run(
        _run_one_notifier_tick(
            monkeypatch, _make_runner({Platform.API_SERVER: adapter})
        )
    )

    assert posts == []
    assert adapter.send_calls == 0
    assert adapter.handle_message_calls == []
    conn = kb.connect()
    try:
        [sub] = kb.list_notify_subs(conn, task_id=tid)
        assert sub["last_event_id"] < completed.id
        assert sub["delivery_claim_cursor"] == completed.id
        assert sub["delivery_claim_token"]
        assert sub["delivery_claim_expires"] is None
        [unknown] = conn.execute(
            "SELECT payload FROM task_events WHERE task_id = ? "
            "AND kind = 'notification_delivery_unknown'",
            (tid,),
        ).fetchall()
        acked = conn.execute(
            "SELECT COUNT(*) FROM task_events WHERE task_id = ? "
            "AND kind = 'notification_delivery_acked'",
            (tid,),
        ).fetchone()[0]
    finally:
        conn.close()

    receipt = json.loads(unknown["payload"])["receipt"]
    assert acked == 0
    assert receipt["error_kind"] == "artifact_transport_unsupported"
    assert receipt["artifacts"] == {
        "attempted": 1,
        "delivered": 0,
        "failed": 1,
        "items": [
            {
                "index": 0,
                "kind": "document",
                "status": "rejected",
                "error_kind": "artifact_transport_unsupported",
            }
        ],
    }
    assert str(document) not in json.dumps(receipt, sort_keys=True)


def test_apiserver_scratch_prose_artifact_keeps_wake_without_artifact_contract(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "prose-artifact.db"))
    monkeypatch.setenv("HERMES_KANBAN_WORKSPACES_ROOT", str(tmp_path / "workspaces"))
    monkeypatch.setenv("HERMES_KANBAN_ATTACHMENTS_ROOT", str(tmp_path / "attachments"))
    monkeypatch.setenv("HERMES_MEDIA_ALLOW_DIRS", str(tmp_path))
    kb.init_db()
    conn = kb.connect()
    try:
        tid = kb.create_task(
            conn,
            title="legacy prose artifact",
            assignee="worker",
            session_id="raw-sid-prose-artifact",
        )
        task = kb.get_task(conn, tid)
        workspace = kb.resolve_workspace(task)
        kb.set_workspace_path(conn, tid, workspace)
        report = workspace / "legacy-report.pdf"
        report.write_bytes(b"legacy")
        kb.add_notify_sub(
            conn,
            task_id=tid,
            platform="api_server",
            chat_id="raw-sid-prose-artifact",
        )
        assert kb.complete_task(
            conn, tid, summary=f"legacy report available at {report}"
        )
        completed = [
            event for event in kb.list_events(conn, tid) if event.kind == "completed"
        ][-1]
        assert "artifacts" not in completed.payload
        assert len(completed.payload["prose_artifacts"]) == 1
    finally:
        conn.close()

    posts = []

    async def fake_self_post(adapter, *, text, session_id):
        posts.append({"text": text, "session_id": session_id})

    import gateway.wake as wake_mod

    monkeypatch.setattr(wake_mod, "_self_post_chat_completion", fake_self_post)
    adapter = ApiServerLikeAdapter()
    asyncio.run(
        _run_one_notifier_tick(
            monkeypatch, _make_runner({Platform.API_SERVER: adapter})
        )
    )

    assert len(posts) == 1
    assert adapter.send_calls == 0
    conn = kb.connect()
    try:
        [acked] = conn.execute(
            "SELECT payload FROM task_events WHERE task_id = ? "
            "AND kind = 'notification_delivery_acked'",
            (tid,),
        ).fetchall()
        unknown_count = conn.execute(
            "SELECT COUNT(*) FROM task_events WHERE task_id = ? "
            "AND kind = 'notification_delivery_unknown'",
            (tid,),
        ).fetchone()[0]
    finally:
        conn.close()
    receipt = json.loads(acked["payload"])["receipt"]
    assert unknown_count == 0
    assert receipt["artifacts"] == {
        "attempted": 0,
        "delivered": 0,
        "failed": 0,
        "items": [],
    }


def test_apiserver_failed_self_post_rewinds_cursor(tmp_path, monkeypatch):
    """A failed/exhausted wake self-post must NOT advance the cursor: on the
    api_server path the self-post IS the delivery, so advancing first would
    permanently lose the event behind a best-effort except. The claim is
    rewound and the event stays visible for the next tick's retry."""
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "apiserver_fail.db"))
    kb.init_db()
    tid = _create_completed_subscription(
        "api_server", "raw-sid-999", session_id="raw-sid-999",
    )

    async def failing_self_post(adapter, *, text, session_id):
        raise RuntimeError("self-post exhausted retries")

    import gateway.wake as wake_mod

    monkeypatch.setattr(wake_mod, "_self_post_chat_completion", failing_self_post)

    adapter = ApiServerLikeAdapter()
    runner = _make_runner({Platform.API_SERVER: adapter})
    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    # Event NOT lost: the cursor was rewound, so the completed event is still
    # unseen and will be re-claimed (and the self-post retried) next tick.
    assert [ev.kind for ev in _unseen_terminal_events(tid, "api_server", "raw-sid-999")] == [
        "completed"
    ]
    # And the failure was counted toward the drop threshold.
    assert list(runner._kanban_sub_fail_counts.values()) == [1]


def test_apiserver_self_post_succeeds_after_earlier_failure(tmp_path, monkeypatch):
    """The rewound event is retried on the next tick; a successful self-post
    then advances the cursor and clears the failure counter."""
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "apiserver_retry.db"))
    kb.init_db()
    tid = _create_completed_subscription(
        "api_server", "raw-sid-777", session_id="raw-sid-777",
    )

    calls = {"n": 0}

    async def flaky_self_post(adapter, *, text, session_id):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("transient outage")

    import gateway.wake as wake_mod

    monkeypatch.setattr(wake_mod, "_self_post_chat_completion", flaky_self_post)

    adapter = ApiServerLikeAdapter()
    runner = _make_runner({Platform.API_SERVER: adapter})
    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))
    assert calls["n"] == 1
    assert len(_unseen_terminal_events(tid, "api_server", "raw-sid-777")) == 1

    # Second tick: the re-claimed event's self-post succeeds → cursor advances.
    runner._running = True
    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))
    assert calls["n"] == 2
    assert _unseen_terminal_events(tid, "api_server", "raw-sid-777") == []
    assert runner._kanban_sub_fail_counts == {}


def test_apiserver_failure_budget_quarantines_durably_across_restart(
    tmp_path, monkeypatch
):
    import gateway.kanban_watchers as watcher_mod
    import gateway.wake as wake_mod

    monkeypatch.setattr(watcher_mod, "MAX_SEND_FAILURES", 2)
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "wake-budget.db"))
    kb.init_db()
    tid = _create_completed_subscription(
        "api_server", "raw-sid-budget", session_id="raw-sid-budget",
    )
    calls = {"n": 0}

    async def failing_self_post(adapter, *, text, session_id):
        calls["n"] += 1
        raise RuntimeError("definite synthetic wake failure")

    monkeypatch.setattr(wake_mod, "_self_post_chat_completion", failing_self_post)
    adapter = ApiServerLikeAdapter()
    first = _make_runner({Platform.API_SERVER: adapter})
    asyncio.run(_run_one_notifier_tick(monkeypatch, first))
    assert calls["n"] == 1

    second = _make_runner({Platform.API_SERVER: adapter})
    assert second._kanban_sub_fail_counts == {}
    asyncio.run(_run_one_notifier_tick(monkeypatch, second))
    assert calls["n"] == 2

    conn = kb.connect()
    try:
        [sub] = kb.list_notify_subs(conn, task_id=tid)
        assert sub["delivery_claim_token"]
        assert sub["delivery_claim_expires"] is None
        kinds = [
            row["kind"]
            for row in conn.execute(
                "SELECT kind FROM task_events WHERE task_id = ? "
                "AND kind IN ('notification_delivery_failed', "
                "'notification_delivery_exhausted') ORDER BY id",
                (tid,),
            ).fetchall()
        ]
    finally:
        conn.close()
    assert kinds == [
        "notification_delivery_failed",
        "notification_delivery_exhausted",
    ]

    after_restart = _make_runner({Platform.API_SERVER: adapter})
    assert after_restart._kanban_sub_fail_counts == {}
    asyncio.run(_run_one_notifier_tick(monkeypatch, after_restart))
    assert calls["n"] == 2


def test_apiserver_outer_timeout_is_unknown_and_never_replayed(tmp_path, monkeypatch):
    import gateway.wake as wake_mod

    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "wake-timeout.db"))
    kb.init_db()
    tid = _create_completed_subscription(
        "api_server", "raw-sid-timeout", session_id="raw-sid-timeout",
    )
    calls = {"n": 0}

    async def timeout_self_post(adapter, *, text, session_id):
        calls["n"] += 1
        raise asyncio.TimeoutError

    monkeypatch.setattr(wake_mod, "_self_post_chat_completion", timeout_self_post)
    adapter = ApiServerLikeAdapter()
    asyncio.run(
        _run_one_notifier_tick(
            monkeypatch, _make_runner({Platform.API_SERVER: adapter})
        )
    )
    asyncio.run(
        _run_one_notifier_tick(
            monkeypatch, _make_runner({Platform.API_SERVER: adapter})
        )
    )
    assert calls["n"] == 1

    conn = kb.connect()
    try:
        [sub] = kb.list_notify_subs(conn, task_id=tid)
        assert sub["delivery_claim_token"]
        assert sub["delivery_claim_expires"] is None
        unknown = conn.execute(
            "SELECT payload FROM task_events WHERE task_id = ? "
            "AND kind = 'notification_delivery_unknown'",
            (tid,),
        ).fetchall()
        acked = conn.execute(
            "SELECT COUNT(*) FROM task_events WHERE task_id = ? "
            "AND kind = 'notification_delivery_acked'",
            (tid,),
        ).fetchone()[0]
    finally:
        conn.close()
    assert len(unknown) == 1
    assert acked == 0
    assert json.loads(unknown[0]["payload"])["receipt"]["error_kind"] == "wake_timeout"
