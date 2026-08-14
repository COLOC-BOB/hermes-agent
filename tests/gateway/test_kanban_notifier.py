import asyncio
import json
import sqlite3
from pathlib import Path

import pytest

from gateway.config import Platform
from gateway.kanban_watchers import (
    _kanban_artifact_admission,
    _kanban_subscriber_hash,
)
from gateway.platforms.base import SendResult
from gateway.run import GatewayRunner
from hermes_cli import kanban_db as kb


class RecordingAdapter:
    def __init__(self):
        self.sent = []
        self.handled = []

    async def send(self, chat_id, text, metadata=None):
        self.sent.append({"chat_id": chat_id, "text": text, "metadata": metadata or {}})

    async def handle_message(self, event):
        self.handled.append(event)


class DisconnectedAdapters(dict):
    """Expose a platform during collection, then simulate disconnect on get()."""

    def get(self, key, default=None):
        return None


async def _run_one_notifier_tick(monkeypatch, runner):
    real_sleep = asyncio.sleep

    async def fake_sleep(delay):
        if delay == 5:
            return None
        runner._running = False
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    await runner._kanban_notifier_watcher(interval=1)


def _make_runner(adapter):
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    runner.adapters = {Platform.TELEGRAM: adapter}
    runner._kanban_sub_fail_counts = {}
    return runner


def _create_completed_subscription(summary="done once"):
    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="notify once", assignee="worker")
        kb.add_notify_sub(conn, task_id=tid, platform="telegram", chat_id="chat-1")
        kb.complete_task(conn, tid, summary=summary)
        return tid
    finally:
        conn.close()


def _unseen_terminal_events(tid):
    conn = kb.connect()
    try:
        _, events = kb.unseen_events_for_sub(
            conn,
            task_id=tid,
            platform="telegram",
            chat_id="chat-1",
            kinds=["completed", "blocked", "gave_up", "crashed", "timed_out"],
        )
        return events
    finally:
        conn.close()


def test_kanban_notifier_dedupes_board_slugs_pointing_to_same_db(tmp_path, monkeypatch):
    db_path = tmp_path / "shared-kanban.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    kb.write_board_metadata("alias-a", name="Alias A")
    kb.write_board_metadata("alias-b", name="Alias B")

    tid = _create_completed_subscription()

    adapter = RecordingAdapter()
    runner = _make_runner(adapter)

    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert len(adapter.sent) == 1
    assert "Kanban" in adapter.sent[0]["text"]
    assert tid in adapter.sent[0]["text"]


def test_kanban_notifier_claim_prevents_second_watcher_send(tmp_path, monkeypatch):
    db_path = tmp_path / "single-owner.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    tid = _create_completed_subscription()

    adapter1 = RecordingAdapter()
    adapter2 = RecordingAdapter()

    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter1)))
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter2)))

    assert len(adapter1.sent) == 1
    assert adapter2.sent == []


def test_delivery_intent_survives_crash_before_send_without_automatic_replay(
    tmp_path, monkeypatch
):
    db_path = tmp_path / "pre-send-crash.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    tid = _create_completed_subscription()

    conn = kb.connect()
    try:
        [sub] = kb.list_notify_subs(conn, task_id=tid)
        token, _old, cursor, events = kb.lease_notify_events_for_sub(
            conn,
            task_id=tid,
            platform=sub["platform"],
            chat_id=sub["chat_id"],
            thread_id=sub["thread_id"],
            kinds=("completed",),
            lease_seconds=1,
            now=10,
        )
        [event] = events
        subscriber_hash = _kanban_subscriber_hash(sub)
        receipt = {
            "delivery_id": f"kanban:default:subscriber:{subscriber_hash}:{tid}:{event.id}",
            "subscriber_hash": subscriber_hash,
            "event_id": event.id,
            "kind": event.kind,
            "platform": "telegram",
            "status": "delivery_inflight",
            "observed_at": 10,
            "artifacts": {
                "attempted": 0,
                "delivered": 0,
                "failed": 0,
                "items": [],
            },
        }
        assert kb.mark_notify_event_lease_inflight(
            conn,
            task_id=tid,
            platform="telegram",
            chat_id="chat-1",
            thread_id="",
            claim_token=token,
            event_id=cursor,
            receipt=receipt,
        )
    finally:
        conn.close()

    # Simulate a fresh watcher long after the original one crashed between
    # intent persistence and adapter.send(). The non-expiring intent owns the
    # delivery until an operator resolves it.
    adapter = RecordingAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))
    assert adapter.sent == []

    conn = kb.connect()
    try:
        [persisted_sub] = kb.list_notify_subs(conn, task_id=tid)
        assert persisted_sub["delivery_claim_token"] == token
        assert persisted_sub["delivery_claim_expires"] is None
        assert persisted_sub["last_event_id"] < event.id
        states = [
            row["kind"]
            for row in conn.execute(
                "SELECT kind FROM task_events WHERE task_id = ? "
                "AND kind LIKE 'notification_delivery_%' ORDER BY id",
                (tid,),
            ).fetchall()
        ]
    finally:
        conn.close()
    assert states == ["notification_delivery_inflight"]


def test_delivery_intent_is_atomically_acked_after_success(tmp_path, monkeypatch):
    db_path = tmp_path / "intent-ack.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    tid = _create_completed_subscription()

    adapter = ReceiptAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))

    assert len(adapter.sent) == 1
    conn = kb.connect()
    try:
        rows = conn.execute(
            "SELECT kind, payload FROM task_events WHERE task_id = ? "
            "AND kind LIKE 'notification_delivery_%' ORDER BY id",
            (tid,),
        ).fetchall()
    finally:
        conn.close()
    assert [row["kind"] for row in rows] == [
        "notification_delivery_inflight",
        "notification_delivery_acked",
    ]
    receipts = [json.loads(row["payload"])["receipt"] for row in rows]
    assert receipts[0]["delivery_id"] == receipts[1]["delivery_id"]
    assert receipts[1]["transport_message_id"] == "tg-1"


@pytest.mark.parametrize("ack_raises", [False, True])
def test_terminal_subscription_is_retained_when_lease_ack_loses_ownership(
    tmp_path, monkeypatch, ack_raises
):
    db_path = tmp_path / "lost-ack.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    tid = _create_completed_subscription()

    adapter = RecordingAdapter()
    runner = _make_runner(adapter)

    def fail_ack(*_args, **_kwargs):
        if ack_raises:
            raise sqlite3.OperationalError("synthetic ACK failure")
        return False

    monkeypatch.setattr(runner, "_kanban_advance", fail_ack)
    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))
    runner._running = True
    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert len(adapter.sent) == 1
    conn = kb.connect()
    try:
        [sub] = kb.list_notify_subs(conn, task_id=tid)
        assert sub["delivery_claim_token"]
        assert sub["delivery_claim_expires"] is None
        assert conn.execute(
            "SELECT COUNT(*) FROM task_events WHERE task_id = ? "
            "AND kind = 'notification_delivery_unknown'",
            (tid,),
        ).fetchone()[0] == 1
    finally:
        conn.close()


def test_silent_transition_advances_cursor_without_fabricated_delivery_ack(
    tmp_path, monkeypatch
):
    db_path = tmp_path / "silent-cursor.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    conn = kb.connect()
    try:
        tid = kb.create_task(
            conn,
            title="silent transition",
            assignee="worker",
            initial_status="scheduled",
        )
        kb.add_notify_sub(
            conn, task_id=tid, platform="telegram", chat_id="chat-1"
        )
        assert kb.unblock_task(conn, tid)
    finally:
        conn.close()

    adapter = RecordingAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))

    assert adapter.sent == []
    conn = kb.connect()
    try:
        assert conn.execute(
            "SELECT COUNT(*) FROM task_events WHERE task_id = ? "
            "AND kind = 'notification_cursor_advanced'",
            (tid,),
        ).fetchone()[0] == 1
        assert conn.execute(
            "SELECT COUNT(*) FROM task_events WHERE task_id = ? "
            "AND kind = 'notification_delivery_acked'",
            (tid,),
        ).fetchone()[0] == 0
    finally:
        conn.close()


def test_kanban_notifier_replays_telegram_dm_topic_delivery_metadata(tmp_path, monkeypatch):
    db_path = tmp_path / "dm-topic-metadata.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(
            conn,
            title="dm topic task",
            assignee="worker",
            session_id="agent:main:telegram:dm:chat-1",
        )
        kb.add_notify_sub(
            conn,
            task_id=tid,
            platform="telegram",
            chat_id="chat-1",
            thread_id="20197",
            delivery_metadata={
                "chat_type": "dm",
                "direct_messages_topic_id": "20197",
                "telegram_dm_topic_reply_fallback": True,
                "telegram_reply_to_message_id": "462",
                "thread_id": "20197",
            },
        )
        kb.complete_task(conn, tid, summary="done")
    finally:
        conn.close()

    adapter = RecordingAdapter()
    runner = _make_runner(adapter)
    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert len(adapter.sent) == 1
    metadata = adapter.sent[0]["metadata"]
    assert {
        key: metadata[key]
        for key in (
            "chat_type",
            "direct_messages_topic_id",
            "telegram_dm_topic_reply_fallback",
            "telegram_reply_to_message_id",
            "thread_id",
        )
    } == {
        "chat_type": "dm",
        "direct_messages_topic_id": "20197",
        "telegram_dm_topic_reply_fallback": True,
        "telegram_reply_to_message_id": "462",
        "thread_id": "20197",
    }
    assert metadata["correlation_id"] == tid
    assert metadata["destination_thread_id"] == "20197"
    assert len(metadata["subscriber_hash"]) == 64
    assert f":{tid}:" in metadata["delivery_id"]
    assert len(adapter.handled) == 1
    assert adapter.handled[0].source.chat_type == "dm"
    assert adapter.handled[0].source.thread_id == "20197"


def test_kanban_notifier_rewinds_claim_if_adapter_disconnects(tmp_path, monkeypatch):
    db_path = tmp_path / "adapter-disconnect.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    tid = _create_completed_subscription()

    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    runner.adapters = DisconnectedAdapters({Platform.TELEGRAM: RecordingAdapter()})
    runner._kanban_sub_fail_counts = {}

    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert [ev.kind for ev in _unseen_terminal_events(tid)] == ["completed"]


def test_active_named_profile_subscription_is_delivered(tmp_path, monkeypatch):
    """A sub stamped with the gateway's own named profile uses self.adapters.

    Regression for #71340: on a standalone (non-multiplex) gateway running a
    named profile, _authorization_adapter() used to treat the active name as a
    multiplex secondary, find no _profile_adapters entry, fail closed, and
    rewind the claim forever — silent zero-delivery.
    """
    db_path = tmp_path / "actionable-block.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    reason = "AGE-39 — https://linear.example/AGE-39 — publishing verified."
    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="approval", assignee="publisher")
        kb.add_notify_sub(
            conn,
            task_id=tid,
            platform="telegram",
            chat_id="chat-1",
            notifier_profile="main",
        )
        kb.block_task(conn, tid, reason=reason, kind="needs_input")
    finally:
        conn.close()

    adapter = RecordingAdapter()
    runner = _make_runner(adapter)
    runner._active_profile_name = lambda: "main"

    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert len(adapter.sent) == 1
    message = adapter.sent[0]["text"]
    assert tid in message
    assert "blocked" in message


def test_kanban_db_path_is_test_isolated_from_real_home():
    hermes_home = Path(kb.kanban_home())
    production_db = Path.home() / ".hermes" / "kanban.db"
    assert kb.kanban_db_path().resolve() != production_db.resolve()

    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="x", assignee="worker")
        kb.add_notify_sub(conn, task_id=tid, platform="telegram", chat_id="chat-1")
    finally:
        conn.close()

    assert kb.kanban_db_path().resolve().is_relative_to(hermes_home.resolve())
    assert kb.kanban_db_path().resolve() != production_db.resolve()


class FailingAdapter:
    """Adapter whose send() always raises, simulating a transient send error."""

    def __init__(self):
        self.attempts = 0

    async def send(self, chat_id, text, metadata=None):
        self.attempts += 1
        raise RuntimeError("simulated send failure")


def test_kanban_notifier_rewinds_claim_on_send_exception(tmp_path, monkeypatch):
    """A raising adapter rewinds the claim so the next tick can retry.

    This is the second rewind path (distinct from the adapter-disconnect path
    in test_kanban_notifier_rewinds_claim_if_adapter_disconnects). Here the
    adapter is connected and the send call actually fires; the claim must
    still rewind so the event isn't lost when send() raises mid-tick.
    """
    db_path = tmp_path / "send-failure.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    tid = _create_completed_subscription()

    adapter = FailingAdapter()
    runner = _make_runner(adapter)

    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    # Send was attempted (so we exercised the failure path, not just the
    # disconnect path) and the claim was rewound — the unseen-events query
    # still returns the event for retry on the next tick.
    assert adapter.attempts >= 1, "send should have been attempted at least once"
    assert [ev.kind for ev in _unseen_terminal_events(tid)] == ["completed"]


class ReportedFailureAdapter:
    """Adapter that REPORTS failure via SendResult(success=False) instead of
    raising — the exact contract the Telegram adapter uses for 'Not connected'
    and degraded-send paths."""

    def __init__(self):
        self.attempts = 0

    async def send(self, chat_id, text, metadata=None):
        self.attempts += 1
        from gateway.platforms.base import SendResult
        return SendResult(success=False, error="Not connected")


def test_kanban_notifier_rewinds_claim_on_reported_send_failure(tmp_path, monkeypatch):
    """A non-raising SendResult(success=False) must NOT advance the cursor.

    Regression for the silent-drop bug: the notifier used to discard send()'s
    return value, so a reported (not raised) failure — e.g. Telegram mid-
    reconnect after a gateway restart — fell through to the success branch,
    marked the event seen, and lost the notification forever. The event must
    remain unseen for retry, exactly like the raised-exception path.
    """
    db_path = tmp_path / "reported-failure.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    tid = _create_completed_subscription()

    adapter = ReportedFailureAdapter()
    runner = _make_runner(adapter)

    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert adapter.attempts >= 1, "send should have been attempted"
    assert [ev.kind for ev in _unseen_terminal_events(tid)] == ["completed"], (
        "a reported send failure must rewind the claim, not silently drop the event"
    )


def test_push_failure_budget_is_durable_and_quarantines_across_restart(
    tmp_path, monkeypatch
):
    import gateway.kanban_watchers as watcher_mod

    monkeypatch.setattr(watcher_mod, "MAX_SEND_FAILURES", 2)
    db_path = tmp_path / "push-failure-budget.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    tid = _create_completed_subscription()
    adapter = ReportedFailureAdapter()

    first = _make_runner(adapter)
    asyncio.run(_run_one_notifier_tick(monkeypatch, first))
    assert adapter.attempts == 1
    assert list(first._kanban_sub_fail_counts.values()) == [1]

    # A fresh watcher has an empty in-memory counter. The second failure still
    # reaches the durable threshold because task_events owns the budget.
    second = _make_runner(adapter)
    assert second._kanban_sub_fail_counts == {}
    asyncio.run(_run_one_notifier_tick(monkeypatch, second))
    assert adapter.attempts == 2
    assert list(second._kanban_sub_fail_counts.values()) == [2]

    conn = kb.connect()
    try:
        [sub] = kb.list_notify_subs(conn, task_id=tid)
        assert sub["delivery_claim_token"]
        assert sub["delivery_claim_expires"] is None
        states = [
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
    assert states == [
        "notification_delivery_failed",
        "notification_delivery_exhausted",
    ]

    after_restart_adapter = ReportedFailureAdapter()
    after_restart = _make_runner(after_restart_adapter)
    assert after_restart._kanban_sub_fail_counts == {}
    asyncio.run(_run_one_notifier_tick(monkeypatch, after_restart))
    assert after_restart_adapter.attempts == 0


def test_notifier_redelivers_same_kind_on_dispatch_cycle(tmp_path, monkeypatch):
    """A retry cycle (crashed → reclaimed → crashed) notifies the user twice.

    Before #21398 the notifier auto-unsubscribed on any terminal event kind
    (gave_up / crashed / timed_out), so the second crash in a respawn cycle
    silently dropped — the subscription was already gone. This test pins the
    new contract: subscription survives non-final terminal events; the
    cursor handles dedup.

    Two crashes ten seconds apart on the same task — both should land on
    the adapter.
    """
    db_path = tmp_path / "redeliver-cycle.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="cycle test", assignee="worker")
        kb.add_notify_sub(conn, task_id=tid, platform="telegram", chat_id="chat-1")
        # First crash — fired by the dispatcher when the worker PID dies.
        kb._append_event(conn, tid, kind="crashed")
    finally:
        conn.close()

    adapter = RecordingAdapter()
    runner = _make_runner(adapter)
    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    # First crash delivered.
    assert len(adapter.sent) == 1
    assert "crashed" in adapter.sent[0]["text"].lower()

    # Subscription survives — the cursor advanced past event #1, but the
    # row is still there.
    conn = kb.connect()
    try:
        subs = kb.list_notify_subs(conn, tid)
        assert len(subs) == 1, (
            "Subscription must survive a crashed event so a respawn-cycle "
            "second crash also notifies the user (issue #21398)."
        )

        # Second crash — same task, same dispatcher (or a respawn). Append
        # another event to simulate the dispatcher firing crashed a second
        # time during retry.
        kb._append_event(conn, tid, kind="crashed")
    finally:
        conn.close()

    # New tick: the second event has a fresh id past the cursor advance,
    # so it gets claimed and delivered.
    runner = _make_runner(adapter)
    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert len(adapter.sent) == 2, (
        f"Second crashed event should also notify; got {len(adapter.sent)} "
        f"deliveries (texts: {[d['text'] for d in adapter.sent]})"
    )
    assert "crashed" in adapter.sent[1]["text"].lower()


def test_notifier_delivers_subscription_owned_by_active_profile(tmp_path, monkeypatch):
    """A single-profile gateway stamps active profile but keeps adapters primary."""
    db_path = tmp_path / "active-profile-owner.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="owned by active profile", assignee="worker")
        kb.add_notify_sub(
            conn,
            task_id=tid,
            platform="telegram",
            chat_id="chat-1",
            notifier_profile="dev",
        )
        kb.complete_task(conn, tid, summary="done")
    finally:
        conn.close()

    adapter = RecordingAdapter()
    runner = _make_runner(adapter)
    runner._active_profile_name = lambda: "dev"

    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert len(adapter.sent) == 1
    assert tid in adapter.sent[0]["text"]


def test_notifier_owning_profile_adapter_no_default_fallback(tmp_path, monkeypatch):
    """A subscription owned by a secondary profile whose profile-adapter
    registry entry EXISTS but lacks this platform must NOT fall back to the
    default profile's same-platform adapter — the notifier must route through
    the shared ``_authorization_adapter`` chokepoint, which forbids that
    fallback (gateway/authz_mixin.py). Delivering via the default profile's bot
    is the exact cross-profile mis-delivery this whole change exists to fix
    (`[230002] Bot can NOT be out of the chat`).

    Mutation check: reverting kanban_watchers.py's adapter selection to the old
    inline ``if adapter is None: adapter = self.adapters.get(plat)`` fallback
    makes this test FAIL (the default adapter receives the delivery).
    """
    db_path = tmp_path / "profile-no-fallback.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="owned by beta", assignee="worker")
        # Subscription is owned by profile "beta".
        kb.add_notify_sub(
            conn, task_id=tid, platform="telegram", chat_id="chat-beta",
            notifier_profile="beta",
        )
        kb.complete_task(conn, tid, summary="done")
    finally:
        conn.close()

    default_adapter = RecordingAdapter()
    other_adapter = RecordingAdapter()
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    # Default profile has a telegram adapter …
    runner.adapters = {Platform.TELEGRAM: default_adapter}
    # … and profile "beta" HAS a non-empty registry entry (so it passes the
    # notifier's upstream skip-filter, which only skips owning profiles with NO
    # adapter at all), but that entry does NOT contain a telegram adapter — beta
    # connected a different platform (discord). The telegram sub owned by beta
    # must therefore resolve to NO adapter, not silently borrow the default
    # profile's telegram bot.
    runner._profile_adapters = {"beta": {Platform.DISCORD: other_adapter}}
    runner._kanban_sub_fail_counts = {}

    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    # The default profile's adapter must never receive beta's notification.
    assert default_adapter.sent == [], (
        "Owning-profile subscription must not fall back to the default "
        f"profile's adapter; got {default_adapter.sent!r}"
    )
    assert other_adapter.sent == [], (
        f"beta's discord adapter must not receive a telegram sub; got {other_adapter.sent!r}"
    )
    # The claim is rewound (adapter resolved to None → treated as disconnected),
    # so the event is still unseen and will deliver once beta's adapter connects.
    assert [ev.kind for ev in _unseen_terminal_events_for(tid, "chat-beta")] == ["completed"]


def test_notifier_claims_platform_only_a_secondary_profile_owns(tmp_path, monkeypatch):
    """A subscription owned by a secondary profile on a platform the DEFAULT
    profile never connected must still be claimed and delivered.

    Regression: the ``_collect()`` pre-filter built ``active_platforms``
    solely from ``self.adapters`` (the default profile). A sub owned by
    profile "beta" on "discord", where beta genuinely has a live discord
    adapter but the default profile has no discord adapter at all, was
    dropped by that pre-filter (``platform not in active_platforms``)
    before ``claim_unseen_events_for_sub`` ever ran — unlike the
    disconnected-adapter path, an unclaimed event is never rewound, so this
    was a permanent, silent notification loss, not a retryable one. This
    directly contradicts the feature's own purpose (routing notifications
    via the owning profile), and is the same cross-profile-adapter-lookup
    class the delivery-side chokepoint in
    ``test_notifier_owning_profile_adapter_no_default_fallback`` already
    guards — just one gate earlier.
    """
    db_path = tmp_path / "secondary-only-platform.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="owned by beta on discord", assignee="worker")
        kb.add_notify_sub(
            conn, task_id=tid, platform="discord", chat_id="chat-beta",
            notifier_profile="beta",
        )
        kb.complete_task(conn, tid, summary="done")
    finally:
        conn.close()

    beta_adapter = RecordingAdapter()
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    # Default profile has NO discord adapter at all.
    runner.adapters = {Platform.TELEGRAM: RecordingAdapter()}
    # Secondary profile "beta" has a live discord adapter.
    runner._profile_adapters = {"beta": {Platform.DISCORD: beta_adapter}}
    runner._kanban_sub_fail_counts = {}

    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert len(beta_adapter.sent) == 1, (
        f"beta's discord adapter should have received the notification; got {beta_adapter.sent!r}"
    )


def test_notifier_wakeup_uses_subscription_chat_type(tmp_path, monkeypatch):
    db_path = tmp_path / "chat-type-wakeup.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(
            conn,
            title="dm requester",
            assignee="worker",
            session_id="origin-session",
        )
        kb.add_notify_sub(
            conn,
            task_id=tid,
            platform="telegram",
            chat_id="chat-dm",
            chat_type="dm",
        )
        kb.complete_task(conn, tid, summary="done")
    finally:
        conn.close()

    adapter = RecordingAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))

    assert len(adapter.sent) == 1
    assert len(adapter.handled) == 1
    assert adapter.handled[0].source.chat_type == "dm"

    # The wake must resume the creator's real DM session key — the whole bug
    # was that a hardcoded chat_type="group" made build_session_key() produce
    # a group-scoped key (a NEW session) instead of the ":dm:<chat_id>" shape
    # the original conversation runs under (#56580 / #68874).
    from gateway.session import build_session_key

    wake_key = build_session_key(adapter.handled[0].source)
    assert wake_key == "agent:main:telegram:dm:chat-dm"
    assert ":group:" not in wake_key


def test_auto_subscribe_persists_session_chat_type(tmp_path, monkeypatch):
    db_path = tmp_path / "auto-sub-chat-type.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    from gateway.session_context import clear_session_vars, set_session_vars
    from tools import kanban_tools

    monkeypatch.setattr(
        kanban_tools,
        "load_config",
        lambda: {"kanban": {"auto_subscribe_on_create": True}},
    )

    tokens = set_session_vars(
        platform="telegram",
        chat_id="chat-dm",
        chat_type="dm",
    )
    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="auto sub", assignee="worker")

        assert kanban_tools._maybe_auto_subscribe(conn, tid) is True
        [sub] = kb.list_notify_subs(conn, task_id=tid)
        assert sub["chat_type"] == "dm"
    finally:
        conn.close()
        clear_session_vars(tokens)


def test_notify_sub_migration_adds_chat_type_to_legacy_table(tmp_path, monkeypatch):
    db_path = tmp_path / "legacy-notify-sub.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))

    legacy = sqlite3.connect(db_path)
    try:
        legacy.execute(
            """
            CREATE TABLE kanban_notify_subs (
                task_id       TEXT NOT NULL,
                platform      TEXT NOT NULL,
                chat_id       TEXT NOT NULL,
                thread_id     TEXT NOT NULL DEFAULT '',
                user_id       TEXT,
                notifier_profile TEXT,
                created_at    INTEGER NOT NULL,
                last_event_id INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (task_id, platform, chat_id, thread_id)
            )
            """
        )
        legacy.commit()
    finally:
        legacy.close()

    kb.init_db()
    conn = kb.connect()
    try:
        cols = {
            row["name"] for row in conn.execute("PRAGMA table_info(kanban_notify_subs)")
        }
        assert "chat_type" in cols

        tid = kb.create_task(conn, title="legacy sub", assignee="worker")
        kb.add_notify_sub(
            conn,
            task_id=tid,
            platform="telegram",
            chat_id="chat-dm",
            chat_type="dm",
        )
        [sub] = kb.list_notify_subs(conn, task_id=tid)
        assert sub["chat_type"] == "dm"
    finally:
        conn.close()


def _unseen_terminal_events_for(tid, chat_id):
    conn = kb.connect()
    try:
        _, events = kb.unseen_events_for_sub(
            conn,
            task_id=tid,
            platform="telegram",
            chat_id=chat_id,
            kinds=["completed", "blocked", "gave_up", "crashed", "timed_out"],
        )
        return events
    finally:
        conn.close()


def test_kanban_notifier_isolates_per_subscription_failure(tmp_path, monkeypatch):
    """One bad subscription must not block delivery for all others.

    Regression for #59269: when lease_notify_events_for_sub raises for one
    subscription, the entire notifier tick used to abort — silently blocking
    delivery for every other subscription.
    """
    db_path = tmp_path / "isolation.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    # Create two tasks with subscriptions and complete both. The BAD task is
    # created first: list_notify_subs() has no ORDER BY, so SQLite's natural
    # scan returns insertion order — the failing subscription must be
    # processed BEFORE the good one or this test passes even without the
    # per-subscription isolation (the good delivery happens before the tick
    # aborts). A deterministic-order shim below removes the reliance on the
    # scan order entirely.
    conn = kb.connect()
    try:
        tid_bad = kb.create_task(conn, title="bad task", assignee="worker")
        kb.add_notify_sub(conn, task_id=tid_bad, platform="telegram", chat_id="chat-bad")
        kb.complete_task(conn, tid_bad, summary="done")

        tid_good = kb.create_task(conn, title="good task", assignee="worker")
        kb.add_notify_sub(conn, task_id=tid_good, platform="telegram", chat_id="chat-good")
        kb.complete_task(conn, tid_good, summary="done")
    finally:
        conn.close()

    original_claim = kb.lease_notify_events_for_sub

    def selective_claim(conn, task_id, **kwargs):
        if task_id == tid_bad:
            raise RuntimeError("simulated DB corruption for bad task")
        return original_claim(conn, task_id=task_id, **kwargs)

    monkeypatch.setattr(kb, "lease_notify_events_for_sub", selective_claim)

    # Force the failing subscription to be iterated FIRST regardless of the
    # unordered SELECT's scan order.
    original_list = kb.list_notify_subs

    def bad_first(conn, task_id=None):
        subs = original_list(conn, task_id)
        return sorted(subs, key=lambda s: 0 if s["task_id"] == tid_bad else 1)

    monkeypatch.setattr(kb, "list_notify_subs", bad_first)

    adapter = RecordingAdapter()
    runner = _make_runner(adapter)

    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    # The good task must still be delivered despite the bad task failing.
    assert len(adapter.sent) == 1
    assert tid_good in adapter.sent[0]["text"]


def test_notifier_delivers_block_loop_detected_triage_ping(tmp_path, monkeypatch):
    """A `block_loop_detected` event must reach the subscriber as a triage ping.

    Regression for the silent-triage gap (PR #62712): kanban_db routes a task
    to `triage` after BLOCK_RECURRENCE_LIMIT re-blocks for the same cause and
    emits ONLY a `block_loop_detected` event — no `blocked`/`status` event.
    Before `block_loop_detected` joined TERMINAL_KINDS with its own message
    branch, that one transition (the whole point of which is to force human
    attention) produced zero notification and the task stalled in triage
    silently.
    """
    db_path = tmp_path / "block-loop.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="loops forever", assignee="worker")
        kb.add_notify_sub(conn, task_id=tid, platform="telegram", chat_id="chat-1")
        kb._append_event(
            conn, tid, "block_loop_detected",
            {"reason": "needs credentials", "kind": "needs_input",
             "recurrences": 2, "limit": kb.BLOCK_RECURRENCE_LIMIT},
        )
    finally:
        conn.close()

    adapter = RecordingAdapter()
    runner = _make_runner(adapter)

    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert len(adapter.sent) == 1, "block_loop_detected must produce a notification"
    text = adapter.sent[0]["text"]
    assert "TRIAGE" in text
    assert tid in text
    assert "needs credentials" in text
    # Cursor advanced: the event is claimed and not re-delivered.
    conn = kb.connect()
    try:
        _, remaining = kb.unseen_events_for_sub(
            conn, task_id=tid, platform="telegram", chat_id="chat-1",
            kinds=["block_loop_detected"],
        )
    finally:
        conn.close()
    assert remaining == []


class ReceiptAdapter(RecordingAdapter):
    async def send(self, chat_id, text, metadata=None):
        await super().send(chat_id, text, metadata=metadata)
        return SendResult(
            success=True,
            message_id=f"tg-{len(self.sent)}",
        )


def test_notifier_passes_redacted_receipt_only_after_send_success(
    tmp_path, monkeypatch
):
    db_path = tmp_path / "receipt.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    qualification_id = "arbor-v2-qual-20260814T160500Z"

    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="qualification receipt", assignee="tester")
        kb.add_notify_sub(
            conn,
            task_id=tid,
            platform="telegram",
            chat_id="private-chat-a",
            thread_id="68",
            notifier_profile="main",
            delivery_metadata={
                "correlation_id": qualification_id,
                "lane": "execution_watch",
                "routing_profile": "tester",
                "destination_thread_id": "68",
            },
        )
        kb.complete_task(conn, tid, summary="synthetic delivery")
    finally:
        conn.close()

    receipts = []
    adapter = ReceiptAdapter()
    runner = _make_runner(adapter)
    runner._active_profile_name = lambda: "main"

    def capture_ack(_sub, _cursor, _board=None, _claim=None, receipt=None):
        receipts.append(receipt)
        return True

    monkeypatch.setattr(runner, "_kanban_advance", capture_ack)
    monkeypatch.setattr(runner, "_kanban_unsub", lambda *_args, **_kwargs: True)
    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert len(receipts) == 1
    receipt = receipts[0]
    assert receipt["event_id"] > 0
    assert receipt["kind"] == "completed"
    assert receipt["correlation_id"] == qualification_id
    assert receipt["profile"] == "tester"
    assert receipt["lane"] == "execution_watch"
    assert receipt["destination_thread_id"] == "68"
    assert receipt["transport_message_id"] == "tg-1"
    assert receipt["delivery_id"] == adapter.sent[0]["metadata"]["delivery_id"]
    assert receipt["subscriber_hash"] == adapter.sent[0]["metadata"]["subscriber_hash"]
    assert receipt["artifacts"] == {
        "attempted": 0,
        "delivered": 0,
        "failed": 0,
        "items": [],
    }
    serialized = json.dumps(receipt, sort_keys=True)
    assert "private-chat-a" not in serialized
    assert "chat_id" not in serialized


def test_notifier_does_not_build_receipt_when_send_fails(tmp_path, monkeypatch):
    db_path = tmp_path / "no-failed-receipt.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()
    tid = _create_completed_subscription()
    acks = []
    runner = _make_runner(ReportedFailureAdapter())

    def capture_ack(*_args, **kwargs):
        acks.append(kwargs.get("receipt"))
        return True

    monkeypatch.setattr(runner, "_kanban_advance", capture_ack)
    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert acks == []
    assert [ev.kind for ev in _unseen_terminal_events(tid)] == ["completed"]


def test_notifier_delivery_ids_are_scoped_per_subscriber(tmp_path, monkeypatch):
    db_path = tmp_path / "subscriber-delivery-id.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="multi subscriber", assignee="worker")
        for chat_id in ("private-chat-a", "private-chat-b"):
            kb.add_notify_sub(
                conn,
                task_id=tid,
                platform="telegram",
                chat_id=chat_id,
                thread_id="16",
            )
        kb.complete_task(conn, tid, summary="done")
    finally:
        conn.close()

    receipts = []
    adapter = ReceiptAdapter()
    runner = _make_runner(adapter)

    def capture_ack(_sub, _cursor, _board=None, _claim=None, receipt=None):
        receipts.append(receipt)
        return True

    monkeypatch.setattr(runner, "_kanban_advance", capture_ack)
    monkeypatch.setattr(runner, "_kanban_unsub", lambda *_args, **_kwargs: True)
    asyncio.run(_run_one_notifier_tick(monkeypatch, runner))

    assert len(receipts) == 2
    assert len({item["delivery_id"] for item in receipts}) == 2
    assert len({item["subscriber_hash"] for item in receipts}) == 2
    for receipt in receipts:
        assert f":{tid}:" in receipt["delivery_id"]
        serialized = json.dumps(receipt, sort_keys=True)
        assert "private-chat-a" not in serialized
        assert "private-chat-b" not in serialized


def test_durable_intent_and_ack_are_isolated_per_subscriber(tmp_path, monkeypatch):
    db_path = tmp_path / "subscriber-intent-state.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="durable multi subscriber", assignee="worker")
        for chat_id in ("private-chat-a", "private-chat-b"):
            kb.add_notify_sub(
                conn,
                task_id=tid,
                platform="telegram",
                chat_id=chat_id,
                thread_id="16",
            )
        kb.complete_task(conn, tid, summary="done")
    finally:
        conn.close()

    adapter = ReceiptAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))
    assert len(adapter.sent) == 2

    conn = kb.connect()
    try:
        rows = conn.execute(
            "SELECT kind, payload FROM task_events WHERE task_id = ? "
            "AND kind LIKE 'notification_delivery_%' ORDER BY id",
            (tid,),
        ).fetchall()
    finally:
        conn.close()
    assert [row["kind"] for row in rows].count("notification_delivery_inflight") == 2
    assert [row["kind"] for row in rows].count("notification_delivery_acked") == 2
    state_by_delivery: dict[str, list[str]] = {}
    subscriber_by_delivery: dict[str, str] = {}
    for row in rows:
        payload = json.loads(row["payload"])
        receipt = payload["receipt"]
        delivery_id = receipt["delivery_id"]
        state_by_delivery.setdefault(delivery_id, []).append(row["kind"])
        subscriber_by_delivery[delivery_id] = receipt["subscriber_hash"]
    assert len(state_by_delivery) == 2
    assert len(set(subscriber_by_delivery.values())) == 2
    assert set(map(tuple, state_by_delivery.values())) == {
        (
            "notification_delivery_inflight",
            "notification_delivery_acked",
        )
    }


def test_artifact_outcome_records_success_and_failure_without_local_paths(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("HERMES_MEDIA_ALLOW_DIRS", str(tmp_path))
    image = tmp_path / "private-chart.png"
    document = tmp_path / "private-report.pdf"
    image.write_bytes(b"png")
    document.write_bytes(b"pdf")

    class ArtifactAdapter:
        from gateway.platforms.base import BasePlatformAdapter

        extract_local_files = staticmethod(BasePlatformAdapter.extract_local_files)

        async def send_multiple_images(self, **_kwargs):
            return SendResult(success=True, message_id="tg-image")

        async def send_document(self, **_kwargs):
            return SendResult(
                success=False,
                error="redacted transport failure",
                error_kind="transient",
            )

    runner = GatewayRunner.__new__(GatewayRunner)
    outcome = asyncio.run(
        runner._deliver_kanban_artifacts(
            adapter=ArtifactAdapter(),
            chat_id="private-chat-a",
            metadata={"thread_id": "1490"},
            event_payload={"artifacts": [str(image), str(document)]},
            task=None,
        )
    )

    assert outcome["attempted"] == 2
    assert outcome["delivered"] == 1
    assert outcome["failed"] == 1
    assert [item["status"] for item in outcome["items"]] == [
        "delivered",
        "failed",
    ]
    assert outcome["items"][0]["transport_message_id"] == "tg-image"
    assert outcome["items"][1]["error_kind"] == "transient"
    serialized = json.dumps(outcome, sort_keys=True)
    assert str(tmp_path) not in serialized
    assert "private-chart.png" not in serialized
    assert "private-report.pdf" not in serialized
    assert "redacted transport failure" not in serialized


@pytest.mark.parametrize(
    ("case", "expected_error"),
    (("missing", "artifact_missing"), ("not_allowed", "artifact_not_allowed")),
)
def test_explicit_artifact_admission_failure_blocks_all_transport_and_ack(
    tmp_path, monkeypatch, case, expected_error
):
    db_path = tmp_path / f"artifact-admission-{case}.db"
    allowed = tmp_path / "allowed"
    allowed.mkdir()
    rejected = tmp_path / "rejected"
    rejected.mkdir()
    declared = (
        allowed / "missing-report.pdf"
        if case == "missing"
        else rejected / "unsafe-report.pdf"
    )
    if case == "not_allowed":
        declared.write_bytes(b"unsafe")
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    monkeypatch.setenv("HERMES_MEDIA_ALLOW_DIRS", str(allowed))
    monkeypatch.setenv("HERMES_MEDIA_DELIVERY_STRICT", "1")
    monkeypatch.setenv("HERMES_MEDIA_TRUST_RECENT_FILES", "0")
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title=f"artifact {case}", assignee="worker")
        kb.add_notify_sub(
            conn, task_id=tid, platform="telegram", chat_id="chat-1"
        )
        assert kb.complete_task(
            conn,
            tid,
            summary="completed with declared document",
            metadata={"artifacts": [str(declared)]},
        )
        completed = [
            event for event in kb.list_events(conn, tid) if event.kind == "completed"
        ][-1]
    finally:
        conn.close()

    class AdmissionGuardAdapter(ReceiptAdapter):
        def __init__(self):
            super().__init__()
            self.artifact_calls = []

        async def send_document(self, **kwargs):
            self.artifact_calls.append(("document", kwargs))
            return SendResult(success=True, message_id="unexpected-document")

        async def send_multiple_images(self, **kwargs):
            self.artifact_calls.append(("images", kwargs))
            return SendResult(success=True, message_id="unexpected-images")

        async def send_video(self, **kwargs):
            self.artifact_calls.append(("video", kwargs))
            return SendResult(success=True, message_id="unexpected-video")

    adapter = AdmissionGuardAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))

    assert adapter.sent == []
    assert adapter.artifact_calls == []
    conn = kb.connect()
    try:
        [sub] = kb.list_notify_subs(conn, task_id=tid)
        assert sub["last_event_id"] < completed.id
        assert sub["delivery_claim_cursor"] == completed.id
        assert sub["delivery_claim_token"]
        assert sub["delivery_claim_expires"] is None
        rows = conn.execute(
            "SELECT kind, payload FROM task_events WHERE task_id = ? "
            "AND kind LIKE 'notification_delivery_%' ORDER BY id",
            (tid,),
        ).fetchall()
    finally:
        conn.close()

    assert [row["kind"] for row in rows] == [
        "notification_delivery_inflight",
        "notification_delivery_unknown",
    ]
    payload = json.loads(rows[-1]["payload"])
    receipt = payload["receipt"]
    assert payload["source_event_id"] == completed.id
    assert receipt["status"] == "delivery_incomplete"
    assert receipt["error_kind"] == "artifact_admission_failed"
    assert receipt["transport_message_id"] is None
    assert receipt["artifacts"] == {
        "attempted": 1,
        "delivered": 0,
        "failed": 1,
        "items": [
            {
                "index": 0,
                "kind": "document",
                "status": "rejected",
                "error_kind": expected_error,
            }
        ],
    }
    serialized = json.dumps(receipt, sort_keys=True)
    assert str(declared) not in serialized
    assert declared.name not in serialized


def test_valid_explicit_artifact_keeps_text_upload_and_acked_1_1_0_path(
    tmp_path, monkeypatch
):
    db_path = tmp_path / "artifact-admission-valid.db"
    document = tmp_path / "valid-report.pdf"
    document.write_bytes(b"valid")
    alias_dir = tmp_path / "alias"
    alias_dir.mkdir()
    document_alias = alias_dir / ".." / document.name
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    monkeypatch.setenv("HERMES_MEDIA_ALLOW_DIRS", str(tmp_path))
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="valid artifact", assignee="worker")
        kb.add_notify_sub(
            conn, task_id=tid, platform="telegram", chat_id="chat-1"
        )
        assert kb.complete_task(
            conn,
            tid,
            summary="completed with valid document",
            metadata={"artifacts": [str(document), str(document_alias)]},
        )
    finally:
        conn.close()

    class ValidArtifactAdapter(ReceiptAdapter):
        def __init__(self):
            super().__init__()
            self.documents = []

        async def send_document(self, **kwargs):
            self.documents.append(kwargs)
            return SendResult(success=True, message_id="tg-document")

    adapter = ValidArtifactAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))

    assert len(adapter.sent) == 1
    assert len(adapter.documents) == 1
    conn = kb.connect()
    try:
        rows = conn.execute(
            "SELECT kind, payload FROM task_events WHERE task_id = ? "
            "AND kind IN ('notification_delivery_inflight', "
            "'notification_delivery_acked', 'notification_delivery_unknown') "
            "ORDER BY id",
            (tid,),
        ).fetchall()
    finally:
        conn.close()

    assert [row["kind"] for row in rows] == [
        "notification_delivery_inflight",
        "notification_delivery_acked",
    ]
    intent = json.loads(rows[0]["payload"])["receipt"]
    acked = json.loads(rows[1]["payload"])["receipt"]
    assert intent["artifacts"] == {
        "attempted": 1,
        "delivered": 0,
        "failed": 0,
        "items": [{"index": 0, "kind": "document", "status": "pending"}],
    }
    assert acked["artifacts"] == {
        "attempted": 1,
        "delivered": 1,
        "failed": 0,
        "items": [{"index": 0, "kind": "document", "status": "delivered"}],
    }


def test_artifact_admission_canonical_dedup_and_invalid_entry_tombstones(
    tmp_path, monkeypatch
):
    document = tmp_path / "canonical.pdf"
    document.write_bytes(b"valid")
    alias_dir = tmp_path / "alias"
    alias_dir.mkdir()
    alias = alias_dir / ".." / document.name
    monkeypatch.setenv("HERMES_MEDIA_ALLOW_DIRS", str(tmp_path))

    candidates, manifest, declared_indices = _kanban_artifact_admission(
        object(),
        {"artifacts": [str(document), str(alias), "", {"path": str(document)}]},
        None,
    )

    assert candidates == [str(document.resolve())]
    assert declared_indices == {0, 1, 2}
    assert manifest == {
        "attempted": 3,
        "delivered": 0,
        "failed": 2,
        "items": [
            {"index": 0, "kind": "document", "status": "pending"},
            {
                "index": 1,
                "kind": "document",
                "status": "rejected",
                "error_kind": "artifact_invalid",
            },
            {
                "index": 2,
                "kind": "document",
                "status": "rejected",
                "error_kind": "artifact_invalid",
            },
        ],
    }

    candidates, malformed, declared_indices = _kanban_artifact_admission(
        object(), {"artifacts": {"path": str(document)}}, None
    )
    assert candidates == []
    assert declared_indices == {0}
    assert malformed["items"] == [
        {
            "index": 0,
            "kind": "document",
            "status": "rejected",
            "error_kind": "artifact_invalid",
        }
    ]
    assert _kanban_artifact_admission(
        object(), {"artifacts": []}, None
    )[1]["attempted"] == 0


def test_failed_artifact_quarantines_event_without_ack_or_blind_retry(
    tmp_path, monkeypatch
):
    db_path = tmp_path / "artifact-failure-pending.db"
    document = tmp_path / "private-report.pdf"
    document.write_bytes(b"pdf")
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    monkeypatch.setenv("HERMES_MEDIA_ALLOW_DIRS", str(tmp_path))
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="artifact failure", assignee="worker")
        kb.add_notify_sub(
            conn,
            task_id=tid,
            platform="telegram",
            chat_id="chat-1",
            thread_id="16",
        )
        assert kb.complete_task(
            conn,
            tid,
            summary="completed with one document",
            metadata={"artifacts": [str(document)]},
        )
    finally:
        conn.close()

    class FailedArtifactAdapter(ReceiptAdapter):
        from gateway.platforms.base import BasePlatformAdapter

        extract_local_files = staticmethod(BasePlatformAdapter.extract_local_files)

        async def send_document(self, **_kwargs):
            return SendResult(
                success=False,
                error="private transport detail",
                error_kind="transient",
            )

    adapter = FailedArtifactAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))

    # The successful text is not resent while the incomplete event awaits
    # explicit operator reconciliation.
    assert len(adapter.sent) == 1
    conn = kb.connect()
    try:
        [sub] = kb.list_notify_subs(conn, task_id=tid)
        assert sub["delivery_claim_token"]
        assert sub["delivery_claim_expires"] is None
        assert sub["delivery_claim_cursor"] is not None
        acked = conn.execute(
            "SELECT COUNT(*) FROM task_events WHERE task_id = ? "
            "AND kind = 'notification_delivery_acked'",
            (tid,),
        ).fetchone()[0]
        [unknown] = conn.execute(
            "SELECT payload FROM task_events WHERE task_id = ? "
            "AND kind = 'notification_delivery_unknown'",
            (tid,),
        ).fetchall()
    finally:
        conn.close()

    assert acked == 0
    receipt = json.loads(unknown["payload"])["receipt"]
    assert receipt["status"] == "delivery_incomplete"
    assert receipt["error_kind"] == "artifact_delivery_failed"
    assert receipt["transport_message_id"] == "tg-1"
    assert receipt["artifacts"]["attempted"] == 1
    assert receipt["artifacts"]["delivered"] == 0
    assert receipt["artifacts"]["failed"] == 1
    serialized = json.dumps(receipt, sort_keys=True)
    assert str(document) not in serialized
    assert "private transport detail" not in serialized


def test_terminal_cleanup_cas_preserves_subscription_with_new_unseen_event(
    tmp_path, monkeypatch
):
    db_path = tmp_path / "cleanup-race.db"
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    kb.init_db()

    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="cleanup race", assignee="worker")
        kb.add_notify_sub(
            conn,
            task_id=tid,
            platform="telegram",
            chat_id="chat-1",
            thread_id="16",
        )
        kb.complete_task(conn, tid, summary="done")
        completed_event = conn.execute(
            "SELECT id FROM task_events WHERE task_id = ? AND kind = 'completed'",
            (tid,),
        ).fetchone()["id"]
        kb.advance_notify_cursor(
            conn,
            task_id=tid,
            platform="telegram",
            chat_id="chat-1",
            thread_id="16",
            new_cursor=completed_event,
        )
        kb._append_event(
            conn,
            tid,
            "status",
            {"status": "archived-after-ack"},
        )
        sub = kb.list_notify_subs(conn, task_id=tid)[0]
    finally:
        conn.close()

    runner = GatewayRunner.__new__(GatewayRunner)
    removed = runner._kanban_unsub(
        sub,
        completed_event,
        (
            "completed",
            "blocked",
            "gave_up",
            "crashed",
            "timed_out",
            "status",
            "archived",
            "unblocked",
            "block_loop_detected",
        ),
    )

    assert removed is False
    conn = kb.connect()
    try:
        assert len(kb.list_notify_subs(conn, task_id=tid)) == 1
    finally:
        conn.close()


def test_ambiguous_timeout_is_durably_quarantined_without_automatic_retry(
    tmp_path, monkeypatch
):
    db_path = tmp_path / "ambiguous-timeout.db"
    document = tmp_path / "expected-report.json"
    document.write_text("{}", encoding="utf-8")
    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    monkeypatch.setenv("HERMES_MEDIA_ALLOW_DIRS", str(tmp_path))
    kb.init_db()
    conn = kb.connect()
    try:
        tid = kb.create_task(conn, title="ambiguous artifact", assignee="worker")
        kb.add_notify_sub(
            conn, task_id=tid, platform="telegram", chat_id="chat-1"
        )
        assert kb.complete_task(
            conn,
            tid,
            summary="completed with expected document",
            metadata={"artifacts": [str(document)]},
        )
    finally:
        conn.close()

    class AmbiguousTimeoutAdapter:
        def __init__(self):
            self.attempts = 0

        async def send(self, _chat_id, _text, metadata=None):
            self.attempts += 1
            return SendResult(
                success=False,
                error="Timed out after request submission",
                error_kind="transient",
                retryable=False,
            )

    adapter = AmbiguousTimeoutAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))

    assert adapter.attempts == 1
    conn = kb.connect()
    try:
        [sub] = kb.list_notify_subs(conn, task_id=tid)
        assert sub["delivery_claim_token"]
        assert sub["delivery_claim_expires"] is None
        assert sub["delivery_claim_cursor"] is not None
        kinds = [
            row["kind"]
            for row in conn.execute(
                "SELECT kind FROM task_events WHERE task_id = ? ORDER BY id",
                (tid,),
            ).fetchall()
        ]
        assert kinds.count("notification_delivery_unknown") == 1
        assert "notification_delivery_acked" not in kinds
        payload = json.loads(
            conn.execute(
                "SELECT payload FROM task_events WHERE task_id = ? "
                "AND kind = 'notification_delivery_unknown'",
                (tid,),
            ).fetchone()["payload"]
        )
    finally:
        conn.close()

    receipt = payload["receipt"]
    assert receipt["status"] == "delivery_unknown"
    assert receipt["correlation_id"] == tid
    assert receipt["transport_message_id"] is None
    assert receipt["artifacts"] == {
        "attempted": 1,
        "delivered": 0,
        "failed": 0,
        "items": [{"index": 0, "kind": "document", "status": "pending"}],
    }
    assert receipt["subscriber_hash"]
    assert receipt["delivery_id"]
    serialized = json.dumps(receipt, sort_keys=True)
    assert "chat-1" not in serialized
    assert "Timed out after request submission" not in serialized


def test_divergent_subscriber_failure_does_not_head_of_line_block_next_route(
    tmp_path, monkeypatch
):
    home = tmp_path / "home"
    home.mkdir()
    (home / "config.yaml").write_text(
        "kanban:\n"
        "  routing:\n"
        "    boards:\n"
        "      trading-research:\n"
        "        enabled: true\n"
        "        chat_id: chat-a\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(tmp_path / "kanban"))
    monkeypatch.delenv("HERMES_KANBAN_DB", raising=False)
    kb.write_board_metadata("trading-research", name="Trading Research")

    conn = kb.connect(board="trading-research")
    try:
        tid = kb.create_task(
            conn,
            title="divergent subscriber routes",
            assignee="researcher",
            board="trading-research",
        )
        for chat_id in ("chat-a", "chat-b"):
            kb.add_notify_sub(
                conn,
                task_id=tid,
                platform="telegram",
                chat_id=chat_id,
                thread_id="10",
            )
        first_event = conn.execute(
            "INSERT INTO task_events (task_id, kind, payload, created_at) "
            "VALUES (?, 'status', ?, 100)",
            (
                tid,
                json.dumps(
                    {"status": "ready", "event_type": "strategy.completed"}
                ),
            ),
        ).lastrowid
        second_event = conn.execute(
            "INSERT INTO task_events (task_id, kind, payload, created_at) "
            "VALUES (?, 'status', ?, 101)",
            (
                tid,
                json.dumps(
                    {"status": "ready", "event_type": "mathematical.completed"}
                ),
            ),
        ).lastrowid
        conn.execute(
            "UPDATE kanban_notify_subs SET last_event_id = ? "
            "WHERE task_id = ? AND chat_id = 'chat-b'",
            (first_event, tid),
        )
        conn.commit()
    finally:
        conn.close()

    class SelectiveFailureAdapter:
        def __init__(self):
            self.attempts = []

        async def send(self, chat_id, _text, metadata=None):
            self.attempts.append(
                {
                    "chat_id": chat_id,
                    "destination": metadata.get("destination_thread_id"),
                }
            )
            if chat_id == "chat-a":
                return SendResult(
                    success=False,
                    error="definite connection refusal",
                    error_kind="transient",
                    retryable=True,
                )
            return SendResult(success=True, message_id="tg-b")

    adapter = SelectiveFailureAdapter()
    asyncio.run(_run_one_notifier_tick(monkeypatch, _make_runner(adapter)))

    assert adapter.attempts == [
        {"chat_id": "chat-a", "destination": "11"},
        {"chat_id": "chat-b", "destination": "12"},
    ]
    conn = kb.connect(board="trading-research")
    try:
        subs = {
            sub["chat_id"]: sub
            for sub in kb.list_notify_subs(conn, task_id=tid)
        }
        assert subs["chat-a"]["thread_id"] == "11"
        assert subs["chat-a"]["last_event_id"] < first_event
        assert subs["chat-a"]["delivery_claim_token"] is None
        assert subs["chat-b"]["thread_id"] == "12"
        assert subs["chat-b"]["last_event_id"] == second_event
        acked = conn.execute(
            "SELECT COUNT(*) FROM task_events WHERE task_id = ? "
            "AND kind = 'notification_delivery_acked'",
            (tid,),
        ).fetchone()[0]
    finally:
        conn.close()
    assert acked == 1
