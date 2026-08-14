"""Behavior contracts for the board-scoped trading control-plane router."""

from __future__ import annotations

import copy
import json
import asyncio
from concurrent.futures import ThreadPoolExecutor
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest

from hermes_cli.config import DEFAULT_CONFIG
from hermes_cli.kanban_routing import load_board_policy, sync_task_subscription


@pytest.fixture
def policy():
    config = copy.deepcopy(DEFAULT_CONFIG)
    config["kanban"]["routing"]["boards"]["trading-research"]["enabled"] = True
    return load_board_policy(config, "trading-research")


def test_trading_policy_is_opt_in_by_default():
    policy = load_board_policy(DEFAULT_CONFIG, "trading-research")
    assert policy.enabled is False
    assert DEFAULT_CONFIG["trading_control_plane"]["control_plane_enabled"] is False
    assert DEFAULT_CONFIG["trading_control_plane"]["recovery"]["apply"] is False


def test_all_desks_share_one_inbound_and_outbound_route_table(policy):
    expected = {
        "executive": ("10", "orchestrator"),
        "strategy_research": ("11", "researcher"),
        "mathematical_foundations": ("12", "researcher"),
        "strategy_engineering": ("13", "developer"),
        "market_regimes": ("14", "researcher"),
        "weird_edges": ("15", "researcher"),
        "backtesting": ("16", "tester"),
        "robustness": ("17", "developer"),
        "execution_watch": ("68", "tester"),
        "forward_testing": ("106", "tester"),
        "kronos_forecasting": ("1490", "kronos"),
        "independent_review": ("1674", "reviewer"),
    }
    outbound = {
        lane: (policy.resolve_outbound(lane=lane).thread_id,
               policy.resolve_outbound(lane=lane).profile)
        for lane in expected
    }
    inbound = {
        route["thread_id"]: route["profile"]
        for route in policy.inbound_routes()
    }

    assert outbound == expected
    assert inbound == {thread: profile for thread, profile in expected.values()}


def test_resolution_priority_and_observable_fallback(policy):
    decision = policy.resolve_outbound(
        lane="mathematical", event_type="kronos.forecast", profile="tester"
    )
    assert (decision.thread_id, decision.lane, decision.reason) == (
        "12", "mathematical_foundations", "lane:mathematical"
    )

    by_event = policy.resolve_outbound(event_type="kronos.forecast", profile="tester")
    assert (by_event.thread_id, by_event.reason) == (
        "1490", "event_type:kronos.forecast"
    )

    by_profile = policy.resolve_outbound(profile="tester")
    assert (by_profile.thread_id, by_profile.reason) == ("16", "profile:tester")

    fallback = policy.resolve_outbound(profile="unknown")
    assert fallback.thread_id == "1674"
    assert fallback.lane == "routing_quarantine"
    assert fallback.fallback_used is True
    assert fallback.reason == "fallback:no_matching_route"


@pytest.mark.parametrize("profile", ["massa", "massa-tester", "default", "unknown"])
def test_trading_board_profile_allowlist_fails_closed(policy, profile):
    with pytest.raises(ValueError, match="not allowed"):
        policy.validate_profile(profile)


def test_trading_board_accepts_only_declared_worker_profiles(policy):
    assert {
        policy.validate_profile(profile)
        for profile in (
            "orchestrator", "researcher", "developer", "tester", "reviewer", "kronos"
        )
    } == set(policy.allowed_profiles)


def _subscription_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute(
        """
        CREATE TABLE kanban_notify_subs (
            task_id TEXT NOT NULL,
            platform TEXT NOT NULL,
            chat_id TEXT NOT NULL,
            chat_type TEXT,
            thread_id TEXT NOT NULL DEFAULT '',
            user_id TEXT,
            notifier_profile TEXT,
            delivery_metadata TEXT,
            created_at INTEGER NOT NULL,
            last_event_id INTEGER NOT NULL DEFAULT 0,
            delivery_claim_token TEXT,
            delivery_claim_expires INTEGER,
            delivery_claim_cursor INTEGER,
            PRIMARY KEY (task_id, platform, chat_id, thread_id)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE task_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            task_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            payload TEXT,
            created_at INTEGER NOT NULL
        )
        """
    )
    return conn


def test_subscription_moves_origin_qg_to_specialist_and_preserves_identity(policy):
    conn = _subscription_conn()
    conn.execute(
        "INSERT INTO kanban_notify_subs "
        "(task_id, platform, chat_id, chat_type, thread_id, user_id, notifier_profile, "
        "delivery_metadata, created_at, last_event_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            "task-1", "telegram", "chat-7", "group", "10", "user-1", "orchestrator",
            json.dumps({"reply_to_message_id": 42}), 100, 9,
        ),
    )
    task = SimpleNamespace(
        id="task-1", assignee="tester", current_step_key="forward_testing",
        current_run_id=17, idempotency_key="corr-9",
    )

    first = sync_task_subscription(conn, task, policy)
    second = sync_task_subscription(conn, task, policy)
    rows = conn.execute(
        "SELECT * FROM kanban_notify_subs WHERE task_id = ?", (task.id,)
    ).fetchall()

    assert first["action"] == second["action"] == "routed"
    assert len(rows) == 1
    assert rows[0]["thread_id"] == "106"
    assert rows[0]["last_event_id"] == 9
    metadata = json.loads(rows[0]["delivery_metadata"])
    assert metadata["reply_to_message_id"] == 42
    assert metadata["task_id"] == "task-1"
    assert metadata["run_id"] == 17
    assert metadata["correlation_id"] == "corr-9"
    assert metadata["lane"] == "forward_testing"
    assert metadata["originating_chat_id"] == "chat-7"
    assert metadata["originating_thread_id"] == "10"
    assert metadata["destination_thread_id"] == "106"
    assert metadata["routing_origin"] == "kanban"

    rerouted = SimpleNamespace(
        id="task-1", assignee="reviewer", current_step_key="independent_review",
        current_run_id=18, idempotency_key="corr-9",
    )
    sync_task_subscription(conn, rerouted, policy)
    rerouted_metadata = json.loads(conn.execute(
        "SELECT delivery_metadata FROM kanban_notify_subs WHERE task_id = 'task-1'"
    ).fetchone()[0])
    assert rerouted_metadata["originating_thread_id"] == "10"
    assert rerouted_metadata["destination_thread_id"] == "1674"


def test_qg_is_created_only_for_explicit_executive_work(policy):
    conn = _subscription_conn()
    conn.execute(
        "INSERT INTO kanban_notify_subs "
        "(task_id, platform, chat_id, thread_id, created_at) VALUES (?, ?, ?, ?, ?)",
        ("detail", "telegram", "chat-7", "10", 100),
    )
    detail = SimpleNamespace(id="detail", assignee="orchestrator")
    skipped = sync_task_subscription(conn, detail, policy)
    assert skipped["action"] == "executive_only_skipped"
    assert conn.execute(
        "SELECT COUNT(*) FROM kanban_notify_subs WHERE task_id = 'detail'"
    ).fetchone()[0] == 0

    conn.execute(
        "INSERT INTO kanban_notify_subs "
        "(task_id, platform, chat_id, thread_id, created_at) VALUES (?, ?, ?, ?, ?)",
        ("summary", "telegram", "chat-7", "11", 100),
    )
    summary = SimpleNamespace(
        id="summary", assignee="orchestrator", lane="executive",
        current_run_id=4, correlation_id="cycle-4",
    )
    routed = sync_task_subscription(conn, summary, policy)
    assert routed["action"] == "routed"
    row = conn.execute(
        "SELECT thread_id, delivery_metadata FROM kanban_notify_subs "
        "WHERE task_id = 'summary'"
    ).fetchone()
    assert row["thread_id"] == "10"
    assert json.loads(row["delivery_metadata"])["correlation_id"] == "cycle-4"


def test_unresolved_work_is_delivered_to_observable_quarantine_not_qg(policy):
    conn = _subscription_conn()
    conn.execute(
        "INSERT INTO kanban_notify_subs "
        "(task_id, platform, chat_id, thread_id, created_at) VALUES (?, ?, ?, ?, ?)",
        ("unrouted", "telegram", "chat-7", "10", 100),
    )
    result = sync_task_subscription(conn, SimpleNamespace(id="unrouted"), policy)
    row = conn.execute(
        "SELECT thread_id, delivery_metadata FROM kanban_notify_subs "
        "WHERE task_id = 'unrouted'"
    ).fetchone()

    assert result["action"] == "routed"
    assert result["fallback_used"] is True
    assert row["thread_id"] == "1674"
    metadata = json.loads(row["delivery_metadata"])
    assert metadata["routing_fallback_used"] is True
    assert metadata["lane"] == "routing_quarantine"


def test_subscription_refuses_cross_domain_assignee_before_mutation(policy):
    conn = _subscription_conn()
    conn.execute(
        "INSERT INTO kanban_notify_subs "
        "(task_id, platform, chat_id, thread_id, created_at) VALUES (?, ?, ?, ?, ?)",
        ("leak", "telegram", "chat-7", "10", 100),
    )
    with pytest.raises(ValueError, match="not allowed"):
        sync_task_subscription(conn, SimpleNamespace(id="leak", assignee="massa-tester"), policy)
    assert conn.execute(
        "SELECT thread_id FROM kanban_notify_subs WHERE task_id = 'leak'"
    ).fetchone()["thread_id"] == "10"


def test_reconciled_destination_preserves_origin_cursor_without_event_loss(policy):
    conn = _subscription_conn()
    conn.executemany(
        "INSERT INTO task_events (task_id, kind, created_at) VALUES (?, ?, ?)",
        [("legacy", "created", 1), ("legacy", "completed", 2)],
    )
    conn.execute(
        "INSERT INTO kanban_notify_subs "
        "(task_id, platform, chat_id, thread_id, created_at, last_event_id) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        ("legacy", "telegram", "chat-7", "10", 1, 0),
    )

    result = sync_task_subscription(
        conn,
        SimpleNamespace(id="legacy", assignee="tester", current_step_key="backtesting"),
        policy,
    )
    row = conn.execute(
        "SELECT thread_id, last_event_id FROM kanban_notify_subs WHERE task_id = 'legacy'"
    ).fetchone()
    unseen = conn.execute(
        "SELECT id FROM task_events WHERE task_id = 'legacy' AND id > ?", (row["last_event_id"],)
    ).fetchall()

    assert result["action"] == "routed"
    assert (row["thread_id"], row["last_event_id"]) == ("16", 0)
    assert [item["id"] for item in unseen] == [1, 2]


def test_configured_chat_subscription_starts_caught_up_without_origin(policy):
    configured = policy.__class__(
        **{**policy.__dict__, "chat_id": "configured-chat"}
    )
    conn = _subscription_conn()
    conn.executemany(
        "INSERT INTO task_events (task_id, kind, created_at) VALUES (?, ?, ?)",
        [("fresh", "created", 1), ("fresh", "status", 2)],
    )

    sync_task_subscription(
        conn,
        SimpleNamespace(id="fresh", assignee="reviewer", current_step_key="independent_review"),
        configured,
    )
    row = conn.execute(
        "SELECT chat_id, thread_id, last_event_id FROM kanban_notify_subs "
        "WHERE task_id = 'fresh'"
    ).fetchone()
    assert tuple(row) == ("configured-chat", "1674", 2)


def test_existing_specialist_cursor_is_neither_reduced_nor_fast_forwarded(policy):
    conn = _subscription_conn()
    conn.executemany(
        "INSERT INTO task_events (task_id, kind, created_at) VALUES (?, ?, ?)",
        [("active", "created", 1), ("active", "completed", 2)],
    )
    conn.execute(
        "INSERT INTO kanban_notify_subs "
        "(task_id, platform, chat_id, thread_id, created_at, last_event_id) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        ("active", "telegram", "chat-7", "16", 1, 1),
    )

    sync_task_subscription(
        conn,
        SimpleNamespace(id="active", assignee="tester", current_step_key="backtesting"),
        policy,
    )
    cursor = conn.execute(
        "SELECT last_event_id FROM kanban_notify_subs WHERE task_id = 'active'"
    ).fetchone()[0]
    assert cursor == 1
    assert [row[0] for row in conn.execute(
        "SELECT id FROM task_events WHERE task_id = 'active' AND id > ?", (cursor,)
    )] == [2]


def test_reroute_waits_for_active_delivery_lease_then_preserves_cursor(policy):
    conn = _subscription_conn()
    conn.execute(
        "INSERT INTO kanban_notify_subs "
        "(task_id, platform, chat_id, thread_id, created_at, last_event_id, "
        "delivery_claim_token, delivery_claim_expires, delivery_claim_cursor) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        ("leased", "telegram", "chat-7", "16", 1, 7, "owner-1", 4_000_000_000, 8),
    )
    task = SimpleNamespace(
        id="leased", assignee="reviewer", current_step_key="independent_review"
    )

    held = sync_task_subscription(conn, task, policy)
    row = conn.execute(
        "SELECT thread_id, last_event_id, delivery_claim_token "
        "FROM kanban_notify_subs WHERE task_id = 'leased'"
    ).fetchone()
    assert held["action"] == "delivery_in_flight"
    assert tuple(row) == ("16", 7, "owner-1")

    conn.execute(
        "UPDATE kanban_notify_subs SET delivery_claim_expires = 0 "
        "WHERE task_id = 'leased'"
    )
    moved = sync_task_subscription(conn, task, policy)
    row = conn.execute(
        "SELECT thread_id, last_event_id FROM kanban_notify_subs "
        "WHERE task_id = 'leased'"
    ).fetchone()
    assert moved["action"] == "routed"
    assert tuple(row) == ("1674", 7)


def test_reroute_preserves_nonexpiring_delivery_intent_without_replay(policy):
    conn = _subscription_conn()
    conn.execute(
        "INSERT INTO kanban_notify_subs "
        "(task_id, platform, chat_id, thread_id, created_at, last_event_id, "
        "delivery_claim_token, delivery_claim_expires, delivery_claim_cursor) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, NULL, ?)",
        ("quarantined", "telegram", "chat-7", "16", 1, 7, "owner-null", 8),
    )
    conn.execute(
        "INSERT INTO task_events (id, task_id, kind, payload, created_at) "
        "VALUES (8, 'quarantined', 'completed', '{}', 2)"
    )
    intent_payload = json.dumps(
        {
            "source_event_id": 8,
            "delivery_id": "subscriber-scoped-intent",
        },
        sort_keys=True,
    )
    conn.execute(
        "INSERT INTO task_events (id, task_id, kind, payload, created_at) "
        "VALUES (9, 'quarantined', 'notification_delivery_inflight', ?, 3)",
        (intent_payload,),
    )
    task = SimpleNamespace(
        id="quarantined",
        assignee="reviewer",
        current_step_key="independent_review",
    )

    held = sync_task_subscription(conn, task, policy)

    assert held["action"] == "delivery_in_flight"
    rows = conn.execute(
        "SELECT thread_id, last_event_id, delivery_claim_token, "
        "delivery_claim_expires, delivery_claim_cursor "
        "FROM kanban_notify_subs WHERE task_id = 'quarantined'"
    ).fetchall()
    assert len(rows) == 1
    assert tuple(rows[0]) == ("16", 7, "owner-null", None, 8)
    persisted_intent = conn.execute(
        "SELECT payload FROM task_events WHERE task_id = 'quarantined' "
        "AND kind = 'notification_delivery_inflight'"
    ).fetchone()
    assert persisted_intent["payload"] == intent_payload
    # The old destination remains the sole owner; routing did not manufacture
    # a second row whose cursor could replay the completed source event.
    assert conn.execute(
        "SELECT COUNT(*) FROM kanban_notify_subs WHERE task_id = 'quarantined' "
        "AND thread_id = '1674'"
    ).fetchone()[0] == 0


def test_sync_participates_in_outer_transaction_and_rolls_back_with_task(policy):
    conn = _subscription_conn()
    conn.execute("CREATE TABLE tasks (id TEXT PRIMARY KEY, assignee TEXT)")
    conn.commit()

    with pytest.raises(RuntimeError, match="forced failure after routing"):
        conn.execute("BEGIN")
        try:
            conn.execute("INSERT INTO tasks (id, assignee) VALUES ('atomic', 'tester')")
            conn.execute(
                "INSERT INTO task_events (task_id, kind, created_at) "
                "VALUES ('atomic', 'created', 1)"
            )
            conn.execute(
                "INSERT INTO kanban_notify_subs "
                "(task_id, platform, chat_id, thread_id, created_at, last_event_id) "
                "VALUES ('atomic', 'telegram', 'chat-7', '10', 1, 0)"
            )
            sync_task_subscription(
                conn,
                SimpleNamespace(
                    id="atomic", assignee="tester", current_step_key="backtesting"
                ),
                policy,
            )
            routed = conn.execute(
                "SELECT thread_id FROM kanban_notify_subs WHERE task_id = 'atomic'"
            ).fetchone()
            assert routed["thread_id"] == "16"
            raise RuntimeError("forced failure after routing")
        except Exception:
            conn.rollback()
            raise

    assert conn.execute("SELECT COUNT(*) FROM tasks WHERE id = 'atomic'").fetchone()[0] == 0
    assert conn.execute(
        "SELECT COUNT(*) FROM task_events WHERE task_id = 'atomic'"
    ).fetchone()[0] == 0
    assert conn.execute(
        "SELECT COUNT(*) FROM kanban_notify_subs WHERE task_id = 'atomic'"
    ).fetchone()[0] == 0


def test_gateway_inbound_routes_are_generated_from_board_policy(tmp_path, monkeypatch):
    from gateway.config import load_gateway_config

    home = tmp_path / ".hermes"
    home.mkdir()
    (home / "config.yaml").write_text(
        "kanban:\n"
        "  routing:\n"
        "    boards:\n"
        "      trading-research:\n"
        "        enabled: true\n"
        "        chat_id: trading-chat\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("HERMES_HOME", str(home))
    config = load_gateway_config()

    generated = {
        (route.chat_id, route.thread_id): route.profile
        for route in config.profile_routes
        if route.name.startswith("trading-")
    }
    assert len(generated) == 12
    assert generated[("trading-chat", "11")] == "researcher"
    assert generated[("trading-chat", "13")] == "developer"
    assert generated[("trading-chat", "1490")] == "kronos"
    assert {
        route.thread_id: route.lane
        for route in config.profile_routes
        if route.name.startswith("trading-")
    }["16"] == "backtesting"


def test_gateway_invalid_enabled_policy_fails_closed(tmp_path, monkeypatch):
    from gateway.config import load_gateway_config

    home = tmp_path / ".hermes"
    home.mkdir()
    (home / "config.yaml").write_text(
        "kanban:\n"
        "  routing:\n"
        "    boards:\n"
        "      trading-research:\n"
        "        enabled: true\n"
        "        chat_id: trading-chat\n"
        "        routes:\n"
        "          - lane: broken\n"
        "            profile: tester\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("HERMES_HOME", str(home))
    with pytest.raises(ValueError, match="invalid enabled route"):
        load_gateway_config()


def test_native_create_assign_and_claim_gates_enforce_board_allowlist(tmp_path, monkeypatch):
    from hermes_cli import kanban_db as kb

    home = tmp_path / ".hermes"
    home.mkdir()
    (home / "config.yaml").write_text(
        "kanban:\n"
        "  routing:\n"
        "    boards:\n"
        "      trading-research:\n"
        "        enabled: true\n"
        "        chat_id: configured-chat\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(tmp_path))
    kb.write_board_metadata("trading-research", name="Trading Research")
    conn = kb.connect(board="trading-research")
    try:
        with pytest.raises(ValueError, match="not allowed"):
            kb.create_task(
                conn, title="foreign", assignee="massa-tester", board="trading-research"
            )
        task_id = kb.create_task(
            conn, title="valid", assignee="researcher", board="trading-research"
        )
        created_cursor = conn.execute(
            "SELECT MAX(id) FROM task_events WHERE task_id = ?", (task_id,)
        ).fetchone()[0]
        created_sub = kb.list_notify_subs(conn, task_id=task_id)
        assert len(created_sub) == 1
        assert (created_sub[0]["chat_id"], created_sub[0]["thread_id"]) == (
            "configured-chat", "11"
        )
        assert created_sub[0]["last_event_id"] == created_cursor

        # An explicit origin subscribe is routed in the same call, not on the
        # gateway's later polling tick, and cannot replay the created event.
        kb.add_notify_sub(
            conn, task_id=task_id, platform="telegram", chat_id="origin-chat", thread_id="10"
        )
        origin_sub = [
            sub for sub in kb.list_notify_subs(conn, task_id=task_id)
            if sub["chat_id"] == "origin-chat"
        ]
        assert len(origin_sub) == 1
        assert origin_sub[0]["thread_id"] == "11"
        assert origin_sub[0]["last_event_id"] == created_cursor
        with pytest.raises(ValueError, match="not allowed"):
            kb.assign_task(conn, task_id, "unknown")

        # Simulate a legacy contaminated row that predates validation.  The
        # claim chokepoint still refuses it, so an old card cannot spawn.
        conn.execute("UPDATE tasks SET assignee = 'massa-tester' WHERE id = ?", (task_id,))
        conn.commit()
        with pytest.raises(ValueError, match="not allowed"):
            kb.claim_task(conn, task_id)
    finally:
        conn.close()


def test_trading_policy_does_not_mutate_or_restrict_other_boards(tmp_path, monkeypatch):
    from hermes_cli import kanban_db as kb

    monkeypatch.setenv("HERMES_KANBAN_HOME", str(tmp_path))
    kb.write_board_metadata("massa-research", name="Massa Research")
    conn = kb.connect(board="massa-research")
    try:
        task_id = kb.create_task(
            conn, title="domain task", assignee="massa-tester", board="massa-research"
        )
        kb.add_notify_sub(
            conn,
            task_id=task_id,
            platform="telegram",
            chat_id="massa-chat",
            thread_id="99",
        )
        sub = kb.list_notify_subs(conn, task_id=task_id)
        assert len(sub) == 1
        assert (sub[0]["chat_id"], sub[0]["thread_id"]) == ("massa-chat", "99")

        claimed = kb.claim_task(conn, task_id)
        assert claimed is not None
        assert claimed.assignee == "massa-tester"
    finally:
        conn.close()


def test_explicit_board_cannot_bypass_connected_board_policy(tmp_path, monkeypatch):
    from hermes_cli import kanban_db as kb

    home = tmp_path / ".hermes"
    home.mkdir()
    (home / "config.yaml").write_text(
        "kanban:\n  routing:\n    boards:\n      trading-research:\n"
        "        enabled: true\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(tmp_path))
    kb.write_board_metadata("trading-research", name="Trading Research")
    conn = kb.connect(board="trading-research")
    try:
        with pytest.raises(ValueError, match="does not match connected board"):
            kb.create_task(
                conn,
                title="foreign argument",
                assignee="massa-tester",
                board="massa-research",
            )
        assert conn.execute("SELECT COUNT(*) FROM tasks").fetchone()[0] == 0
    finally:
        conn.close()


def test_inbound_topic_persists_one_canonical_lane_without_oscillation(tmp_path, monkeypatch):
    from hermes_cli import kanban_db as kb

    home = tmp_path / ".hermes"
    home.mkdir()
    (home / "config.yaml").write_text(
        "kanban:\n  routing:\n    boards:\n      trading-research:\n"
        "        enabled: true\n        chat_id: chat-7\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(tmp_path))
    kb.write_board_metadata("trading-research", name="Trading Research")
    conn = kb.connect(board="trading-research")
    try:
        task_id = kb.create_task(
            conn, title="lane projection", assignee="tester", board="trading-research"
        )
        kb.add_notify_sub(
            conn, task_id=task_id, platform="telegram", chat_id="chat-7", thread_id="16"
        )
        assert kb.get_task(conn, task_id).current_step_key == "backtesting"

        kb.add_notify_sub(
            conn, task_id=task_id, platform="telegram", chat_id="chat-7", thread_id="106"
        )
        task = kb.get_task(conn, task_id)
        subs = kb.list_notify_subs(conn, task_id=task_id)
        assert task.current_step_key == "backtesting"
        assert {sub["thread_id"] for sub in subs} == {"16"}
        assert subs[0]["delivery_metadata"]["lane"] == "backtesting"
    finally:
        conn.close()


def test_all_assignee_gates_fail_closed_on_trading_board(tmp_path, monkeypatch):
    from hermes_cli import kanban_db as kb

    home = tmp_path / ".hermes"
    home.mkdir()
    (home / "config.yaml").write_text(
        "kanban:\n  routing:\n    boards:\n      trading-research:\n"
        "        enabled: true\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(tmp_path))
    kb.write_board_metadata("trading-research", name="Trading Research")
    conn = kb.connect(board="trading-research")
    try:
        triage_id = kb.create_task(
            conn, title="triage", assignee="researcher", triage=True,
            board="trading-research",
        )
        with pytest.raises(ValueError, match="not allowed"):
            kb.specify_triage_task(conn, triage_id, assignee="massa-tester")
        with pytest.raises(ValueError, match="not allowed"):
            kb.decompose_triage_task(
                conn, triage_id, root_assignee="massa-tester",
                children=[{"title": "valid", "assignee": "tester"}],
            )
        with pytest.raises(ValueError, match="not allowed"):
            kb.decompose_triage_task(
                conn, triage_id, root_assignee="orchestrator",
                children=[{"title": "foreign", "assignee": "massa-tester"}],
            )
        assert conn.execute(
            "SELECT COUNT(*) FROM tasks WHERE id != ?", (triage_id,)
        ).fetchone()[0] == 0

        unassigned = kb.create_task(
            conn, title="unassigned", assignee=None, board="trading-research"
        )
        with pytest.raises(ValueError, match="not allowed"):
            kb.dispatch_once(
                conn, board="trading-research", default_assignee="massa-tester",
                spawn_fn=lambda *_args, **_kwargs: None,
            )
        assert kb.get_task(conn, unassigned).assignee is None
    finally:
        conn.close()


def test_idempotency_key_is_transactionally_unique_across_connections(tmp_path, monkeypatch):
    from hermes_cli import kanban_db as kb

    monkeypatch.setenv("HERMES_KANBAN_HOME", str(tmp_path))
    kb.write_board_metadata("trading-research", name="Trading Research")
    kb.init_db(board="trading-research")

    def create_once() -> str:
        conn = kb.connect(board="trading-research")
        try:
            return kb.create_task(
                conn, title="same experiment", assignee="researcher",
                board="trading-research", idempotency_key="experiment:42",
            )
        finally:
            conn.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        ids = list(pool.map(lambda _index: create_once(), range(2)))
    assert ids[0] == ids[1]

    conn = kb.connect(board="trading-research")
    try:
        assert conn.execute(
            "SELECT COUNT(*) FROM tasks WHERE idempotency_key = 'experiment:42' "
            "AND status != 'archived'"
        ).fetchone()[0] == 1
        assert kb.archive_task(conn, ids[0]) is True
        replacement = kb.create_task(
            conn, title="new generation", assignee="researcher",
            board="trading-research", idempotency_key="experiment:42",
        )
        assert replacement != ids[0]
    finally:
        conn.close()


def test_notification_lease_retries_after_crash_and_acks_exactly_once(tmp_path, monkeypatch):
    from hermes_cli import kanban_db as kb

    monkeypatch.setenv("HERMES_KANBAN_HOME", str(tmp_path))
    kb.write_board_metadata("trading-research", name="Trading Research")
    conn = kb.connect(board="trading-research")
    try:
        task_id = kb.create_task(
            conn, title="durable delivery", assignee="tester",
            board="trading-research",
        )
        kb.add_notify_sub(
            conn, task_id=task_id, platform="telegram",
            chat_id="chat-7", thread_id="16",
        )
        before = kb.list_notify_subs(conn, task_id=task_id)[0]["last_event_id"]
        kb.complete_task(conn, task_id, summary="lease me")

        token_1, old_1, cursor_1, events_1 = kb.lease_notify_events_for_sub(
            conn, task_id=task_id, platform="telegram",
            chat_id="chat-7", thread_id="16", kinds=("completed",),
            lease_seconds=1, now=100,
        )
        assert token_1 and old_1 == before and [event.kind for event in events_1] == ["completed"]
        assert kb.list_notify_subs(conn, task_id=task_id)[0]["last_event_id"] == before

        # A second watcher cannot concurrently own the active lease.
        token_busy, _old, _cursor, events_busy = kb.lease_notify_events_for_sub(
            conn, task_id=task_id, platform="telegram",
            chat_id="chat-7", thread_id="16", kinds=("completed",), now=100,
        )
        assert token_busy is None and events_busy == []

        # Simulated process crash: no release/ACK. Expiry re-leases the same
        # durable event, while the stale owner can no longer acknowledge it.
        token_2, old_2, cursor_2, events_2 = kb.lease_notify_events_for_sub(
            conn, task_id=task_id, platform="telegram",
            chat_id="chat-7", thread_id="16", kinds=("completed",), now=102,
        )
        assert token_2 and token_2 != token_1
        assert (old_2, cursor_2) == (before, cursor_1)
        assert [event.id for event in events_2] == [event.id for event in events_1]
        assert kb.ack_notify_event_lease(
            conn, task_id=task_id, platform="telegram", chat_id="chat-7",
            thread_id="16", claim_token=token_1, new_cursor=cursor_1,
        ) is False
        assert kb.ack_notify_event_lease(
            conn, task_id=task_id, platform="telegram", chat_id="chat-7",
            thread_id="16", claim_token=token_2, new_cursor=cursor_2,
        ) is True
        assert kb.ack_notify_event_lease(
            conn, task_id=task_id, platform="telegram", chat_id="chat-7",
            thread_id="16", claim_token=token_2, new_cursor=cursor_2,
        ) is False
        assert kb.list_notify_subs(conn, task_id=task_id)[0]["last_event_id"] == cursor_2
    finally:
        conn.close()


def test_gateway_and_pulse_route_identity_do_not_oscillate_legacy_subscription(
    tmp_path, monkeypatch, policy
):
    from gateway.kanban_watchers import _kanban_subscription_route_task
    from hermes_cli import kanban_db as kb

    monkeypatch.setenv("HERMES_KANBAN_HOME", str(tmp_path))
    kb.write_board_metadata("trading-research", name="Trading Research")
    conn = kb.connect(board="trading-research")
    try:
        task_id = kb.create_task(
            conn,
            title="legacy routed task",
            assignee="tester",
            board="trading-research",
            idempotency_key="legacy-correlation",
        )
        kb.add_notify_sub(
            conn,
            task_id=task_id,
            platform="telegram",
            chat_id="chat-7",
            delivery_metadata={
                "correlation_id": "legacy-correlation",
                "lane": "backtesting",
            },
        )
        assert kb.block_task(
            conn,
            task_id,
            reason="historical blocker",
            kind="needs_input",
        )
        latest = kb.latest_run(conn, task_id)
        assert latest is not None

        # Control-pulse view enriches the legacy task from projected facts.
        sync_task_subscription(
            conn,
            {
                "id": task_id,
                "assignee": "tester",
                "lane": "backtesting",
                "current_run_id": latest.id,
                "correlation_id": "legacy-correlation",
            },
            policy,
        )
        [pulse_sub] = kb.list_notify_subs(conn, task_id=task_id)
        pulse_metadata = dict(pulse_sub["delivery_metadata"])

        task = kb.get_task(conn, task_id)
        assert task is not None and task.current_run_id is None
        watcher_identity = _kanban_subscription_route_task(
            conn, kb, task, pulse_sub
        )
        sync_task_subscription(conn, watcher_identity, policy)
        [watcher_sub] = kb.list_notify_subs(conn, task_id=task_id)

        assert watcher_sub["delivery_metadata"] == pulse_metadata
        assert pulse_metadata["lane"] == "backtesting"
        assert pulse_metadata["run_id"] == latest.id
        assert pulse_metadata["routing_reason"] == "lane:backtesting"
    finally:
        conn.close()


class _RecordingAdapter:
    def __init__(self):
        self.sent = []
        self.handled = []

    async def send(self, chat_id, text, metadata=None):
        self.sent.append({"chat_id": chat_id, "text": text, "metadata": metadata or {}})

    async def handle_message(self, event):
        self.handled.append(event)


async def _one_notifier_tick(monkeypatch, runner):
    real_sleep = asyncio.sleep

    async def fake_sleep(delay):
        if delay == 5:
            return None
        runner._running = False
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    await runner._kanban_notifier_watcher(interval=1)


async def _two_notifier_ticks(monkeypatch, runner):
    real_sleep = asyncio.sleep
    completed_ticks = 0

    async def fake_sleep(delay):
        nonlocal completed_ticks
        if delay == 5:
            return None
        completed_ticks += 1
        if completed_ticks >= 2:
            runner._running = False
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    await runner._kanban_notifier_watcher(interval=1)


def test_fake_transport_delivers_once_to_specialist_with_identity(tmp_path, monkeypatch):
    for env_name, child in (
        ("HOME", "home"),
        ("USERPROFILE", "profile"),
        ("PROGRAMDATA", "ProgramData"),
        ("ALLUSERSPROFILE", "ProgramData"),
        ("LOCALAPPDATA", "LocalAppData"),
        ("APPDATA", "AppData"),
    ):
        isolated = tmp_path / child
        isolated.mkdir(exist_ok=True)
        monkeypatch.setenv(env_name, str(isolated))
    monkeypatch.setenv("SystemDrive", str(tmp_path))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    hermes_home = tmp_path / "hermes-home"
    hermes_home.mkdir()
    (hermes_home / "config.yaml").write_text(
        "kanban:\n  routing:\n    boards:\n      trading-research:\n"
        "        enabled: true\n        chat_id: chat-7\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("HERMES_HOME", str(hermes_home))
    from gateway.config import Platform
    from gateway.run import GatewayRunner
    from hermes_cli import kanban_db as kb

    monkeypatch.setenv("HERMES_KANBAN_HOME", str(tmp_path))
    kb.write_board_metadata("trading-research", name="Trading Research")
    conn = kb.connect(board="trading-research")
    try:
        task_id = kb.create_task(
            conn,
            title="synthetic validation",
            assignee="tester",
            board="trading-research",
            idempotency_key="corr-e2e",
        )
        conn.execute(
            "UPDATE tasks SET current_step_key = 'backtesting' WHERE id = ?", (task_id,)
        )
        conn.commit()
        kb.add_notify_sub(
            conn, task_id=task_id, platform="telegram", chat_id="chat-7", thread_id="10"
        )
        kb.complete_task(conn, task_id, summary="synthetic pass")
        # Simulate a watcher crash after the durable claim and before send.
        # The cursor must remain unchanged; expiring the abandoned lease lets
        # the real watcher retry the exact same event.
        sub = kb.list_notify_subs(conn, task_id=task_id)[0]
        before_claim = sub["last_event_id"]
        crashed_token, _old, _cursor, crashed_events = kb.lease_notify_events_for_sub(
            conn, task_id=task_id, platform="telegram", chat_id="chat-7",
            thread_id="16", kinds=("completed",), lease_seconds=60,
        )
        assert crashed_token and [event.kind for event in crashed_events] == ["completed"]
        assert kb.list_notify_subs(conn, task_id=task_id)[0]["last_event_id"] == before_claim
        conn.execute(
            "UPDATE kanban_notify_subs SET delivery_claim_expires = 0 "
            "WHERE task_id = ?", (task_id,),
        )
        conn.commit()
    finally:
        conn.close()

    adapter = _RecordingAdapter()
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    runner.adapters = {Platform.TELEGRAM: adapter}
    runner._kanban_sub_fail_counts = {}
    asyncio.run(_one_notifier_tick(monkeypatch, runner))

    assert len(adapter.sent) == 1
    sent = adapter.sent[0]
    assert sent["chat_id"] == "chat-7"
    assert sent["metadata"]["thread_id"] == "16"
    assert sent["metadata"]["destination_thread_id"] == "16"
    assert sent["metadata"]["task_id"] == task_id
    assert sent["metadata"]["correlation_id"] == "corr-e2e"
    assert sent["metadata"]["lane"] == "backtesting"
    assert sent["metadata"]["originating_chat_id"] == "chat-7"
    assert sent["metadata"]["originating_thread_id"] == "10"
    assert sent["metadata"]["delivery_id"].endswith(
        f":{task_id}:{crashed_events[0].id}"
    )
    assert f"task={task_id}" in sent["text"]
    assert "dest=16" in sent["text"]

    conn = kb.connect(board="trading-research")
    try:
        assert kb.list_notify_subs(conn, task_id=task_id) == []
    finally:
        conn.close()


def test_watcher_routes_unseen_event_type_before_claim(tmp_path, monkeypatch):
    from gateway.config import Platform
    from gateway.run import GatewayRunner
    from hermes_cli import kanban_db as kb

    home = tmp_path / ".hermes"
    home.mkdir()
    (home / "config.yaml").write_text(
        "kanban:\n  routing:\n    boards:\n      trading-research:\n"
        "        enabled: true\n        chat_id: chat-7\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(tmp_path))
    kb.write_board_metadata("trading-research", name="Trading Research")
    conn = kb.connect(board="trading-research")
    try:
        task_id = kb.create_task(
            conn, title="event-routed", assignee="researcher",
            board="trading-research",
        )
        kb.add_notify_sub(
            conn, task_id=task_id, platform="telegram",
            chat_id="chat-7", thread_id="10",
        )
        kb.add_notify_sub(
            conn, task_id=task_id, platform="telegram",
            chat_id="chat-8", thread_id="10",
        )
        kb.complete_task(conn, task_id, summary="formal proof")
        conn.execute(
            "UPDATE task_events SET payload = ? WHERE task_id = ? AND kind = 'completed'",
            (json.dumps({"summary": "formal proof", "event_type": "mathematical.completed"}), task_id),
        )
        conn.commit()
    finally:
        conn.close()

    adapter = _RecordingAdapter()
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    runner.adapters = {Platform.TELEGRAM: adapter}
    runner._kanban_sub_fail_counts = {}
    asyncio.run(_one_notifier_tick(monkeypatch, runner))

    assert len(adapter.sent) == 2
    assert {sent["chat_id"] for sent in adapter.sent} == {"chat-7", "chat-8"}
    assert {
        sent["metadata"]["destination_thread_id"] for sent in adapter.sent
    } == {"12"}
    assert {sent["metadata"]["lane"] for sent in adapter.sent} == {
        "mathematical_foundations"
    }


def test_watcher_defers_ahead_subscriber_until_its_event_route_tick(
    tmp_path, monkeypatch
):
    from gateway.config import Platform
    from gateway.run import GatewayRunner
    from hermes_cli import kanban_db as kb

    home = tmp_path / ".hermes"
    home.mkdir()
    (home / "config.yaml").write_text(
        "kanban:\n  routing:\n    boards:\n      trading-research:\n"
        "        enabled: true\n        chat_id: chat-a\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(tmp_path))
    kb.write_board_metadata("trading-research", name="Trading Research")
    conn = kb.connect(board="trading-research")
    try:
        task_id = kb.create_task(
            conn, title="divergent cursors", assignee="researcher",
            board="trading-research",
        )
        for chat_id in ("chat-a", "chat-b"):
            kb.add_notify_sub(
                conn, task_id=task_id, platform="telegram",
                chat_id=chat_id, thread_id="10",
            )
        first = conn.execute(
            "INSERT INTO task_events (task_id, kind, payload, created_at) "
            "VALUES (?, 'status', ?, 100)",
            (task_id, json.dumps({"status": "ready"})),
        ).lastrowid
        conn.execute(
            "INSERT INTO task_events (task_id, kind, payload, created_at) "
            "VALUES (?, 'status', ?, 101)",
            (
                task_id,
                json.dumps(
                    {
                        "status": "ready",
                        "event_type": "mathematical.completed",
                    }
                ),
            ),
        )
        conn.execute(
            "UPDATE kanban_notify_subs SET last_event_id = ? "
            "WHERE task_id = ? AND chat_id = 'chat-b'",
            (first, task_id),
        )
        conn.commit()
    finally:
        conn.close()

    adapter = _RecordingAdapter()
    runner = GatewayRunner.__new__(GatewayRunner)
    runner._running = True
    runner.adapters = {Platform.TELEGRAM: adapter}
    runner._kanban_sub_fail_counts = {}
    asyncio.run(_two_notifier_ticks(monkeypatch, runner))

    assert len(adapter.sent) == 3
    assert adapter.sent[0]["chat_id"] == "chat-a"
    assert adapter.sent[0]["metadata"]["destination_thread_id"] == "11"
    assert {sent["chat_id"] for sent in adapter.sent[1:]} == {"chat-a", "chat-b"}
    assert {
        sent["metadata"]["destination_thread_id"] for sent in adapter.sent[1:]
    } == {"12"}
