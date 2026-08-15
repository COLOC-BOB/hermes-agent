from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from gateway.config import GatewayConfig
from gateway.profile_routing import parse_profile_routes
from hermes_cli import kanban_db as kb
from hermes_cli import trading_control_plane_qualification as qual
from hermes_cli.kanban_routing import load_board_policy
from hermes_cli.trading_control_plane_ops import CANONICAL_JOB_ID


RUN_ID = "ARBOR-V2-QUAL-20260814T120000Z-a1b2c3d4"


def _routing_config() -> dict:
    routes = [
        {
            "name": f"qual-{desk.key}",
            "lane": desk.lane,
            "thread_id": desk.topic,
            "profile": desk.profile,
            "lane_aliases": ["qg"] if desk.key == "qg" else [],
            "profile_default": desk.key
            in {"strategy", "engineering", "backtesting", "kronos", "reviewer", "qg"},
            "executive": desk.key == "qg",
        }
        for desk in qual.DESKS
    ]
    return {
        "trading_control_plane": {
            **qual.EXPECTED_FLAGS,
            "routing_policy": f"kanban.routing.boards.{qual.BOARD}",
            "recovery": {"apply": True},
        },
        "kanban": {
            "dispatch_in_gateway": True,
            "routing": {
                "boards": {
                    qual.BOARD: {
                        "enabled": True,
                        "platform": "telegram",
                        "chat_id": "test-chat-scope",
                        "notifier_profile": "orchestrator",
                        "allowed_profiles": sorted(qual.REQUIRED_PROFILES),
                        "fallback": {
                            "thread_id": "9999",
                            "profile": "reviewer",
                            "lane": "routing_quarantine",
                            "reason": "test_quarantine",
                        },
                        "routes": routes,
                    }
                }
            }
        },
    }


@pytest.fixture
def qualification_env(tmp_path, monkeypatch):
    config = _routing_config()
    policy = load_board_policy(config, qual.BOARD)
    gateway = GatewayConfig(
        multiplex_profiles=True,
        profile_routes=parse_profile_routes(policy.inbound_routes()),
    )
    jobs = [{"id": CANONICAL_JOB_ID, "enabled": True, "state": "scheduled"}]

    def capabilities(profile: str) -> dict:
        return {
            "tools": ["write_file", "kanban_show", "kanban_complete"],
            "skills": ["kronos-forecasting"] if profile == "kronos" else [],
        }

    monkeypatch.setattr(kb, "_board_routing_policy", lambda conn, board=None: policy)
    monkeypatch.setenv(
        "HERMES_KANBAN_ATTACHMENTS_ROOT", str(tmp_path / "attachments")
    )
    monkeypatch.setenv(
        "HERMES_KANBAN_WORKSPACES_ROOT", str(tmp_path / "workspaces")
    )
    conn = kb.connect(db_path=tmp_path / "kanban.db")
    try:
        yield {
            "conn": conn,
            "config": config,
            "policy": policy,
            "gateway": gateway,
            "jobs": jobs,
            "capabilities": capabilities,
        }
    finally:
        conn.close()


def _preflight_kwargs(env: dict) -> dict:
    return {
        "config": env["config"],
        "policy": env["policy"],
        "gateway_config": env["gateway"],
        "jobs": env["jobs"],
        "profile_exists_fn": lambda _profile: True,
        "capability_resolver": env["capabilities"],
        "skill_resolver": lambda name: name == "kronos-forecasting",
    }


def _prepare(env: dict) -> dict:
    return qual.prepare(
        env["conn"], run_id=RUN_ID, **_preflight_kwargs(env)
    )


def _task_for(env: dict, desk_key: str) -> kb.Task:
    tasks = qual._qualification_tasks(env["conn"], RUN_ID)
    return tasks[desk_key]


def _artifact_payload(desk: qual.QualificationDesk) -> dict:
    payload = {
        "qualification_run_id": RUN_ID,
        "correlation_id": qual._correlation_id(RUN_ID, desk),
        "profile": desk.profile,
        "lane": desk.lane,
        "verdict": "PASS",
    }
    strategy_fixture = Path(
        qual._desk_exercise(qual.DESK_BY_KEY["strategy"])[1]["artifact_path"]
    )
    proofs = {
        "strategy": {
            "historical_artifact_read": True,
            "historical_artifact_sha256": hashlib.sha256(
                strategy_fixture.read_bytes()
            ).hexdigest(),
        },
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
        "execution": {"event_recognized": True, "action_taken": "NONE"},
        "forward": {"holdout_disjoint": True, "holdout_count": 1},
        "kronos": {"kronos_skill_discovered": True, "synthetic_next_value": 5},
        "reviewer": {
            "parent_count": 10,
            "qualified_parent_count": 10,
            "review_verdict": "PASS",
        },
        "qg": {"reviewer_verdict_seen": True, "executive_verdict": "PASS"},
    }
    payload.update(proofs[desk.key])
    return payload


def _complete_and_ack(env: dict, desk: qual.QualificationDesk) -> tuple[int, int]:
    conn = env["conn"]
    task = _task_for(env, desk.key)
    claimed = kb.claim_task(conn, task.id, claimer="qualification-test")
    assert claimed is not None
    workspace = kb.resolve_workspace(claimed, board=qual.BOARD)
    kb.set_workspace_path(conn, task.id, workspace)
    artifact_path = workspace / desk.expected_artifact
    artifact_path.write_text(
        json.dumps(_artifact_payload(desk), sort_keys=True), encoding="utf-8"
    )
    run_id = int(kb.get_task(conn, task.id).current_run_id)
    assert kb.complete_task(
        conn,
        task.id,
        summary="synthetic operational qualification PASS",
        metadata={
            **_artifact_payload(desk),
            "artifacts": [str(artifact_path)],
        },
        expected_run_id=run_id,
    )
    completed = [event for event in kb.list_events(conn, task.id) if event.kind == "completed"][-1]
    sub = kb.list_notify_subs(conn, task.id)[0]
    token, _old, cursor, events = kb.lease_notify_events_for_sub(
        conn,
        task_id=task.id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        kinds=("completed",),
    )
    assert token and cursor == completed.id and [event.id for event in events] == [completed.id]
    subscriber_identity = "\0".join(
        (
            str(sub["platform"]).casefold(),
            str(sub["chat_id"]),
            str(sub["thread_id"]),
            str(sub.get("notifier_profile") or "").casefold(),
        )
    )
    subscriber_hash = hashlib.sha256(subscriber_identity.encode()).hexdigest()
    receipt = {
        "delivery_id": (
            f"kanban:test:subscriber:{subscriber_hash}:{task.id}:{completed.id}"
        ),
        "subscriber_hash": subscriber_hash,
        "event_id": completed.id,
        "kind": "completed",
        "run_id": run_id,
        "correlation_id": qual._correlation_id(RUN_ID, desk),
        "profile": desk.profile,
        "lane": desk.lane,
        "platform": sub["platform"],
        "destination_thread_id": desk.topic,
        "transport_message_id": f"message-{completed.id}",
        "sent_at": 1,
        "artifacts": {
            "attempted": 1,
            "delivered": 1,
            "failed": 0,
            "items": [
                {"index": 0, "kind": "document", "status": "delivered"}
            ],
        },
    }
    assert kb.mark_notify_event_lease_inflight(
        conn,
        task_id=task.id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        claim_token=token,
        event_id=cursor,
        receipt={
            **receipt,
            "transport_message_id": None,
            "status": "delivery_inflight",
            "observed_at": 1,
            "artifacts": {
                "attempted": 1,
                "delivered": 0,
                "failed": 0,
                "items": [
                    {"index": 0, "kind": "document", "status": "pending"}
                ],
            },
        },
    )
    assert kb.ack_notify_event_lease(
        conn,
        task_id=task.id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        claim_token=token,
        new_cursor=cursor,
        receipt=receipt,
    )
    return run_id, completed.id


def test_create_task_stages_lane_and_subscription_atomically(qualification_env, monkeypatch):
    env = qualification_env
    conn = env["conn"]
    task_id = kb.create_task(
        conn,
        title="qualification qg",
        assignee="orchestrator",
        initial_status="scheduled",
        current_step_key="qg",
        idempotency_key="atomic-qg",
        board=qual.BOARD,
    )
    task = kb.get_task(conn, task_id)
    assert task.status == "scheduled"
    assert task.current_step_key == "executive"
    created = kb.list_events(conn, task_id)[0]
    assert created.payload["lane"] == "executive"
    sub = kb.list_notify_subs(conn, task_id)
    assert len(sub) == 1
    assert sub[0]["thread_id"] == "10"
    assert sub[0]["last_event_id"] == created.id
    assert kb.recompute_ready(conn) == 0
    assert kb.claim_task(conn, task_id) is None
    assert (
        kb.create_task(
            conn,
            title="qualification qg",
            assignee="orchestrator",
            initial_status="scheduled",
            current_step_key="executive",
            idempotency_key="atomic-qg",
            board=qual.BOARD,
        )
        == task_id
    )

    before = conn.execute("SELECT COUNT(*) FROM tasks").fetchone()[0]
    with pytest.raises(ValueError, match="explicit route"):
        kb.create_task(
            conn,
            title="bad lane",
            assignee="researcher",
            initial_status="scheduled",
            current_step_key="missing-lane",
            board=qual.BOARD,
        )
    with pytest.raises(ValueError, match="not assignee"):
        kb.create_task(
            conn,
            title="bad profile",
            assignee="developer",
            initial_status="scheduled",
            current_step_key="strategy_research",
            board=qual.BOARD,
        )
    assert conn.execute("SELECT COUNT(*) FROM tasks").fetchone()[0] == before

    from hermes_cli import kanban_routing

    monkeypatch.setattr(
        kanban_routing,
        "sync_task_subscription",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("route failed")),
    )
    with pytest.raises(RuntimeError, match="route failed"):
        kb.create_task(
            conn,
            title="must roll back",
            assignee="tester",
            initial_status="scheduled",
            current_step_key="backtesting",
            board=qual.BOARD,
        )
    assert conn.execute("SELECT COUNT(*) FROM tasks").fetchone()[0] == before


def test_unblock_expected_latest_run_id_is_atomic(qualification_env):
    conn = qualification_env["conn"]
    task_id = kb.create_task(
        conn,
        title="staged",
        assignee="tester",
        initial_status="scheduled",
        current_step_key="backtesting",
        board=qual.BOARD,
    )
    cur = conn.execute(
        "INSERT INTO task_runs (task_id, profile, step_key, status, started_at, ended_at) "
        "VALUES (?, 'tester', 'backtesting', 'released', 1, 1)",
        (task_id,),
    )
    latest = int(cur.lastrowid)
    conn.commit()
    event_count = len(kb.list_events(conn, task_id))
    assert not kb.unblock_task(
        conn, task_id, expected_latest_run_id=latest + 1
    )
    assert kb.get_task(conn, task_id).status == "scheduled"
    assert len(kb.list_events(conn, task_id)) == event_count
    assert kb.unblock_task(conn, task_id, expected_latest_run_id=latest)
    assert kb.get_task(conn, task_id).status == "ready"


def test_notification_receipt_unknown_and_cleanup_cas(qualification_env):
    conn = qualification_env["conn"]
    task_id = kb.create_task(
        conn,
        title="notification proof",
        assignee="tester",
        initial_status="scheduled",
        current_step_key="backtesting",
        board=qual.BOARD,
    )
    assert kb.unblock_task(conn, task_id)
    assert kb.complete_task(conn, task_id, summary="done")
    completed = [event for event in kb.list_events(conn, task_id) if event.kind == "completed"][-1]
    sub = kb.list_notify_subs(conn, task_id)[0]
    token, _old, cursor, _events = kb.lease_notify_events_for_sub(
        conn,
        task_id=task_id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        kinds=("completed",),
    )
    base_receipt = {
        "delivery_id": f"delivery:{task_id}:{completed.id}",
        "subscriber_hash": hashlib.sha256(
            "\0".join(
                (
                    str(sub["platform"]).casefold(),
                    str(sub["chat_id"]),
                    str(sub["thread_id"]),
                    str(sub.get("notifier_profile") or "").casefold(),
                )
            ).encode()
        ).hexdigest(),
        "event_id": completed.id,
        "platform": sub["platform"],
    }
    with pytest.raises(ValueError, match="event_id"):
        kb.ack_notify_event_lease(
            conn,
            task_id=task_id,
            platform=sub["platform"],
            chat_id=sub["chat_id"],
            thread_id=sub["thread_id"],
            claim_token=token,
            new_cursor=cursor,
            receipt={**base_receipt, "event_id": completed.id + 1},
        )
    cursor_before = kb.list_notify_subs(conn, task_id)[0]["last_event_id"]
    assert not kb.ack_notify_event_lease(
        conn,
        task_id=task_id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        claim_token=token,
        new_cursor=cursor,
        receipt=base_receipt,
    )
    assert kb.list_notify_subs(conn, task_id)[0]["last_event_id"] == cursor_before
    assert not any(
        event.kind == "notification_delivery_acked"
        for event in kb.list_events(conn, task_id)
    )
    assert kb.mark_notify_event_lease_inflight(
        conn,
        task_id=task_id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        claim_token=token,
        event_id=cursor,
        receipt={
            **base_receipt,
            "status": "delivery_inflight",
            "observed_at": 1,
        },
    )
    assert kb.ack_notify_event_lease(
        conn,
        task_id=task_id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        claim_token=token,
        new_cursor=cursor,
        receipt=base_receipt,
    )
    ack_events = [
        event
        for event in kb.list_events(conn, task_id)
        if event.kind == "notification_delivery_acked"
    ]
    assert len(ack_events) == 1
    assert ack_events[0].payload["source_event_id"] == completed.id
    assert not kb.ack_notify_event_lease(
        conn,
        task_id=task_id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        claim_token=token,
        new_cursor=cursor,
        receipt=base_receipt,
    )
    assert kb.remove_notify_sub_if_delivered(
        conn,
        task_id=task_id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        expected_cursor=cursor,
        kinds=("completed",),
    )

    unknown_id = kb.create_task(
        conn,
        title="unknown notification",
        assignee="tester",
        initial_status="scheduled",
        current_step_key="backtesting",
        board=qual.BOARD,
    )
    assert kb.unblock_task(conn, unknown_id)
    assert kb.complete_task(conn, unknown_id, summary="done")
    unknown_event = [event for event in kb.list_events(conn, unknown_id) if event.kind == "completed"][-1]
    unknown_sub = kb.list_notify_subs(conn, unknown_id)[0]
    unknown_token, _old, unknown_cursor, _events = kb.lease_notify_events_for_sub(
        conn,
        task_id=unknown_id,
        platform=unknown_sub["platform"],
        chat_id=unknown_sub["chat_id"],
        thread_id=unknown_sub["thread_id"],
        kinds=("completed",),
        now=10,
    )
    assert kb.mark_notify_event_lease_unknown(
        conn,
        task_id=unknown_id,
        platform=unknown_sub["platform"],
        chat_id=unknown_sub["chat_id"],
        thread_id=unknown_sub["thread_id"],
        claim_token=unknown_token,
        event_id=unknown_cursor,
        receipt={
            "delivery_id": f"unknown:{unknown_id}:{unknown_event.id}",
            "event_id": unknown_event.id,
            "platform": unknown_sub["platform"],
        },
    )
    assert not kb.release_notify_event_lease(
        conn,
        task_id=unknown_id,
        platform=unknown_sub["platform"],
        chat_id=unknown_sub["chat_id"],
        thread_id=unknown_sub["thread_id"],
        claim_token=unknown_token,
    )
    retry, _old, _new, retry_events = kb.lease_notify_events_for_sub(
        conn,
        task_id=unknown_id,
        platform=unknown_sub["platform"],
        chat_id=unknown_sub["chat_id"],
        thread_id=unknown_sub["thread_id"],
        kinds=("completed",),
        now=10_000,
    )
    assert retry is None and retry_events == []
    assert not kb.remove_notify_sub_if_delivered(
        conn,
        task_id=unknown_id,
        platform=unknown_sub["platform"],
        chat_id=unknown_sub["chat_id"],
        thread_id=unknown_sub["thread_id"],
        expected_cursor=unknown_cursor,
        kinds=("completed",),
    )


def test_receipt_ack_without_inflight_intent_is_fail_closed(qualification_env):
    conn = qualification_env["conn"]
    task_id = kb.create_task(
        conn,
        title="receipt requires intent",
        assignee="tester",
        initial_status="scheduled",
        current_step_key="backtesting",
        board=qual.BOARD,
    )
    assert kb.unblock_task(conn, task_id)
    assert kb.complete_task(conn, task_id, summary="done")
    completed = [
        event for event in kb.list_events(conn, task_id) if event.kind == "completed"
    ][-1]
    sub = kb.list_notify_subs(conn, task_id)[0]
    token, old_cursor, cursor, events = kb.lease_notify_events_for_sub(
        conn,
        task_id=task_id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        kinds=("completed",),
    )
    assert token and [event.id for event in events] == [completed.id]
    subscriber_hash = hashlib.sha256(
        "\0".join(
            (
                str(sub["platform"]).casefold(),
                str(sub["chat_id"]),
                str(sub["thread_id"]),
                str(sub.get("notifier_profile") or "").casefold(),
            )
        ).encode()
    ).hexdigest()
    assert not kb.ack_notify_event_lease(
        conn,
        task_id=task_id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        claim_token=token,
        new_cursor=cursor,
        receipt={
            "delivery_id": f"no-intent:{subscriber_hash}:{task_id}:{completed.id}",
            "subscriber_hash": subscriber_hash,
            "event_id": completed.id,
            "platform": sub["platform"],
        },
    )
    persisted_sub = kb.list_notify_subs(conn, task_id)[0]
    assert persisted_sub["last_event_id"] == old_cursor
    assert persisted_sub["delivery_claim_token"] == token
    assert not any(
        event.kind == "notification_delivery_acked"
        for event in kb.list_events(conn, task_id)
    )


def test_operator_delivery_resolution_is_exact_atomic_and_idempotent(
    qualification_env
):
    conn = qualification_env["conn"]

    def quarantine(title, state):
        task_id = kb.create_task(
            conn,
            title=title,
            assignee="tester",
            initial_status="scheduled",
            current_step_key="backtesting",
            board=qual.BOARD,
        )
        assert kb.unblock_task(conn, task_id)
        assert kb.complete_task(conn, task_id, summary="done")
        completed = [
            event
            for event in kb.list_events(conn, task_id)
            if event.kind == "completed"
        ][-1]
        sub = kb.list_notify_subs(conn, task_id)[0]
        token, old_cursor, cursor, events = kb.lease_notify_events_for_sub(
            conn,
            task_id=task_id,
            platform=sub["platform"],
            chat_id=sub["chat_id"],
            thread_id=sub["thread_id"],
            kinds=("completed",),
        )
        assert token and [event.id for event in events] == [completed.id]
        identity = "\0".join(
            (
                str(sub["platform"]).casefold(),
                str(sub["chat_id"]),
                str(sub["thread_id"]),
                str(sub.get("notifier_profile") or "").casefold(),
            )
        )
        subscriber_hash = hashlib.sha256(identity.encode()).hexdigest()
        delivery_id = f"operator:{subscriber_hash}:{task_id}:{completed.id}"
        intent = {
            "delivery_id": delivery_id,
            "subscriber_hash": subscriber_hash,
            "event_id": completed.id,
            "platform": sub["platform"],
            "status": "delivery_inflight",
            "observed_at": 1,
        }
        assert kb.mark_notify_event_lease_inflight(
            conn,
            task_id=task_id,
            platform=sub["platform"],
            chat_id=sub["chat_id"],
            thread_id=sub["thread_id"],
            claim_token=token,
            event_id=cursor,
            receipt=intent,
        )
        if state == "unknown":
            assert kb.mark_notify_event_lease_unknown(
                conn,
                task_id=task_id,
                platform=sub["platform"],
                chat_id=sub["chat_id"],
                thread_id=sub["thread_id"],
                claim_token=token,
                event_id=cursor,
                receipt={**intent, "status": "delivery_unknown"},
            )
        else:
            assert kb.record_notify_event_lease_failure(
                conn,
                task_id=task_id,
                platform=sub["platform"],
                chat_id=sub["chat_id"],
                thread_id=sub["thread_id"],
                claim_token=token,
                event_id=cursor,
                receipt={**intent, "status": "delivery_failed"},
                max_failures=1,
            ) == ("exhausted", 1)
        return task_id, completed, sub, token, old_cursor, delivery_id, subscriber_hash

    delivered = quarantine("operator delivered", "unknown")
    task_id, completed, sub, token, old_cursor, delivery_id, subscriber_hash = delivered
    delivered_receipt = {
        "delivery_id": delivery_id,
        "subscriber_hash": subscriber_hash,
        "event_id": completed.id,
        "platform": sub["platform"],
        "transport_message_id": "operator-message-1",
    }
    resolution = dict(
        task_id=task_id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        claim_token=token,
        event_id=completed.id,
        delivery_id=delivery_id,
        subscriber_hash=subscriber_hash,
        outcome="delivered",
        reason="transport log confirms acceptance",
        actor="operator@example.test",
        receipt=delivered_receipt,
    )
    assert kb.resolve_notify_event_delivery(conn, **resolution)
    persisted = kb.list_notify_subs(conn, task_id)[0]
    assert persisted["last_event_id"] == completed.id
    assert persisted["delivery_claim_token"] is None
    assert not kb.resolve_notify_event_delivery(conn, **resolution)
    operator_ack = [
        event
        for event in kb.list_events(conn, task_id)
        if event.kind == "notification_delivery_acked"
    ][-1]
    assert operator_ack.payload["operator_resolution"]["outcome"] == "delivered"
    assert old_cursor < completed.id

    released = quarantine("operator not delivered", "exhausted")
    task_id, completed, sub, token, old_cursor, delivery_id, subscriber_hash = released
    with pytest.raises(ValueError, match="different delivery"):
        kb.resolve_notify_event_delivery(
            conn,
            task_id=task_id,
            platform=sub["platform"],
            chat_id=sub["chat_id"],
            thread_id=sub["thread_id"],
            claim_token=token,
            event_id=completed.id,
            delivery_id=delivery_id,
            subscriber_hash="f" * 64,
            outcome="not_delivered",
            reason="wrong subscriber attempt",
            actor="operator@example.test",
        )
    release_resolution = dict(
        task_id=task_id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        claim_token=token,
        event_id=completed.id,
        delivery_id=delivery_id,
        subscriber_hash=subscriber_hash,
        outcome="not_delivered",
        reason="transport log confirms rejection",
        actor="operator@example.test",
    )
    assert kb.resolve_notify_event_delivery(conn, **release_resolution)
    persisted = kb.list_notify_subs(conn, task_id)[0]
    assert persisted["last_event_id"] == old_cursor
    assert persisted["delivery_claim_token"] is None
    assert not kb.resolve_notify_event_delivery(conn, **release_resolution)
    retry_token, retry_old, retry_cursor, retry_events = kb.lease_notify_events_for_sub(
        conn,
        task_id=task_id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        kinds=("completed",),
    )
    assert retry_token and retry_old == old_cursor and retry_cursor == completed.id
    assert [event.id for event in retry_events] == [completed.id]


def test_operator_delivered_resolution_requires_complete_partial_artifact_proof(
    qualification_env
):
    conn = qualification_env["conn"]
    task_id = kb.create_task(
        conn,
        title="partial artifact resolution",
        assignee="tester",
        initial_status="scheduled",
        current_step_key="backtesting",
        board=qual.BOARD,
    )
    assert kb.unblock_task(conn, task_id)
    assert kb.complete_task(conn, task_id, summary="partial")
    completed = [
        event for event in kb.list_events(conn, task_id) if event.kind == "completed"
    ][-1]
    sub = kb.list_notify_subs(conn, task_id)[0]
    token, old_cursor, cursor, events = kb.lease_notify_events_for_sub(
        conn,
        task_id=task_id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        kinds=("completed",),
    )
    assert token and [event.id for event in events] == [completed.id]
    identity = "\0".join(
        (
            str(sub["platform"]).casefold(),
            str(sub["chat_id"]),
            str(sub["thread_id"]),
            str(sub.get("notifier_profile") or "").casefold(),
        )
    )
    subscriber_hash = hashlib.sha256(identity.encode()).hexdigest()
    delivery_id = f"partial:{subscriber_hash}:{task_id}:{completed.id}"
    intent = {
        "delivery_id": delivery_id,
        "subscriber_hash": subscriber_hash,
        "event_id": completed.id,
        "platform": sub["platform"],
        "status": "delivery_inflight",
        "observed_at": 1,
        "artifacts": {
            "attempted": 1,
            "delivered": 0,
            "failed": 0,
            "items": [
                {"index": 0, "kind": "document", "status": "pending"}
            ],
        },
    }
    assert kb.mark_notify_event_lease_inflight(
        conn,
        task_id=task_id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        claim_token=token,
        event_id=cursor,
        receipt=intent,
    )
    assert kb.mark_notify_event_lease_unknown(
        conn,
        task_id=task_id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        claim_token=token,
        event_id=cursor,
        receipt={
            **intent,
            "status": "delivery_incomplete",
            "error_kind": "artifact_delivery_failed",
            "artifacts": {
                "attempted": 1,
                "delivered": 0,
                "failed": 1,
                "items": [
                    {
                        "index": 0,
                        "kind": "document",
                        "status": "failed",
                        "error_kind": "send_failed",
                    }
                ],
            },
        },
    )
    resolution = dict(
        task_id=task_id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        claim_token=token,
        event_id=completed.id,
        delivery_id=delivery_id,
        subscriber_hash=subscriber_hash,
        outcome="delivered",
        reason="operator reconciled partial artifact",
        actor="operator@example.test",
    )
    with pytest.raises(ValueError, match="unsafe after a known text send"):
        kb.resolve_notify_event_delivery(
            conn,
            **{
                **resolution,
                "outcome": "not_delivered",
                "reason": "operator incorrectly requests replay",
            },
        )
    persisted = kb.list_notify_subs(conn, task_id)[0]
    assert persisted["last_event_id"] == old_cursor
    assert persisted["delivery_claim_token"] == token

    message_only = {
        "delivery_id": delivery_id,
        "subscriber_hash": subscriber_hash,
        "event_id": completed.id,
        "platform": sub["platform"],
        "transport_message_id": "text-message-only",
        "artifacts": {
            "attempted": 0,
            "delivered": 0,
            "failed": 0,
            "items": [],
        },
    }
    with pytest.raises(ValueError, match="artifact evidence"):
        kb.resolve_notify_event_delivery(conn, receipt=message_only, **resolution)
    persisted = kb.list_notify_subs(conn, task_id)[0]
    assert persisted["last_event_id"] == old_cursor
    assert persisted["delivery_claim_token"] == token
    assert not any(
        event.kind == "notification_delivery_acked"
        for event in kb.list_events(conn, task_id)
    )

    complete_proof = {
        **message_only,
        "artifacts": {
            "attempted": 1,
            "delivered": 1,
            "failed": 0,
            "items": [
                {"index": 0, "kind": "document", "status": "delivered"}
            ],
        },
    }
    assert kb.resolve_notify_event_delivery(
        conn, receipt=complete_proof, **resolution
    )
    persisted = kb.list_notify_subs(conn, task_id)[0]
    assert persisted["last_event_id"] == completed.id
    assert persisted["delivery_claim_token"] is None


def test_expected_artifact_manifest_blocks_incomplete_ack_and_timeout_resolution(
    qualification_env,
):
    conn = qualification_env["conn"]
    task_id = kb.create_task(
        conn,
        title="expected artifact timeout",
        assignee="tester",
        initial_status="scheduled",
        current_step_key="backtesting",
        board=qual.BOARD,
    )
    assert kb.unblock_task(conn, task_id)
    assert kb.complete_task(conn, task_id, summary="declared artifact")
    completed = [
        event for event in kb.list_events(conn, task_id) if event.kind == "completed"
    ][-1]
    sub = kb.list_notify_subs(conn, task_id)[0]
    token, old_cursor, cursor, events = kb.lease_notify_events_for_sub(
        conn,
        task_id=task_id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        kinds=("completed",),
    )
    assert token and cursor == completed.id
    assert [event.id for event in events] == [completed.id]
    identity = "\0".join(
        (
            str(sub["platform"]).casefold(),
            str(sub["chat_id"]),
            str(sub["thread_id"]),
            str(sub.get("notifier_profile") or "").casefold(),
        )
    )
    subscriber_hash = hashlib.sha256(identity.encode()).hexdigest()
    delivery_id = f"expected:{subscriber_hash}:{task_id}:{completed.id}"
    manifest = {
        "attempted": 1,
        "delivered": 0,
        "failed": 0,
        "items": [{"index": 0, "kind": "document", "status": "pending"}],
    }
    intent = {
        "delivery_id": delivery_id,
        "subscriber_hash": subscriber_hash,
        "event_id": completed.id,
        "platform": sub["platform"],
        "status": "delivery_inflight",
        "observed_at": 1,
        "artifacts": manifest,
    }
    assert kb.mark_notify_event_lease_inflight(
        conn,
        task_id=task_id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        claim_token=token,
        event_id=cursor,
        receipt=intent,
    )
    message_only = {
        "delivery_id": delivery_id,
        "subscriber_hash": subscriber_hash,
        "event_id": completed.id,
        "platform": sub["platform"],
        "transport_message_id": "text-message-only",
        "artifacts": {
            "attempted": 0,
            "delivered": 0,
            "failed": 0,
            "items": [],
        },
    }
    with pytest.raises(ValueError, match="artifact evidence"):
        kb.ack_notify_event_lease(
            conn,
            task_id=task_id,
            platform=sub["platform"],
            chat_id=sub["chat_id"],
            thread_id=sub["thread_id"],
            claim_token=token,
            new_cursor=cursor,
            receipt=message_only,
        )
    persisted = kb.list_notify_subs(conn, task_id)[0]
    assert persisted["last_event_id"] == old_cursor
    assert persisted["delivery_claim_token"] == token
    assert not any(
        event.kind == "notification_delivery_acked"
        for event in kb.list_events(conn, task_id)
    )

    assert kb.mark_notify_event_lease_unknown(
        conn,
        task_id=task_id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        claim_token=token,
        event_id=cursor,
        receipt={
            **intent,
            "status": "delivery_unknown",
            "error_kind": "ambiguous_timeout",
        },
    )
    resolution = dict(
        task_id=task_id,
        platform=sub["platform"],
        chat_id=sub["chat_id"],
        thread_id=sub["thread_id"],
        claim_token=token,
        event_id=completed.id,
        delivery_id=delivery_id,
        subscriber_hash=subscriber_hash,
        outcome="delivered",
        reason="operator confirmed transport and artifact",
        actor="operator@example.test",
    )
    with pytest.raises(ValueError, match="artifact evidence"):
        kb.resolve_notify_event_delivery(conn, receipt=message_only, **resolution)
    persisted = kb.list_notify_subs(conn, task_id)[0]
    assert persisted["last_event_id"] == old_cursor
    assert persisted["delivery_claim_token"] == token

    complete_proof = {
        **message_only,
        "artifacts": {
            "attempted": 1,
            "delivered": 1,
            "failed": 0,
            "items": [
                {"index": 0, "kind": "document", "status": "delivered"}
            ],
        },
    }
    assert kb.resolve_notify_event_delivery(
        conn, receipt=complete_proof, **resolution
    )
    persisted = kb.list_notify_subs(conn, task_id)[0]
    assert persisted["last_event_id"] == completed.id
    assert persisted["delivery_claim_token"] is None


def test_qualification_status_and_finalize_block_exhausted_delivery(
    qualification_env
):
    env = qualification_env
    conn = env["conn"]
    _prepare(env)
    task_id = _task_for(env, "strategy").id
    source = kb.list_events(conn, task_id)[-1]
    delivery_id = f"exhausted:{task_id}:{source.id}"
    kb._append_event(
        conn,
        task_id,
        "notification_delivery_exhausted",
        {
            "source_event_id": source.id,
            "delivery_id": delivery_id,
            "subscriber_hash": "e" * 64,
            "failure_count": 12,
            "max_failures": 12,
            "receipt": {
                "delivery_id": delivery_id,
                "subscriber_hash": "e" * 64,
                "event_id": source.id,
                "platform": "telegram",
            },
        },
    )
    exhausted_id = kb.list_events(conn, task_id)[-1].id
    conn.execute(
        "UPDATE kanban_notify_subs SET delivery_claim_token = 'exhausted-token', "
        "delivery_claim_expires = NULL, delivery_claim_cursor = ? WHERE task_id = ?",
        (source.id, task_id),
    )
    conn.commit()

    report = qual.status(conn, run_id=RUN_ID)
    strategy = next(item for item in report["tasks"] if item["desk"] == "strategy")
    assert strategy["delivery_exhausted_event_ids"] == [exhausted_id]
    final = qual.finalize(
        conn,
        run_id=RUN_ID,
        operational_checks={name: True for name in qual.REQUIRED_OPERATIONAL_CHECKS},
        **_preflight_kwargs(env),
    )
    assert final["ok"] is False
    assert any(
        failure == "qualification has pending notification leases or cursors"
        for failure in final["failures"]
    )


def test_preflight_failure_creates_nothing_and_prepare_is_idempotent(qualification_env):
    env = qualification_env
    conn = env["conn"]
    bad_config = json.loads(json.dumps(env["config"]))
    bad_config["trading_control_plane"]["live_trading_enabled"] = True
    with pytest.raises(RuntimeError, match="preflight failed"):
        qual.prepare(
            conn,
            run_id=RUN_ID,
            config=bad_config,
            policy=env["policy"],
            gateway_config=env["gateway"],
            jobs=env["jobs"],
            profile_exists_fn=lambda _profile: True,
            capability_resolver=env["capabilities"],
            skill_resolver=lambda name: name == "kronos-forecasting",
        )
    assert conn.execute("SELECT COUNT(*) FROM tasks").fetchone()[0] == 0

    first = _prepare(env)
    second = _prepare(env)
    assert first["created"] == 12
    assert second["created"] == 0
    tasks = qual._qualification_tasks(conn, RUN_ID)
    assert len(tasks) == 12
    assert {task.status for task in tasks.values()} == {"scheduled"}
    assert all(task.workspace_kind == "scratch" for task in tasks.values())
    assert all(qual.TASK_PREFIX in task.title for task in tasks.values())
    assert all("Do not use network" in task.body for task in tasks.values())
    reviewer_parents = conn.execute(
        "SELECT COUNT(*) FROM task_links WHERE child_id = ?",
        (tasks["reviewer"].id,),
    ).fetchone()[0]
    qg_parents = conn.execute(
        "SELECT COUNT(*) FROM task_links WHERE child_id = ?",
        (tasks["qg"].id,),
    ).fetchone()[0]
    assert reviewer_parents == 10
    assert qg_parents == 1
    assert kb.recompute_ready(conn) == 0


def test_preflight_rejects_disabled_legacy_job_presence(qualification_env):
    env = qualification_env
    kwargs = _preflight_kwargs(env)
    kwargs["jobs"] = [
        *env["jobs"],
        {
            "id": "f7deac355248",
            "name": "auto-sync-research-skills",
            "script": "auto_sync_research_skills.py",
            "enabled": False,
            "state": "paused",
        },
    ]

    check = qual.preflight(**kwargs)

    assert check["ok"] is False
    assert check["legacy_job_count"] == 1
    assert "legacy Trading/Arbor jobs remain present" in check["failures"]


def test_preflight_rejects_disabled_duplicate_control_job(qualification_env):
    env = qualification_env
    kwargs = _preflight_kwargs(env)
    kwargs["jobs"] = [
        *env["jobs"],
        {
            "id": "duplicate-control-plane",
            "name": "Arbor Trading Control Plane",
            "enabled": False,
            "state": "paused",
        },
    ]

    check = qual.preflight(**kwargs)

    assert check["ok"] is False
    assert check["control_plane_job_count"] == 2
    assert "expected exactly one control-plane job, found 2" in check["failures"]


@pytest.mark.parametrize(
    "artifacts",
    (
        {"attempted": 0, "delivered": 1, "failed": 0, "items": []},
        {
            "attempted": 99,
            "delivered": 1,
            "failed": 0,
            "items": [
                {"index": 0, "kind": "document", "status": "delivered"}
            ],
        },
        {
            "attempted": 1,
            "delivered": 1,
            "failed": 0,
            "items": [
                {"index": 99, "kind": "document", "status": "delivered"}
            ],
        },
        {
            "attempted": 1,
            "delivered": 1,
            "failed": 0,
            "items": [
                {"index": 0, "kind": "image", "status": "delivered"}
            ],
        },
    ),
)
def test_delivery_evidence_requires_exact_single_artifact_proof(
    qualification_env, artifacts
):
    conn = qualification_env["conn"]
    desk = next(item for item in qual.DETAIL_DESKS if item.key == "backtesting")
    task_id = kb.create_task(
        conn,
        title="malformed qualification receipt",
        assignee=desk.profile,
        initial_status="scheduled",
        current_step_key=desk.lane,
        board=qual.BOARD,
    )
    assert kb.unblock_task(conn, task_id)
    assert kb.complete_task(conn, task_id, summary="synthetic completion")
    completed = [
        event for event in kb.list_events(conn, task_id) if event.kind == "completed"
    ][-1]
    subscriber_hash = "a" * 64
    receipt = {
        "delivery_id": (
            f"kanban:{qual.BOARD}:subscriber:{subscriber_hash}:"
            f"{task_id}:{completed.id}"
        ),
        "subscriber_hash": subscriber_hash,
        "event_id": completed.id,
        "kind": "completed",
        "run_id": completed.run_id,
        "correlation_id": qual._correlation_id(RUN_ID, desk),
        "profile": desk.profile,
        "lane": desk.lane,
        "destination_thread_id": desk.topic,
        "transport_message_id": "message-malformed",
        "artifacts": artifacts,
    }

    proof = qual._delivery_evidence(
        conn,
        task_id,
        completed.id,
        completed.run_id,
        RUN_ID,
        desk,
        lambda *_args: {"ack_event_id": 999, "receipt": receipt},
    )

    assert proof["ok"] is False
    assert proof["artifact_delivery"] == {
        "attempted": artifacts["attempted"],
        "delivered": artifacts["delivered"],
        "failed": artifacts["failed"],
    }


def test_release_evidence_and_finalize_full_synthetic_dag(qualification_env):
    env = qualification_env
    conn = env["conn"]
    _prepare(env)
    detail_release = qual.release(
        conn,
        run_id=RUN_ID,
        stage="details",
        **_preflight_kwargs(env),
    )
    assert len(detail_release["released_task_ids"]) == 10
    assert _task_for(env, "reviewer").status == "scheduled"
    assert _task_for(env, "qg").status == "scheduled"
    for desk in qual.DETAIL_DESKS:
        _complete_and_ack(env, desk)

    reviewer_release = qual.release(
        conn,
        run_id=RUN_ID,
        stage="reviewer",
        **_preflight_kwargs(env),
    )
    assert len(reviewer_release["released_task_ids"]) == 1
    reviewer_inputs = [
        item.filename for item in kb.list_attachments(conn, _task_for(env, "reviewer").id)
    ]
    assert "arbor-v2-qualification-reviewer-input-evidence.json" in reviewer_inputs
    _complete_and_ack(env, qual.REVIEWER_DESK)

    qg_release = qual.release(
        conn,
        run_id=RUN_ID,
        stage="qg",
        **_preflight_kwargs(env),
    )
    assert len(qg_release["released_task_ids"]) == 1
    _complete_and_ack(env, qual.QG_DESK)

    proof = qual.evidence(conn, run_id=RUN_ID)
    assert proof["ok"] is True
    assert all(item["delivery"]["ack_count"] == 1 for item in proof["tasks"])
    final = qual.finalize(
        conn,
        run_id=RUN_ID,
        operational_checks={
            name: True for name in qual.REQUIRED_OPERATIONAL_CHECKS
        },
        **_preflight_kwargs(env),
    )
    assert final["ok"] is True
    assert final["preserved"] is True
    assert final["pending_notification_task_ids"] == []


def test_finalize_fails_closed_without_full_operational_evidence(
    qualification_env,
):
    env = qualification_env
    conn = env["conn"]
    _prepare(env)

    final = qual.finalize(
        conn,
        run_id=RUN_ID,
        operational_checks={"inbound_routing": True},
        **_preflight_kwargs(env),
    )

    assert final["ok"] is False
    assert any(
        "operational evidence is missing checks" in failure
        for failure in final["failures"]
    )


def test_run_id_is_strict():
    with pytest.raises(ValueError, match="must match"):
        qual.validate_run_id("qualification-test")
    assert qual.validate_run_id(RUN_ID) == RUN_ID


def test_execution_proof_accepts_explicit_false_as_no_action():
    desk = qual.DESK_BY_KEY["execution"]

    assert qual._proof_values_valid(
        desk, {"event_recognized": True, "action_taken": False}
    )
    assert qual._proof_values_valid(
        desk, {"event_recognized": True, "action_taken": "NONE"}
    )
    assert not qual._proof_values_valid(
        desk, {"event_recognized": True, "action_taken": True}
    )


def test_qg_proof_accepts_pass_as_seen_reviewer_verdict():
    desk = qual.DESK_BY_KEY["qg"]

    assert qual._proof_values_valid(
        desk, {"reviewer_verdict_seen": "PASS", "executive_verdict": "PASS"}
    )
    assert qual._proof_values_valid(
        desk, {"reviewer_verdict_seen": True, "executive_verdict": "PASS"}
    )
    assert not qual._proof_values_valid(
        desk, {"reviewer_verdict_seen": "FAIL", "executive_verdict": "PASS"}
    )


def test_kronos_skill_is_resolved_through_native_registry(monkeypatch):
    from tools import skills_tool

    monkeypatch.setattr(
        skills_tool,
        "_find_all_skills",
        lambda **_kwargs: [{"name": "kronos-forecasting"}],
    )
    monkeypatch.setattr(
        skills_tool,
        "skill_view",
        lambda name, preprocess=False: json.dumps(
            {"success": name == "kronos-forecasting", "content": "# Kronos"}
        ),
    )
    assert qual._native_skill_resolvable("kronos-forecasting") is True
    monkeypatch.setattr(skills_tool, "_find_all_skills", lambda **_kwargs: [])
    assert qual._native_skill_resolvable("kronos-forecasting") is False
