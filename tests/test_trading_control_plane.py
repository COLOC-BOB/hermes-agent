from __future__ import annotations

import copy
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb
from hermes_cli.config import DEFAULT_CONFIG
from hermes_cli.kanban_routing import load_board_policy
from hermes_cli.trading_control_plane import (
    TradingEvent,
    TradingResearchLoopV2,
    apply_recovery_plan,
    discover_profile_capabilities,
    migrate_v1_cache,
    migrate_v1_state,
    plan_concurrent_lanes,
    plan_recovery,
    plan_workflow_dag,
    pulse_control_plane,
)


@pytest.fixture
def board() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(kb.SCHEMA_SQL)
    yield conn
    conn.close()


def _task(conn: sqlite3.Connection, task_id: str, *, assignee: str, status: str = "running") -> None:
    metadata = {
        "schema": "trading-control-plane-task/v2",
        "profile": assignee,
        "lane": "backtesting" if assignee == "tester" else "strategy_research",
        "correlation_id": "corr-7",
        "originating_chat_id": "chat-1",
        "originating_thread_id": 16,
    }
    conn.execute(
        """
        INSERT INTO tasks (
            id, title, body, assignee, status, created_by, created_at,
            workspace_kind, consecutive_failures, max_retries
        ) VALUES (?, ?, ?, ?, ?, 'orchestrator', 100, 'scratch', 1, 2)
        """,
        (
            task_id,
            task_id,
            "TRADING_CONTROL_PLANE_METADATA=" + json.dumps(metadata),
            assignee,
            status,
        ),
    )


@dataclass
class _Route:
    thread_id: int
    profile: str
    lane: str
    fallback_used: bool = False
    reason: str = "lane"


class _Policy:
    board = "trading-research"
    platform = "telegram"
    chat_id = None
    notifier_profile = None
    enabled = True
    routes = ()
    topics = {
        "strategy_research": 11,
        "strategy_engineering": 13,
        "backtesting": 16,
        "kronos_forecasting": 1490,
        "independent_review": 1674,
    }

    def resolve_outbound(self, *, lane=None, event_type=None, profile=None):
        return _Route(self.topics.get(lane, 10), profile, lane)

    def validate_profile(self, profile):
        if profile not in {"researcher", "developer", "tester", "reviewer", "kronos"}:
            raise ValueError(profile)

    def is_executive(self, _decision):
        return False


def test_event_envelope_preserves_full_identity_and_route():
    event = TradingEvent(
        event_type="task.completed",
        board="trading-research",
        task_id="task-1",
        run_id=4,
        correlation_id="corr-7",
        profile="tester",
        lane="backtesting",
        source_thread_id=16,
        parent_task_id="parent",
        dependency_ids=("parent",),
        status="done",
        summary="deterministic validation complete",
        timestamp=123,
        event_id=8,
    ).routed(_Policy())

    restored = TradingEvent.from_dict(event.to_dict())
    assert restored == event
    assert restored.destination_thread_id == 16
    assert restored.dedupe_key == "trading-research:task-1:4:8"


def test_projection_rebuilds_from_all_kanban_facts_and_cache_is_idempotent(
    board: sqlite3.Connection, tmp_path: Path
):
    _task(board, "parent", assignee="researcher", status="done")
    _task(board, "child", assignee="tester")
    board.execute("INSERT INTO task_links (parent_id, child_id) VALUES ('parent', 'child')")
    board.execute(
        """
        INSERT INTO task_runs (
            task_id, profile, status, worker_pid, last_heartbeat_at,
            started_at, ended_at, outcome, summary, metadata
        ) VALUES ('child', 'tester', 'done', 99, 120, 105, 130,
                  'completed', 'passed', '{"current_iteration": 2}')
        """
    )
    run_id = board.execute("SELECT id FROM task_runs WHERE task_id='child'").fetchone()[0]
    board.execute(
        "INSERT INTO task_events (task_id, run_id, kind, payload, created_at) "
        "VALUES ('child', ?, 'completed', ?, 130)",
        (run_id, json.dumps({"correlation_id": "corr-7", "summary": "passed"})),
    )
    board.execute(
        "INSERT INTO task_attachments (task_id, filename, stored_path, size, created_at) "
        "VALUES ('child', 'result.json', 'safe/result.json', 12, 129)"
    )
    board.execute(
        "INSERT INTO kanban_notify_subs "
        "(task_id, platform, chat_id, thread_id, created_at) "
        "VALUES ('child', 'telegram', 'chat-1', '16', 101)"
    )
    board.commit()
    cache = tmp_path / "state.json"
    loop = TradingResearchLoopV2(board, cache_path=cache, policy=_Policy())

    first = loop.rebuild()
    first_mtime = cache.stat().st_mtime_ns
    second = loop.rebuild()

    assert first == second
    assert cache.stat().st_mtime_ns == first_mtime
    task = second["tasks"]["child"]
    assert task["dependency_ids"] == ["parent"]
    assert task["run_id"] == run_id
    assert task["current_iteration"] == 2
    assert task["destination_thread_id"] == 16
    assert second["events"][0]["task_id"] == "child"
    assert second["events"][0]["correlation_id"] == "corr-7"
    assert second["events"][0]["dedupe_key"].endswith(":1")


def test_v1_migration_is_deterministic_and_does_not_import_mutable_counters():
    legacy = {
        "schema_version": 1,
        "loop_id": "old",
        "goal": "audit only",
        "status": "researching",
        "iteration": 999,
        "consecutive_failures": 88,
    }
    projection = {
        "schema_version": 2,
        "projection": "TradingResearchLoop",
        "tasks": {},
        "revision": "facts",
    }

    first = migrate_v1_state(legacy, projection)
    second = migrate_v1_state(legacy, projection)

    assert first == second
    assert first["revision"] == "facts"
    assert first["migration"]["legacy_annotations"] == {
        "loop_id": "old",
        "goal": "audit only",
    }
    assert first["migration"]["operational_state_imported"] is False


def test_configurable_dags_restore_developer_only_for_executable_work_and_kronos():
    documentary = plan_workflow_dag({"lane": "academic_research"}, policy=_Policy())
    executable = plan_workflow_dag(
        {"lane": "weird_edges", "executable_required": True}, policy=_Policy()
    )
    kronos = plan_workflow_dag(
        {"lane": "kronos_forecasting", "kronos_required": True}, policy=_Policy()
    )

    assert all(node.profile != "developer" for node in documentary)
    assert any(node.profile == "developer" and node.executable for node in executable)
    assert next(node for node in executable if node.key == "backtest").parents == ("development",)
    assert next(node for node in kronos if node.key == "research").parents == ("kronos",)
    concurrent = plan_concurrent_lanes(
        ({"lane": "academic_research"}, {"lane": "kronos_forecasting"}), policy=_Policy()
    )
    assert set(concurrent) == {"academic_research", "kronos_forecasting"}


def test_capability_discovery_reads_real_profile_assets_and_redacts_mcp(
    tmp_path: Path
):
    skill = tmp_path / "skills" / "quant-research"
    skill.mkdir(parents=True)
    skill.joinpath("SKILL.md").write_text(
        "---\nname: quant-research\n---\n# Quant\n", encoding="utf-8"
    )
    config = {
        "mcp_servers": {
            "traderdev": {
                "command": "server",
                "env": {"API_KEY": "must-not-leak"},
                "enabled": True,
            }
        },
        "security": {"api_key": "must-not-leak", "redact_secrets": True},
    }
    discovered = discover_profile_capabilities(
        "researcher",
        profile_home=tmp_path,
        config=config,
        toolset_resolver=lambda _config, _platform: {"web"},
        mcp_status=[{"name": "traderdev", "connected": True, "tools": 3}],
    )

    assert discovered["skills"] == ["quant-research"]
    assert "web_search" in discovered["tools"]
    assert discovered["mcp_servers"] == [
        {
            "name": "traderdev",
            "enabled": True,
            "connected": True,
            "status": "configured",
            "transport": "stdio",
            "tools": 3,
        }
    ]
    assert "must-not-leak" not in json.dumps(discovered)


def test_capability_discovery_accepts_single_external_skill_directory(
    tmp_path: Path,
):
    profile_home = tmp_path / "profile"
    profile_home.mkdir()
    external = tmp_path / "shared-skills"
    skill = external / "kronos-forecasting"
    skill.mkdir(parents=True)
    skill.joinpath("SKILL.md").write_text(
        "---\nname: kronos-forecasting\n---\n# Kronos\n", encoding="utf-8"
    )

    discovered = discover_profile_capabilities(
        "kronos",
        profile_home=profile_home,
        config={"skills": {"external_dirs": str(external)}},
        toolset_resolver=lambda _config, _platform: set(),
    )

    assert discovered["skills"] == ["kronos-forecasting"]


def test_recovery_planner_is_bounded_and_honors_retry_budget():
    projection = {
        "tasks": {
            "archived": {"status": "archived"},
            "dependency": {
                "status": "ready",
                "dependency_ids": ["archived"],
                "retry_metadata": {},
            },
            "dead": {
                "status": "running",
                "run_id": 9,
                "worker_pid": 44,
                "last_heartbeat_at": 10,
                "retry_metadata": {"attempts": 2, "consecutive_failures": 2, "max_retries": 2},
            },
            "iteration": {
                "status": "failed",
                "error": "iteration budget exhausted",
                "retry_metadata": {"attempts": 1},
            },
        }
    }
    decisions = plan_recovery(
        projection,
        now=100,
        stale_after_seconds=20,
        max_actions=3,
        process_alive=lambda _pid: False,
    )

    assert len(decisions) == 3
    by_task = {decision.task_id: decision for decision in decisions}
    assert by_task["dead"].action == "block"
    assert by_task["dependency"].action == "repair_dependency"
    assert by_task["iteration"].reason == "iteration budget exhausted"


def test_projection_preserves_needs_input_reason_and_planner_escalates_for_arbitration(
    board: sqlite3.Connection, tmp_path: Path
):
    _task(board, "human-decision", assignee="researcher", status="blocked")
    board.execute(
        "UPDATE tasks SET block_kind = 'needs_input', block_recurrences = 1 "
        "WHERE id = 'human-decision'"
    )
    board.execute(
        "INSERT INTO task_runs "
        "(task_id, profile, status, started_at, ended_at, outcome, summary) "
        "VALUES ('human-decision', 'researcher', 'blocked', 101, 102, "
        "'blocked', 'Choose the authoritative dataset')"
    )
    run_id = board.execute(
        "SELECT id FROM task_runs WHERE task_id = 'human-decision'"
    ).fetchone()[0]
    board.execute(
        "INSERT INTO task_events (task_id, run_id, kind, payload, created_at) "
        "VALUES ('human-decision', ?, 'blocked', ?, 102)",
        (
            run_id,
            json.dumps(
                {
                    "kind": "needs_input",
                    "reason": "Choose the authoritative dataset",
                }
            ),
        ),
    )
    board.commit()

    projection = TradingResearchLoopV2(
        board, cache_path=tmp_path / "state.json", policy=_Policy()
    ).rebuild(persist=False)
    task = projection["tasks"]["human-decision"]
    decisions = plan_recovery(projection, now=200)

    assert task["block_kind"] == "needs_input"
    assert task["block_reason"] == "Choose the authoritative dataset"
    assert projection["blockers"] == [
        {
            "task_id": "human-decision",
            "kind": "needs_input",
            "reason": "Choose the authoritative dataset",
            "retry": task["retry_metadata"],
        }
    ]
    assert len(decisions) == 1
    assert decisions[0].action == "arbitrate"
    assert decisions[0].reason == "Choose the authoritative dataset"


@pytest.mark.parametrize(
    ("failures", "expected"),
    ((0, "retry"), (1, "retry"), (2, "block"), (3, "block")),
)
def test_recovery_retry_cap_is_stable_and_never_retries_at_or_above_budget(
    failures: int, expected: str
):
    projection = {
        "tasks": {
            "worker-failure": {
                "status": "crashed",
                "run_id": failures + 1,
                "retry_metadata": {
                    "attempts": failures + 1,
                    "consecutive_failures": failures,
                    "max_retries": 2,
                },
            }
        }
    }

    first = plan_recovery(projection, now=500)
    second = plan_recovery(projection, now=500)

    assert first == second
    assert len(first) == 1
    assert first[0].action == expected
    assert first[0].retry_budget == 2


def test_pulse_rebuilds_cache_and_syncs_native_subscription_to_derived_lane(
    board: sqlite3.Connection, tmp_path: Path
):
    _task(board, "validation", assignee="tester")
    board.execute(
        "INSERT INTO kanban_notify_subs "
        "(task_id, platform, chat_id, thread_id, created_at) "
        "VALUES ('validation', 'telegram', 'trading-chat', '10', 100)"
    )
    board.commit()

    config = copy.deepcopy(DEFAULT_CONFIG)
    config["kanban"]["routing"]["boards"]["trading-research"]["enabled"] = True
    result = pulse_control_plane(
        board,
        config,
        cache_path=tmp_path / "state.json",
        now=101,
    )

    assert result["subscriptions"][0]["action"] == "routed"
    subscription = board.execute(
        "SELECT thread_id, delivery_metadata FROM kanban_notify_subs "
        "WHERE task_id = 'validation'"
    ).fetchone()
    assert subscription["thread_id"] == "16"
    identity = json.loads(subscription["delivery_metadata"])
    assert identity["task_id"] == "validation"
    assert identity["correlation_id"] == "corr-7"


def test_projection_uses_delivery_metadata_for_original_source(
    board: sqlite3.Connection, tmp_path: Path
):
    _task(board, "routed", assignee="tester")
    board.execute(
        "INSERT INTO kanban_notify_subs "
        "(task_id, platform, chat_id, thread_id, delivery_metadata, created_at) "
        "VALUES ('routed', 'telegram', 'destination-chat', '16', ?, 100)",
        (
            json.dumps(
                {
                    "originating_chat_id": "origin-chat",
                    "originating_thread_id": "10",
                    "destination_thread_id": "16",
                    "correlation_id": "corr-delivery",
                }
            ),
        ),
    )
    board.commit()

    projection = TradingResearchLoopV2(
        board, cache_path=tmp_path / "state.json", policy=_Policy()
    ).rebuild(persist=False)
    task = projection["tasks"]["routed"]

    assert task["originating_chat_id"] == "origin-chat"
    assert task["originating_thread_id"] == "10"
    assert task["destination_thread_id"] == 16
    # Body metadata remains the task's canonical correlation when present.
    assert task["correlation_id"] == "corr-7"


def test_projection_preserves_native_current_step_lane(
    board: sqlite3.Connection, tmp_path: Path
):
    _task(board, "native-lane", assignee="tester")
    board.execute(
        "UPDATE tasks SET current_step_key = 'forward_testing' WHERE id = 'native-lane'"
    )
    board.commit()

    projection = TradingResearchLoopV2(
        board, cache_path=tmp_path / "state.json"
    ).rebuild(persist=False)

    assert projection["tasks"]["native-lane"]["lane"] == "forward_testing"


def test_historical_events_do_not_borrow_current_task_state_and_sort_ids_numerically(
    board: sqlite3.Connection, tmp_path: Path
):
    _task(board, "history", assignee="tester", status="blocked")
    board.execute(
        "UPDATE tasks SET consecutive_failures = 9, last_failure_error = 'current failure' "
        "WHERE id = 'history'"
    )
    board.execute(
        "INSERT INTO task_runs "
        "(id, task_id, profile, status, started_at, ended_at, outcome, summary) "
        "VALUES (7, 'history', 'tester', 'done', 90, 100, 'completed', 'old pass')"
    )
    board.execute(
        "INSERT INTO task_events (id, task_id, run_id, kind, payload, created_at) "
        "VALUES (10, 'history', NULL, 'blocked', ?, 100)",
        (json.dumps({"reason": "later block", "kind": "needs_input"}),),
    )
    board.execute(
        "INSERT INTO task_events (id, task_id, run_id, kind, payload, created_at) "
        "VALUES (2, 'history', 7, 'completed', ?, 100)",
        (json.dumps({"summary": "old pass"}),),
    )
    board.execute(
        "INSERT INTO task_attachments (task_id, filename, stored_path, size, created_at) "
        "VALUES ('history', 'new.json', 'new.json', 3, 101)"
    )
    board.commit()

    projection = TradingResearchLoopV2(
        board, cache_path=tmp_path / "state.json", policy=_Policy()
    ).rebuild(persist=False)
    completed, blocked = projection["events"]

    assert [completed["event_id"], blocked["event_id"]] == [2, 10]
    assert completed["status"] == "done"
    assert completed["error"] is None
    assert completed["artifacts"] == []
    assert completed["retry_metadata"] == {"attempt": 1}
    assert blocked["status"] == "blocked"
    assert blocked["summary"] == "later block"
    assert blocked["retry_metadata"] == {}


def test_untrusted_v2_migration_input_cannot_replace_fresh_projection():
    fresh = {
        "schema_version": 2,
        "projection": "TradingResearchLoop",
        "source_of_truth": "kanban",
        "revision": "fresh-facts",
        "tasks": {"real": {"status": "running"}},
    }
    untrusted = {
        "schema_version": 2,
        "source_of_truth": "cache",
        "revision": "forged",
        "tasks": {"forged": {}},
        "loop_id": "legacy-safe",
        "goal": "retain this annotation",
        "scope": {"symbol": "BTC", "api_key": "must-not-survive"},
    }

    migrated = migrate_v1_state(untrusted, fresh)

    assert migrated["revision"] == "fresh-facts"
    assert migrated["tasks"] == fresh["tasks"]
    assert migrated["source_of_truth"] == "kanban"
    assert migrated["migration"]["from_schema_version"] == 2
    assert migrated["migration"]["legacy_annotations"] == {
        "loop_id": "legacy-safe",
        "goal": "retain this annotation",
        "scope": {"symbol": "BTC"},
    }


def test_profile_capability_discovery_rejects_path_shaped_profile_names(tmp_path: Path):
    with pytest.raises(ValueError, match="profile|Profile"):
        discover_profile_capabilities("../../foreign", profile_home=tmp_path)


def test_atomic_projection_writes_use_unique_tempfiles_in_one_process(tmp_path: Path):
    legacy = tmp_path / "legacy.json"
    legacy.write_text(json.dumps({"schema_version": 1, "loop_id": "legacy"}), encoding="utf-8")
    output = tmp_path / "projection.json"
    projection = {
        "schema_version": 2,
        "projection": "TradingResearchLoop",
        "source_of_truth": "kanban",
        "revision": "same",
        "tasks": {},
    }

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(
            pool.map(
                lambda _index: migrate_v1_cache(legacy, projection, output_path=output),
                range(8),
            )
        )

    assert all(result == results[0] for result in results)
    assert json.loads(output.read_text(encoding="utf-8")) == results[0]
    assert list(tmp_path.glob("*.tmp")) == []


def test_pulse_delegates_running_retry_to_dispatcher_and_audits_idempotently(
    board: sqlite3.Connection, tmp_path: Path
):
    _task(board, "stale", assignee="tester")
    board.execute(
        "UPDATE tasks SET claim_lock = 'other-host:claim', claim_expires = 9999, "
        "worker_pid = 123, last_heartbeat_at = 10 WHERE id = 'stale'"
    )
    board.execute(
        "INSERT INTO task_runs "
        "(task_id, profile, status, claim_lock, worker_pid, last_heartbeat_at, started_at) "
        "VALUES ('stale', 'tester', 'running', 'other-host:claim', 123, 10, 10)"
    )
    run_id = board.execute("SELECT id FROM task_runs WHERE task_id = 'stale'").fetchone()[0]
    board.execute("UPDATE tasks SET current_run_id = ? WHERE id = 'stale'", (run_id,))
    board.commit()
    config = {
        "trading_control_plane": {
            "recovery": {
                "stale_after_seconds": 20,
                "retry_budget": 2,
                "max_actions": 5,
                "apply": True,
            }
        }
    }

    first = pulse_control_plane(
        board, config, cache_path=tmp_path / "state.json", policy=_Policy(), now=100
    )
    second = pulse_control_plane(
        board, config, cache_path=tmp_path / "state.json", policy=_Policy(), now=100
    )

    assert first["recovery_results"][0]["outcome"] == "delegated_to_dispatcher"
    assert first["recovery_results"][0]["mutated"] is False
    assert second["recovery_results"][0]["idempotent_replay"] is True
    assert kb.get_task(board, "stale").status == "running"
    assert board.execute(
        "SELECT COUNT(*) FROM task_events "
        "WHERE task_id = 'stale' AND kind = 'control_plane_recovery'"
    ).fetchone()[0] == 1
    assert first["projection"]["recovery_audit"][0]["task_id"] == "stale"


def test_transient_recovery_applies_for_latest_run_and_replays_idempotently(
    board: sqlite3.Connection, tmp_path: Path
):
    _task(board, "transient-current", assignee="tester", status="ready")
    board.commit()
    assert kb.block_task(
        board,
        "transient-current",
        reason="qualification transient blocker",
        kind="transient",
    )
    projection = TradingResearchLoopV2(
        board, cache_path=tmp_path / "state.json", policy=_Policy()
    ).rebuild(persist=False)
    decisions = plan_recovery(projection, now=200)

    assert len(decisions) == 1
    assert decisions[0].task_id == "transient-current"
    assert decisions[0].run_id is not None
    first = apply_recovery_plan(board, decisions)
    replay = apply_recovery_plan(board, decisions)

    assert first[0]["outcome"] == "released_to_dispatcher"
    assert first[0]["mutated"] is True
    assert kb.get_task(board, "transient-current").status == "ready"
    assert replay[0]["outcome"] == "released_to_dispatcher"
    assert replay[0]["idempotent_replay"] is True
    assert board.execute(
        "SELECT COUNT(*) FROM task_events "
        "WHERE task_id = 'transient-current' AND kind = 'control_plane_recovery'"
    ).fetchone()[0] == 1


def test_recovery_planner_ignores_terminal_tasks_with_historical_errors(
    board: sqlite3.Connection, tmp_path: Path
):
    _task(board, "terminal-error", assignee="tester", status="ready")
    board.commit()
    claimed = kb.claim_task(board, "terminal-error", claimer="qualification-test")
    assert claimed is not None
    assert kb.complete_task(
        board,
        "terminal-error",
        summary="Iteration budget exhausted (30/30)",
    )
    board.execute(
        "UPDATE task_runs SET error = ? WHERE id = ?",
        ("Iteration budget exhausted (30/30)", claimed.current_run_id),
    )
    board.commit()

    projection = TradingResearchLoopV2(
        board, cache_path=tmp_path / "state.json", policy=_Policy()
    ).rebuild(persist=False)

    assert plan_recovery(projection, now=200) == []


def test_recovery_rejects_stale_decision_without_mutating_new_attempt(
    board: sqlite3.Connection, tmp_path: Path
):
    _task(board, "transient-stale", assignee="tester", status="ready")
    board.commit()
    assert kb.block_task(
        board,
        "transient-stale",
        reason="qualification transient blocker",
        kind="transient",
    )
    projection = TradingResearchLoopV2(
        board, cache_path=tmp_path / "state.json", policy=_Policy()
    ).rebuild(persist=False)
    decisions = plan_recovery(projection, now=200)
    assert len(decisions) == 1
    planned_run_id = decisions[0].run_id
    assert planned_run_id is not None

    assert kb.unblock_task(board, "transient-stale")
    claimed = kb.claim_task(board, "transient-stale", claimer="qualification-test")
    assert claimed is not None
    assert claimed.current_run_id is not None
    assert claimed.current_run_id != planned_run_id
    before = kb.get_task(board, "transient-stale")

    first = apply_recovery_plan(board, decisions)
    after = kb.get_task(board, "transient-stale")
    replay = apply_recovery_plan(board, decisions)

    assert first[0]["outcome"] == "stale_decision"
    assert first[0]["mutated"] is False
    assert first[0]["detail"] == (
        f"planned_run_id={planned_run_id}; latest_run_id={claimed.current_run_id}"
    )
    assert after.status == before.status == "running"
    assert after.current_run_id == before.current_run_id == claimed.current_run_id
    assert after.claim_lock == before.claim_lock == "qualification-test"
    assert replay[0]["outcome"] == "stale_decision"
    assert replay[0]["idempotent_replay"] is True
    assert replay[0]["event_id"] == first[0]["event_id"]
    assert board.execute(
        "SELECT COUNT(*) FROM task_events "
        "WHERE task_id = 'transient-stale' AND kind = 'control_plane_recovery'"
    ).fetchone()[0] == 1


def test_recovery_unblock_cas_rejects_run_started_after_precheck(
    board: sqlite3.Connection,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    _task(board, "transient-race", assignee="tester", status="ready")
    board.commit()
    assert kb.block_task(
        board,
        "transient-race",
        reason="qualification transient blocker",
        kind="transient",
    )
    projection = TradingResearchLoopV2(
        board, cache_path=tmp_path / "state.json", policy=_Policy()
    ).rebuild(persist=False)
    decisions = plan_recovery(projection, now=200)
    assert len(decisions) == 1
    planned_run_id = int(decisions[0].run_id)

    real_unblock = kb.unblock_task
    race: dict[str, int] = {"calls": 0}

    def start_new_run_before_atomic_unblock(
        conn: sqlite3.Connection,
        task_id: str,
        *,
        expected_latest_run_id: int | None = None,
    ) -> bool:
        race["calls"] += 1
        assert expected_latest_run_id == planned_run_id
        with kb.write_txn(conn):
            run = conn.execute(
                "INSERT INTO task_runs "
                "(task_id, profile, status, claim_lock, started_at) "
                "VALUES (?, 'tester', 'running', 'race-claim', 201)",
                (task_id,),
            )
            race["run_id"] = int(run.lastrowid)
            conn.execute(
                "UPDATE tasks SET status = 'running', current_run_id = ?, "
                "claim_lock = 'race-claim' WHERE id = ?",
                (race["run_id"], task_id),
            )
        return real_unblock(
            conn,
            task_id,
            expected_latest_run_id=expected_latest_run_id,
        )

    monkeypatch.setattr(kb, "unblock_task", start_new_run_before_atomic_unblock)
    first = apply_recovery_plan(board, decisions)
    replay = apply_recovery_plan(board, decisions)
    task = kb.get_task(board, "transient-race")

    assert race["calls"] == 1
    assert first[0]["outcome"] == "stale_decision"
    assert first[0]["mutated"] is False
    assert first[0]["detail"] == (
        f"planned_run_id={planned_run_id}; latest_run_id={race['run_id']}"
    )
    assert task.status == "running"
    assert task.current_run_id == race["run_id"]
    assert task.claim_lock == "race-claim"
    assert replay[0]["outcome"] == "stale_decision"
    assert replay[0]["idempotent_replay"] is True
    assert replay[0]["event_id"] == first[0]["event_id"]
    assert board.execute(
        "SELECT COUNT(*) FROM task_events "
        "WHERE task_id = 'transient-race' AND kind = 'control_plane_recovery'"
    ).fetchone()[0] == 1


def test_pulse_purges_terminal_subscriptions_without_reposting(
    board: sqlite3.Connection, tmp_path: Path
):
    _task(board, "finished", assignee="reviewer", status="done")
    board.execute(
        "INSERT INTO kanban_notify_subs "
        "(task_id, platform, chat_id, thread_id, created_at) "
        "VALUES ('finished', 'telegram', 'chat', '1674', 100)"
    )
    board.commit()

    result = pulse_control_plane(
        board,
        {"trading_control_plane": {"recovery": {"max_actions": 2}}},
        cache_path=tmp_path / "state.json",
        policy=_Policy(),
        now=100,
    )

    assert result["subscriptions"] == [
        {"task_id": "finished", "action": "purged_terminal", "removed": 1}
    ]
    assert kb.list_notify_subs(board, task_id="finished") == []


def test_pulse_retains_terminal_subscription_until_event_lease_is_acked(
    board: sqlite3.Connection, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path))
    monkeypatch.setenv("HERMES_HOME", str(tmp_path / "hermes"))
    _task(board, "just-finished", assignee="reviewer", status="ready")
    board.commit()
    kb.add_notify_sub(
        board,
        task_id="just-finished",
        platform="telegram",
        chat_id="chat",
        thread_id="1674",
    )
    assert kb.complete_task(board, "just-finished", result="done") is True
    config = {"trading_control_plane": {"recovery": {"max_actions": 2}}}

    pending = pulse_control_plane(
        board,
        config,
        cache_path=tmp_path / "state.json",
        policy=_Policy(),
        now=100,
    )

    assert pending["subscriptions"] == [
        {"task_id": "just-finished", "action": "terminal_pending", "removed": 0}
    ]
    assert len(kb.list_notify_subs(board, task_id="just-finished")) == 1

    token, _old_cursor, new_cursor, events = kb.lease_notify_events_for_sub(
        board,
        task_id="just-finished",
        platform="telegram",
        chat_id="chat",
        thread_id="1674",
        kinds=("completed",),
        now=101,
    )
    assert token
    assert [event.kind for event in events] == ["completed"]

    leased = pulse_control_plane(
        board,
        config,
        cache_path=tmp_path / "state.json",
        policy=_Policy(),
        now=101,
    )
    assert leased["subscriptions"][0]["action"] == "terminal_pending"
    assert len(kb.list_notify_subs(board, task_id="just-finished")) == 1

    assert kb.ack_notify_event_lease(
        board,
        task_id="just-finished",
        platform="telegram",
        chat_id="chat",
        thread_id="1674",
        claim_token=token,
        new_cursor=new_cursor,
    )
    acked = pulse_control_plane(
        board,
        config,
        cache_path=tmp_path / "state.json",
        policy=_Policy(),
        now=102,
    )
    assert acked["subscriptions"][0]["action"] == "purged_terminal"
    assert kb.list_notify_subs(board, task_id="just-finished") == []


def test_projection_derives_profile_lane_and_executive_event_from_shared_policy(
    board: sqlite3.Connection, tmp_path: Path
):
    _task(board, "policy-derived", assignee="researcher")
    board.execute(
        "UPDATE tasks SET body = ? WHERE id = 'policy-derived'",
        (
            "TRADING_CONTROL_PLANE_METADATA="
            + json.dumps({"correlation_id": "policy-correlation"}),
        ),
    )
    board.execute(
        "INSERT INTO task_events (task_id, kind, payload, created_at) "
        "VALUES ('policy-derived', 'summary', ?, 101)",
        (json.dumps({"event_type": "executive.summary"}),),
    )
    board.commit()
    policy = load_board_policy(DEFAULT_CONFIG, "trading-research")

    projection = TradingResearchLoopV2(
        board, cache_path=tmp_path / "state.json", policy=policy
    ).rebuild(persist=False)

    assert projection["tasks"]["policy-derived"]["lane"] == "strategy_research"
    event = projection["events"][0]
    assert event["lane"] == "executive"
    assert event["profile"] == "orchestrator"
    assert event["destination_thread_id"] == "10"
    assert event["executive_route"] is True


def test_pulse_repairs_archived_dependency_once_via_native_unlink(
    board: sqlite3.Connection, tmp_path: Path
):
    _task(board, "old-parent", assignee="researcher", status="archived")
    _task(board, "waiting-child", assignee="developer", status="blocked")
    board.execute(
        "INSERT INTO task_links (parent_id, child_id) VALUES ('old-parent', 'waiting-child')"
    )
    board.commit()
    config = {
        "trading_control_plane": {
            "recovery": {"max_actions": 5, "retry_budget": 2, "apply": True}
        }
    }

    first = pulse_control_plane(
        board, config, cache_path=tmp_path / "state.json", policy=_Policy(), now=101
    )
    second = pulse_control_plane(
        board, config, cache_path=tmp_path / "state.json", policy=_Policy(), now=101
    )

    assert first["recovery_results"][0]["outcome"] == "dependency_repaired"
    assert first["recovery_results"][0]["mutated"] is True
    assert kb.parent_ids(board, "waiting-child") == []
    assert second["recovery_plan"] == []
    assert board.execute(
        "SELECT COUNT(*) FROM task_events WHERE task_id = 'waiting-child' "
        "AND kind = 'control_plane_recovery'"
    ).fetchone()[0] == 1


def test_dependency_repair_cas_preserves_link_when_new_run_starts(
    board: sqlite3.Connection,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    _task(board, "race-parent", assignee="researcher", status="archived")
    _task(board, "race-child", assignee="developer", status="ready")
    board.execute(
        "INSERT INTO task_links (parent_id, child_id) VALUES (?, ?)",
        ("race-parent", "race-child"),
    )
    board.commit()
    assert kb.block_task(
        board,
        "race-child",
        reason="waiting on archived dependency",
        kind="needs_input",
    )
    projection = TradingResearchLoopV2(
        board, cache_path=tmp_path / "state.json", policy=_Policy()
    ).rebuild(persist=False)
    [decision] = [
        item
        for item in plan_recovery(projection, now=200)
        if item.task_id == "race-child"
    ]
    planned_run_id = decision.run_id
    assert planned_run_id is not None

    original_unlink = kb.unlink_tasks

    def interleaved_unlink(conn, parent_id, child_id, **kwargs):
        promoted, error = kb.promote_task(
            conn,
            child_id,
            actor="qualification-operator",
            reason="concurrent retry",
        )
        assert promoted, error
        claimed = kb.claim_task(conn, child_id, claimer="new-dispatcher-attempt")
        assert claimed is not None
        return original_unlink(conn, parent_id, child_id, **kwargs)

    monkeypatch.setattr(kb, "unlink_tasks", interleaved_unlink)
    [result] = apply_recovery_plan(board, [decision])
    task = kb.get_task(board, "race-child")

    assert result["outcome"] == "stale_decision", result.get("detail")
    assert result["mutated"] is False
    assert task.status == "running"
    assert task.claim_lock == "new-dispatcher-attempt"
    assert task.current_run_id != planned_run_id
    assert kb.parent_ids(board, "race-child") == ["race-parent"]


def test_pulse_audits_stale_worker_at_retry_cap_without_competing_with_dispatcher(
    board: sqlite3.Connection, tmp_path: Path
):
    _task(board, "capped", assignee="tester")
    board.execute(
        "UPDATE tasks SET claim_lock = 'remote:claim', claim_expires = 9999, "
        "worker_pid = 321, last_heartbeat_at = 10, consecutive_failures = 2 "
        "WHERE id = 'capped'"
    )
    board.execute(
        "INSERT INTO task_runs "
        "(task_id, profile, status, claim_lock, worker_pid, last_heartbeat_at, started_at) "
        "VALUES ('capped', 'tester', 'running', 'remote:claim', 321, 10, 10)"
    )
    run_id = board.execute("SELECT id FROM task_runs WHERE task_id = 'capped'").fetchone()[0]
    board.execute("UPDATE tasks SET current_run_id = ? WHERE id = 'capped'", (run_id,))
    board.commit()
    config = {
        "trading_control_plane": {
            "recovery": {
                "stale_after_seconds": 20,
                "retry_budget": 2,
                "max_actions": 5,
                "apply": True,
            }
        }
    }

    result = pulse_control_plane(
        board, config, cache_path=tmp_path / "state.json", policy=_Policy(), now=100
    )

    assert result["recovery_plan"][0]["action"] == "block"
    assert result["recovery_results"][0]["outcome"] == "delegated_to_dispatcher"
    assert result["recovery_results"][0]["mutated"] is False
    task = kb.get_task(board, "capped")
    assert task.status == "running"
    assert task.claim_lock == "remote:claim"
    assert task.block_kind is None
