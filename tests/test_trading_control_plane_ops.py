from __future__ import annotations

import json
import threading
import time
from pathlib import Path

import pytest
import yaml

from hermes_cli import trading_control_plane_ops as ops
from hermes_cli.config import DEFAULT_CONFIG, read_raw_config


def _jobs():
    from cron import jobs

    return jobs


@pytest.fixture
def control_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(home / "kanban"))
    monkeypatch.delenv("HERMES_KANBAN_DB", raising=False)
    monkeypatch.delenv("HERMES_KANBAN_BOARD", raising=False)
    monkeypatch.delenv("HERMES_KANBAN_WORKSPACES_ROOT", raising=False)
    return home


def _seed_job(*, name: str, script: str, prompt: str = "") -> dict:
    return _jobs().create_job(
        prompt=prompt,
        schedule="every 1h",
        name=name,
        deliver="local",
        script=script,
        no_agent=True,
    )


def _seed_legacy_jobs() -> list[dict]:
    replacement = _seed_job(name="Old Arbor launcher", script="old_arbor.py")
    legacy_pulse = _seed_job(name="Arbor Continuous Orchestrator Pulse", script="old_pulse.py")
    research = _seed_job(name=ops.RESEARCH_JOB_NAME, script="strategy_research.py")
    watchdog = _seed_job(
        name="Hermes orchestrator watchdog",
        script="trading_watchdog.py",
        prompt=(
            "Watchdog trading deterministe: inspecte le board Kanban "
            "trading-research et exige le pulse historique."
        ),
    )
    collector = _seed_job(name="Market data watchdog", script="collect_market_data.py")
    experiment = _seed_job(
        name=ops.LEGACY_EXPERIMENT_JOB_NAME,
        script="evaluate_orderbook_strategy.py",
        prompt="Execute the legacy orderbook strategy backtest and deliver to QG",
    )
    jobs = _jobs().load_jobs()
    remap = {
        replacement["id"]: ops.REPLACED_JOB_ID,
        legacy_pulse["id"]: ops.LEGACY_PULSE_JOB_ID,
        watchdog["id"]: ops.LEGACY_WATCHDOG_JOB_ID,
        experiment["id"]: ops.LEGACY_EXPERIMENT_JOB_ID,
    }
    for job in jobs:
        if job["id"] in remap:
            job["id"] = remap[job["id"]]
    _jobs().save_jobs(jobs)
    return jobs


def _write_minimal_routing_config(home: Path) -> None:
    config = {
        "kanban": {
            "routing": {
                "boards": {
                    "trading-research": {
                        "enabled": True,
                        "chat_id": "fake-chat",
                    }
                }
            }
        }
    }
    (home / "config.yaml").write_text(
        yaml.safe_dump(config, sort_keys=False), encoding="utf-8"
    )


def test_migration_is_idempotent_disables_only_conflicts_and_rolls_back(
    control_home: Path,
) -> None:
    canonical_routes = DEFAULT_CONFIG["kanban"]["routing"]["boards"]["trading-research"]["routes"]
    legacy_routes = [
        {
            "name": f"legacy-{route['lane']}",
            "platform": "telegram",
            "profile": route["profile"],
            "chat_id": "-1004472917262",
            "thread_id": route["thread_id"],
        }
        for route in canonical_routes
    ]
    legacy_routes.extend(
        [
            {
                "name": "trading-general",
                "platform": "telegram",
                "profile": "orchestrator",
                "chat_id": "-1004472917262",
                "thread_id": "1",
            },
            {
                "name": "other-board",
                "platform": "telegram",
                "profile": "default",
                "chat_id": "other-chat",
                "thread_id": canonical_routes[0]["thread_id"],
            },
            {
                "name": "slack-route",
                "platform": "slack",
                "profile": "default",
                "chat_id": "-1004472917262",
                "thread_id": canonical_routes[0]["thread_id"],
            },
        ]
    )
    initial_doc = {
        "display": {"compact": True},
        "gateway": {"profile_routes": legacy_routes},
        "trading_research": {
            "topic_by_role": {"researcher": "11", "tester": "16"},
            "audit_retention": True,
        },
    }
    initial_config = yaml.safe_dump(initial_doc, sort_keys=False).encode("utf-8")
    (control_home / "config.yaml").write_bytes(initial_config)
    original_jobs = _seed_legacy_jobs()
    legacy_path = control_home / ops.LEGACY_STATE_RELATIVE
    legacy_path.parent.mkdir(parents=True)
    legacy_path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "loop_id": "legacy-loop",
                "goal": "audit annotation",
                "status": "researching",
                "iteration": 999,
                "consecutive_failures": 55,
            }
        ),
        encoding="utf-8",
    )

    manifest = ops.migrate_installation(home=control_home)
    assert manifest["verification"]["ok"] is True
    raw_config = read_raw_config()
    config = raw_config["trading_control_plane"]
    assert {key: config[key] for key in ops.CONTROL_FLAGS} == ops.CONTROL_FLAGS
    assert config["recovery"]["apply"] is True
    assert config["routing_policy"] == "kanban.routing.boards.trading-research"
    board_override = raw_config["kanban"]["routing"]["boards"]["trading-research"]
    assert board_override == {"enabled": True, "chat_id": "-1004472917262"}
    remaining_routes = raw_config["gateway"]["profile_routes"]
    assert {route["name"] for route in remaining_routes} == {
        "trading-general",
        "other-board",
        "slack-route",
    }
    assert raw_config["trading_research"] == {"audit_retention": True}

    migrated_jobs = _jobs().load_jobs()
    by_id = {job["id"]: job for job in migrated_jobs}
    assert by_id[ops.REPLACED_JOB_ID]["name"] == ops.CONTROL_JOB_NAME
    assert by_id[ops.REPLACED_JOB_ID]["enabled"] is True
    assert by_id[ops.REPLACED_JOB_ID]["no_agent"] is True
    assert by_id[ops.REPLACED_JOB_ID]["script"] == ops.SCRIPT_FILENAME
    assert by_id[ops.LEGACY_PULSE_JOB_ID]["enabled"] is False
    assert by_id[ops.LEGACY_WATCHDOG_JOB_ID]["enabled"] is False
    assert by_id[ops.LEGACY_EXPERIMENT_JOB_ID]["enabled"] is False
    assert next(job for job in migrated_jobs if job["name"] == ops.RESEARCH_JOB_NAME)["enabled"] is False
    assert next(job for job in migrated_jobs if job["name"] == "Market data watchdog")["enabled"] is True
    assert sum(
        1
        for job in migrated_jobs
        if job.get("enabled", True) and job.get("name") == ops.CONTROL_JOB_NAME
    ) == 1

    projection_path = control_home / ops.PROJECTION_RELATIVE
    projection = json.loads(projection_path.read_text(encoding="utf-8"))
    assert projection["source_of_truth"] == "kanban"
    assert projection["migration"]["legacy_annotations"] == {
        "loop_id": "legacy-loop",
        "goal": "audit annotation",
    }
    assert projection["migration"]["operational_state_imported"] is False
    assert "iteration" not in projection["migration"]["legacy_annotations"]
    assert legacy_path.exists(), "the historical audit source must never be deleted"

    stable_paths = [
        control_home / "config.yaml",
        control_home / "cron" / "jobs.json",
        ops.installed_script_path(control_home),
        projection_path,
    ]
    stable_bytes = {path: path.read_bytes() for path in stable_paths}
    second = ops.migrate_installation(home=control_home)
    assert second["verification"]["ok"] is True
    assert all(path.read_bytes() == value for path, value in stable_bytes.items())

    stopped = ops.stop_control_plane()
    assert stopped["ok"] is True
    started = ops.start_control_plane()
    assert started["ok"] is True
    assert ops.verify_installation(home=control_home)["ok"] is True

    rollback = ops.rollback_installation(home=control_home)
    assert rollback["ok"] is True
    assert (control_home / "config.yaml").read_bytes() == initial_config
    assert _jobs().load_jobs() == original_jobs
    assert not ops.installed_script_path(control_home).exists()
    assert not projection_path.exists()
    assert legacy_path.exists()


def test_migration_rejects_string_safety_boolean_before_mutation(
    control_home: Path,
) -> None:
    config_path = control_home / "config.yaml"
    original = b"trading_control_plane:\n  recovery:\n    apply: 'false'\n"
    config_path.write_bytes(original)
    jobs_before = _seed_legacy_jobs()

    with pytest.raises(ValueError, match="recovery.apply must be true or false"):
        ops.migrate_installation(home=control_home)

    assert config_path.read_bytes() == original
    assert _jobs().load_jobs() == jobs_before
    assert not ops.migration_dir(control_home).exists()


def test_failed_first_migration_restores_absent_config_and_script(
    control_home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        ops,
        "_prepare_cron",
        lambda _schedule: (_ for _ in ()).throw(RuntimeError("synthetic cron failure")),
    )
    with pytest.raises(RuntimeError, match="synthetic cron failure"):
        ops.migrate_installation(home=control_home)
    assert not (control_home / "config.yaml").exists()
    assert not ops.installed_script_path(control_home).exists()
    assert _jobs().load_jobs() == []


def test_migration_builds_kanban_projection_before_enabling_cron(
    control_home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    order: list[str] = []

    def fake_prepare(_schedule: str):
        order.append("prepare")
        return "control-job", []

    def fake_projection(_home: Path) -> dict:
        order.append("projection")
        return {"source_of_truth": "kanban"}

    def fake_activate(_target_id: str, _schedule: str):
        assert order == ["prepare", "projection", "verify-pre"]
        order.append("activate")
        return {"id": "control-job"}

    def fake_verify(**_kwargs):
        order.append("verify-final" if "activate" in order else "verify-pre")
        return {"ok": True, "failures": []}

    monkeypatch.setattr(ops, "_prepare_cron", fake_prepare)
    monkeypatch.setattr(ops, "_migrate_projection", fake_projection)
    monkeypatch.setattr(ops, "_activate_cron", fake_activate)
    monkeypatch.setattr(ops, "verify_installation", fake_verify)
    ops.migrate_installation(home=control_home)
    assert order == [
        "prepare", "projection", "verify-pre", "activate", "verify-final"
    ]


def test_real_legacy_watchdog_signature_does_not_match_data_collector() -> None:
    real_watchdog = {
        "id": ops.LEGACY_WATCHDOG_JOB_ID,
        "name": "Hermes orchestrator watchdog",
        "script": "trading_watchdog.py",
        "prompt": "Watchdog trading deterministe board Kanban trading-research",
    }
    collector = {
        "id": "collector-1",
        "name": "Market data watchdog",
        "script": "collect_market_data.py",
        "prompt": "Collect Spot Futures Orderbook into Parquet",
    }
    assert ops._is_legacy_watchdog(real_watchdog) is True
    assert ops._is_legacy_watchdog(collector) is False


def test_e2e_dry_run_uses_twelve_tasks_and_no_network(control_home: Path) -> None:
    result = ops.e2e_dry_run()
    assert result["ok"] is True
    assert result["desk_tasks"] == 12
    assert result["fake_deliveries"] == 12
    assert result["network_connections"] == 0
    assert result["INBOUND_ROUTING"] == "PASS"
    assert result["OUTBOUND_ROUTING"] == "PASS"
    assert result["EVENT_IDENTITY"] == "PASS"
    assert result["QG_SUMMARY_ONLY"] == "PASS"
    assert result["MASSA_TO_TRADING_LEAK"] == "PASS"
    assert result["DEDUP_AND_LOOP"] == "PASS"


def test_pulse_lock_refuses_a_second_process_slot(control_home: Path) -> None:
    lock_path = control_home / "run" / "pulse.lock"
    with ops.pulse_lock(lock_path):
        with pytest.raises(ops.PulseAlreadyRunning):
            with ops.pulse_lock(lock_path):
                pytest.fail("nested lock unexpectedly acquired")


def test_migration_refuses_while_pulse_or_other_migration_owns_lock(
    control_home: Path,
) -> None:
    lock_path = control_home / "run" / "trading-control-plane.pulse.lock"
    jobs_before = _jobs().load_jobs()
    with ops.pulse_lock(lock_path):
        with pytest.raises(ops.PulseAlreadyRunning):
            ops.migrate_installation(home=control_home)
    assert _jobs().load_jobs() == jobs_before
    assert not (control_home / "config.yaml").exists()


def test_migration_holds_native_cron_lock_against_concurrent_writer(
    control_home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    worker_done = threading.Event()
    worker: list[threading.Thread] = []

    def concurrent_write() -> None:
        _seed_job(name="concurrent unrelated collector", script="collector.py")
        worker_done.set()

    def fake_locked(**_kwargs):
        thread = threading.Thread(target=concurrent_write)
        worker.append(thread)
        thread.start()
        time.sleep(0.2)
        assert not worker_done.is_set(), "concurrent cron writer bypassed native lock"
        return {"ok": True}

    monkeypatch.setattr(ops, "_migrate_installation_locked", fake_locked)
    assert ops.migrate_installation(home=control_home)["ok"] is True
    worker[0].join(timeout=5)
    assert worker_done.is_set()
    assert any(job["name"] == "concurrent unrelated collector" for job in _jobs().load_jobs())


def test_rollback_prevalidates_all_digests_before_live_mutation(
    control_home: Path,
) -> None:
    _write_minimal_routing_config(control_home)
    _seed_legacy_jobs()
    ops.migrate_installation(home=control_home)
    live_paths = [
        control_home / "config.yaml",
        control_home / "cron" / "jobs.json",
        ops.installed_script_path(control_home),
        control_home / ops.PROJECTION_RELATIVE,
    ]
    before = {path: path.read_bytes() for path in live_paths}
    backup = ops.migration_dir(control_home) / "config.before.yaml"
    backup.write_bytes(backup.read_bytes() + b"\ncorrupt")

    with pytest.raises(ValueError, match="digest mismatch"):
        ops.rollback_installation(home=control_home)
    assert all(path.read_bytes() == contents for path, contents in before.items())


def test_pulse_fails_closed_before_opening_board_when_flags_are_unsafe(
    control_home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        ops,
        "_load_effective_config",
        lambda: {
            "trading_control_plane": {
                "control_plane_enabled": True,
                "research_generation_enabled": True,
                "live_trading_enabled": False,
                "paper_trading_enabled": False,
            }
        },
    )
    with pytest.raises(RuntimeError, match="pulse refused"):
        ops.run_pulse(home=control_home)
    assert not (control_home / "kanban").exists()


def test_pulse_fails_closed_when_recovery_mutations_are_disabled(
    control_home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        ops,
        "_load_effective_config",
        lambda: {
            "trading_control_plane": {
                **ops.CONTROL_FLAGS,
                "recovery": {"apply": False},
            }
        },
    )
    with pytest.raises(RuntimeError, match="pulse refused"):
        ops.run_pulse(home=control_home)
    assert not (control_home / "kanban").exists()


def test_control_plane_config_validation_rejects_negative_bounds_and_empty_lanes() -> None:
    from hermes_cli.config import validate_config_structure

    issues = validate_config_structure(
        {
            "trading_control_plane": {
                "recovery": {"retry_budget": -1, "apply": "yes"},
                "lanes": [],
            }
        }
    )
    messages = "\n".join(issue.message for issue in issues)
    assert "retry_budget" in messages
    assert "recovery.apply" in messages
    assert "non-empty list" in messages


def test_start_fails_closed_when_installation_is_not_verified(control_home: Path) -> None:
    _seed_job(name=ops.CONTROL_JOB_NAME, script=ops.SCRIPT_FILENAME)
    _seed_job(name=ops.CONTROL_JOB_NAME, script=ops.SCRIPT_FILENAME)
    stopped = ops.stop_control_plane()
    assert stopped["ok"] is True
    assert not any(job.get("enabled", True) for job in ops._control_jobs())

    started = ops.start_control_plane()
    assert started["ok"] is False
    assert not any(job.get("enabled", True) for job in ops._control_jobs())
