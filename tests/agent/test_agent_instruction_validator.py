"""Behavior tests for the scoped AGENTS budget validator."""

from scripts.validate_agent_instructions import (
    hermes_budget_error,
    hermes_chain_measurement,
)


def test_validator_uses_production_chain_and_reports_target_overflow(tmp_path):
    (tmp_path / ".git").mkdir()
    (tmp_path / "AGENTS.md").write_text("Root rules", encoding="utf-8")
    nested = tmp_path / "package" / "src"
    nested.mkdir(parents=True)
    scoped = tmp_path / "package" / "AGENTS.md"
    scoped.write_text("Scoped rules", encoding="utf-8")

    total, sources = hermes_chain_measurement(nested)

    assert sources == [tmp_path / "AGENTS.md", scoped]
    assert total > len("Root rules") + len("Scoped rules")
    assert hermes_budget_error(tmp_path, nested, total + 100, total) is None

    error = hermes_budget_error(tmp_path, nested, total + 100, total - 1)
    assert error is not None
    assert "workdir=package/src" in error
    assert "AGENTS.md -> package/AGENTS.md" in error
    assert f"total={total}" in error
    assert f"runtime_limit={total + 100}" in error
    assert f"target_limit={total - 1}" in error
    assert "target_headroom=-1" in error
