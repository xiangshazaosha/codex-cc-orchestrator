"""Pinned verification snapshot and tool-boundary tests (no live provider)."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

import pytest

from codex_claude_agent_mcp import verification as V
from codex_claude_agent_mcp.claude_runner import FakeClaudeRunner, RealClaudeRunner
from codex_claude_agent_mcp.config import Config
from codex_claude_agent_mcp.errors import MCPError, VERIFICATION_INTEGRITY, VERIFICATION_UNSUPPORTED
from codex_claude_agent_mcp.models import JobSpec, VerificationCommand, VerificationSpec
from codex_claude_agent_mcp.server import _review_task_core, _run_job_core


def _spec(**overrides) -> VerificationSpec:
    data = {
        "mode": "tool",
        "commands": [VerificationCommand(label="smoke", argv=[sys.executable, "-c", "print('ok')"])],
        "writable_paths": ["tests/**"],
    }
    data.update(overrides)
    return VerificationSpec(**data)


def _source(tmp_path: Path) -> Path:
    root = tmp_path / "source"
    (root / "src").mkdir(parents=True)
    (root / "tests").mkdir()
    (root / "src" / "impl.py").write_text("VALUE = 1\n", encoding="utf-8")
    (root / "tests" / "test_impl.py").write_text("def test_ok():\n    assert True\n", encoding="utf-8")
    (root / ".env").write_text("SECRET=production\n", encoding="utf-8")
    return root


def _config(tmp_path: Path) -> Config:
    return Config(
        max_concurrency=1, default_task_timeout_sec=60, max_task_timeout_sec=120,
        db_path=tmp_path / "state.db", cli_path=None, allowed_roots=[],
        allowed_models=[], allow_any_cwd=True, verification_dir=tmp_path / "verification",
    )


def test_snapshot_copy_manifest_and_sensitive_exclusion(tmp_path):
    source = _source(tmp_path)
    env = V.prepare_verification(source, "job", "review", _spec(), _config(tmp_path))
    assert env.workspace.is_dir() and env.workspace != source
    assert (env.workspace / "src" / "impl.py").read_text(encoding="utf-8") == "VALUE = 1\n"
    assert not (env.workspace / ".env").exists()
    assert env.snapshot_sha256 and env.enforcement == "sdk_tool_policy"
    assert (env.evidence_dir / "manifest.json").is_file()
    info = asyncio.run(env.finalize())
    assert info["official_unchanged"] is True
    assert info["implementation_unchanged"] is True


def test_approved_command_runs_without_shell_and_evidence_is_local(tmp_path):
    source = _source(tmp_path)
    env = V.prepare_verification(source, "job", "review", _spec(), _config(tmp_path))
    result = asyncio.run(env.run_command(0, "smoke"))
    assert result["exit_code"] == 0
    assert result["stdout"].strip() == "ok"
    assert Path(result["evidence_path"]).is_file()
    assert env.runs == 1
    with pytest.raises(MCPError):
        asyncio.run(env.run_command(99))


def test_command_budget_is_bounded(tmp_path):
    source = _source(tmp_path)
    env = V.prepare_verification(source, "job", "review", _spec(max_runs=1), _config(tmp_path))
    asyncio.run(env.run_command(0))
    with pytest.raises(MCPError) as exc:
        asyncio.run(env.run_command(0))
    assert exc.value.code == "BUDGET_EXHAUSTED"


def test_pre_tool_hook_confines_reads_and_writes(tmp_path):
    source = _source(tmp_path)
    env = V.prepare_verification(source, "job", "review", _spec(), _config(tmp_path))
    hook = V.build_pre_tool_hook(env.workspace, ["tests/**"], 1)

    async def call(name, payload):
        return await hook({"tool_name": name, "tool_input": payload}, None, {})

    def decision(value):
        return value["hookSpecificOutput"]["permissionDecision"]

    assert decision(asyncio.run(call("Read", {"file_path": str(env.workspace / "src" / "impl.py")}))) == "allow"
    assert decision(asyncio.run(call("Read", {"file_path": str(source / "src" / "impl.py")}))) == "deny"
    assert decision(asyncio.run(call("Write", {"file_path": str(env.workspace / "tests" / "new_test.py")}))) == "allow"
    assert decision(asyncio.run(call("Edit", {"file_path": str(env.workspace / "src" / "impl.py")}))) == "deny"
    assert decision(asyncio.run(call("Bash", {"command": "echo x"}))) == "deny"
    assert decision(asyncio.run(call("mcp__verify__run", {"command_index": 0}))) == "allow"
    assert decision(asyncio.run(call("mcp__verify__run", {"command_index": 3}))) == "deny"
    assert decision(asyncio.run(call("StructuredOutput", {}))) == "allow"
    assert decision(asyncio.run(call("Read", {"file_path": str(env.workspace / ".." / ".." / ".env")}))) == "deny"


def test_integrity_fails_closed_for_implementation_or_official_changes(tmp_path):
    source = _source(tmp_path)
    env = V.prepare_verification(source, "job", "review", _spec(), _config(tmp_path))
    (env.workspace / "tests" / "test_impl.py").write_text("def test_changed():\n    assert True\n", encoding="utf-8")
    info = asyncio.run(env.finalize())
    assert info["implementation_unchanged"] is True  # declared test path
    assert env.integrity_error(info) is None

    (env.workspace / "src" / "impl.py").write_text("VALUE = 99\n", encoding="utf-8")
    info = asyncio.run(env.finalize())
    assert info["implementation_unchanged"] is False
    assert env.integrity_error(info).code == VERIFICATION_INTEGRITY

    env2 = V.prepare_verification(source, "job2", "review", _spec(), _config(tmp_path))
    (source / "src" / "impl.py").write_text("VALUE = 42\n", encoding="utf-8")
    info2 = asyncio.run(env2.finalize())
    assert info2["official_unchanged"] is False
    assert env2.integrity_error(info2).code == VERIFICATION_INTEGRITY


def test_strict_mode_fails_closed_without_os_isolation(tmp_path, monkeypatch):
    monkeypatch.setattr(V, "os_isolation_mechanism", lambda: (None, "no supported sandbox"))
    spec = _spec(mode="strict")
    with pytest.raises(MCPError) as exc:
        V.preflight_verification(spec)
    assert exc.value.code == VERIFICATION_UNSUPPORTED
    with pytest.raises(MCPError) as exc:
        V.prepare_verification(_source(tmp_path), "job", "review", spec, _config(tmp_path))
    assert exc.value.code == VERIFICATION_UNSUPPORTED


def test_review_options_enforce_tool_policy_and_no_bash(tmp_path):
    source = _source(tmp_path)
    env = V.prepare_verification(source, "job", "review", _spec(), _config(tmp_path))
    runner = RealClaudeRunner()
    options = runner._review_options(
        cwd=str(source), model=None, effort="high", job_id="job",
        session_id="00000000-0000-0000-0000-000000000001", verification=env,
    )
    assert Path(options.cwd) == env.workspace
    assert "Bash" in options.disallowed_tools
    assert "Bash" not in options.allowed_tools
    assert "mcp__verify__run" in options.allowed_tools
    assert options.hooks and "PreToolUse" in options.hooks
    assert options.mcp_servers and "verify" in options.mcp_servers
    assert options.effort == "high"
    assert str(env.workspace) in options.system_prompt["append"]
    assert "mcp__verify__run" in options.system_prompt["append"]


async def test_review_task_returns_verification_evidence_and_fails_on_integrity(tmp_path, config):
    source = _source(tmp_path)
    config.verification_dir = tmp_path / "verification"

    class SnapshotRunner(FakeClaudeRunner):
        async def review(self, **kwargs):
            env = kwargs["verification"]
            assert env is not None
            env.source_root.joinpath("src", "impl.py").write_text("VALUE = 2\n", encoding="utf-8")
            return await super().review(**kwargs)

    from codex_claude_agent_mcp.server import AppState
    app = await AppState.create(config=config, runner=SnapshotRunner())
    try:
        result = await _review_task_core(
            app, "v1", "task", ["c"], str(source), None, None, 30,
            None, None, _spec(),
        )
        assert result.status == "FAILED"
        assert result.review_completed is False
        assert result.error.code == VERIFICATION_INTEGRITY
        assert result.verification.status == "integrity_failed"
        job = await app.store.get_job("v1")
        assert job["status"] == "REVIEW_INCOMPLETE"
    finally:
        await app.close()


async def test_review_task_unsupported_strict_makes_no_reviewer_call(tmp_path, config, monkeypatch):
    source = _source(tmp_path)
    monkeypatch.setattr(V, "os_isolation_mechanism", lambda: (None, "no supported sandbox"))
    runner = FakeClaudeRunner()
    from codex_claude_agent_mcp.server import AppState
    app = await AppState.create(config=config, runner=runner)
    try:
        result = await _review_task_core(
            app, "v2", "task", ["c"], str(source), None, None, 30,
            None, None, _spec(mode="strict"),
        )
        assert result.status == "FAILED"
        assert result.error.code == VERIFICATION_UNSUPPORTED
        assert result.verification.status == "unsupported"
        assert runner.calls == []
        assert await app.store.get_job("v2") is None
    finally:
        await app.close()


async def test_run_job_review_uses_verification_snapshot(tmp_path, config):
    source = _source(tmp_path)
    config.verification_dir = tmp_path / "verification"
    runner = FakeClaudeRunner()
    from codex_claude_agent_mcp.server import AppState
    app = await AppState.create(config=config, runner=runner)
    try:
        result = await _run_job_core(
            app,
            JobSpec(job_id="v4", task="t", cwd=str(source), acceptance=["c"],
                    review=True, verification=_spec()),
        )
        assert result.status == "COMPLETED"
        assert result.review.verification.status == "prepared"
        assert result.review.verification.enforcement == "sdk_tool_policy"
        assert result.review.verification.official_unchanged is True
        assert result.review.verification.implementation_unchanged is True
        review_call = next(c for c in runner.calls if c[0] == "review")
        assert review_call[1]["verification"] is not None
    finally:
        await app.close()


async def test_run_job_preflight_blocks_strict_verification_before_execution(tmp_path, config, monkeypatch):
    source = _source(tmp_path)
    monkeypatch.setattr(V, "os_isolation_mechanism", lambda: (None, "no supported sandbox"))
    runner = FakeClaudeRunner()
    from codex_claude_agent_mcp.server import AppState
    app = await AppState.create(config=config, runner=runner)
    try:
        result = await _run_job_core(
            app,
            JobSpec(job_id="v3", task="t", cwd=str(source), acceptance=["c"],
                    review=True, verification=_spec(mode="strict")),
        )
        assert result.execution.error.code == VERIFICATION_UNSUPPORTED
        assert runner.calls == []
        assert await app.store.get_job("v3") is None
    finally:
        await app.close()
