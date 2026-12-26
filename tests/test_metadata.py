"""Model/effort passthrough and requested/reported metadata (no provider probe)."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from codex_claude_agent_mcp.claude_runner import FakeClaudeRunner, RealClaudeRunner, _reported_metadata
from codex_claude_agent_mcp.models import JobSpec
from codex_claude_agent_mcp.server import (
    _continue_task_core,
    _execute_task_core,
    _review_task_core,
    _run_job_core,
)


async def test_execute_and_review_effort_are_passed_without_escalation(app, isolated_cwd):
    runner = FakeClaudeRunner()
    app.runner = runner
    er = await _execute_task_core(
        app, "meta-1", "t", isolated_cwd, ["c"], "model-a", "low", 30,
    )
    rv = await _review_task_core(
        app, "meta-1", "t", ["c"], isolated_cwd, er.summary, "model-b", 30,
        None, "high",
    )
    cr = await _continue_task_core(
        app, "meta-1", er.execution_session_id, "fix", isolated_cwd,
        "model-a", "low", 30,
    )
    assert er.requested_model == "model-a" and er.requested_effort == "low"
    assert rv.requested_model == "model-b" and rv.requested_effort == "high"
    assert cr.requested_model == "model-a" and cr.requested_effort == "low"
    assert [c[1]["model"] for c in runner.calls if c[0] == "execute"] == ["model-a"]
    assert [c[1]["effort"] for c in runner.calls if c[0] == "execute"] == ["low"]
    assert [c[1]["model"] for c in runner.calls if c[0] == "review"] == ["model-b"]
    assert [c[1]["effort"] for c in runner.calls if c[0] == "review"] == ["high"]
    # No model/effort was invented when the caller omitted them.
    job = await app.store.get_job("meta-1")
    assert job["execution_meta"]["requested_model"] == "model-a"
    assert job["review_meta"]["requested_effort"] == "high"


async def test_run_job_review_inherits_execution_model_unless_overridden(app, isolated_cwd):
    runner = FakeClaudeRunner()
    app.runner = runner
    result = await _run_job_core(
        app,
        JobSpec(job_id="meta-2", task="t", cwd=isolated_cwd, acceptance=["c"],
                review=True, model="inherit-me", effort="medium"),
    )
    assert result.status == "COMPLETED"
    review_call = next(c for c in runner.calls if c[0] == "review")
    assert review_call[1]["model"] == "inherit-me"
    assert review_call[1]["effort"] == "medium"

    runner.calls.clear()
    result = await _run_job_core(
        app,
        JobSpec(job_id="meta-3", task="t", cwd=isolated_cwd, acceptance=["c"],
                review=True, model="exec-model", effort="low",
                review_model="review-model", review_effort="max"),
    )
    assert result.status == "COMPLETED"
    review_call = next(c for c in runner.calls if c[0] == "review")
    assert review_call[1]["model"] == "review-model"
    assert review_call[1]["effort"] == "max"


async def test_invalid_review_effort_is_rejected_before_any_call(app, isolated_cwd):
    runner = FakeClaudeRunner()
    app.runner = runner
    await _execute_task_core(app, "meta-4", "t", isolated_cwd, ["c"], None, None, 30)
    res = await _review_task_core(
        app, "meta-4", "t", ["c"], isolated_cwd, None, None, 30, None, "extreme",
    )
    assert res.error.code == "INVALID_ARGUMENT"
    assert not [c for c in runner.calls if c[0] == "review"]


def test_reported_metadata_uses_only_sdk_fields_or_unknown():
    assert _reported_metadata(None) == (None, None)
    msg = SimpleNamespace(model_usage={
        "provider-model-id": {"provider": "gateway", "inputTokens": 1},
    })
    assert _reported_metadata(msg) == ("provider-model-id", "gateway")
    # Missing provider is unknown, not inferred from the model alias.
    msg = SimpleNamespace(model_usage={"alias-only": {"inputTokens": 1}})
    assert _reported_metadata(msg) == ("alias-only", None)
    assert _reported_metadata(SimpleNamespace()) == (None, None)


async def test_run_query_activity_events_are_compact(monkeypatch):
    import claude_agent_sdk
    from claude_agent_sdk import AssistantMessage, ResultMessage, SystemMessage, TextBlock, ToolUseBlock

    sid = "00000000-0000-0000-0000-000000000001"

    async def stream(*, prompt, options):
        yield SystemMessage(subtype="init", data={"session_id": sid})
        yield AssistantMessage(
            content=[
                ToolUseBlock(id="t1", name="Grep", input={"pattern": "secret-tool-input"}),
                TextBlock("private model reasoning"),
            ],
            model="reported-model", session_id=sid,
        )
        yield ResultMessage(
            subtype="success", duration_ms=1, duration_api_ms=1, is_error=False,
            num_turns=1, session_id=sid,
        )

    monkeypatch.setattr(claude_agent_sdk, "query", stream)
    events = []

    async def collect(event):
        events.append(event)

    runner = RealClaudeRunner()
    await runner._run_query(
        "p", options=None, timeout_sec=5, on_event=collect,
        expected_session_id=sid, stage="execution",
    )
    assert [event["phase"] for event in events] == ["starting", "tool", "finishing"]
    assert events[1]["last_tool"] == "Grep"
    assert events[0]["session_confirmed"] is True
    rendered = repr(events)
    assert "secret-tool-input" not in rendered
    assert "private model reasoning" not in rendered


async def test_real_runner_reports_sdk_metadata_without_identity_call(monkeypatch, tmp_path):
    runner = RealClaudeRunner()

    async def fake_run_query(prompt, options, timeout_sec, on_session_id=None, **kwargs):
        msg = SimpleNamespace(
            session_id=kwargs["expected_session_id"], is_error=False,
            structured_output={"status": "COMPLETED", "summary": "s",
                               "files_changed": [], "validation": []},
            result=None, usage=None, num_turns=1, duration_ms=1, duration_api_ms=1,
            model_usage={"reported-model": {"provider": "firstParty"}},
        )
        return msg, "", kwargs["expected_session_id"], None

    monkeypatch.setattr(runner, "_run_query", fake_run_query)
    result = await runner.execute(
        task="t", cwd=str(tmp_path), acceptance=[], model="requested-model",
        effort="high", timeout_sec=5,
    )
    assert result.requested_model == "requested-model"
    assert result.requested_effort == "high"
    assert result.reported_model == "reported-model"
    assert result.reported_provider == "firstParty"
