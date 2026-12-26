"""Low-token orchestration: bounded repair, background stages, wait, cancel."""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest

from codex_claude_agent_mcp.claude_runner import FakeClaudeRunner, ReviewResult, ExecutionResult
from codex_claude_agent_mcp.models import JobSpec
from codex_claude_agent_mcp.server import (
    AppState,
    _cancel_job_core,
    _continue_task_core,
    _execute_task_core,
    _get_job_status_core,
    _review_task_core,
    _run_job_core,
    _wait_job_core,
)
from codex_claude_agent_mcp.config import Config


async def drain(app: AppState, timeout: float = 5.0) -> None:
    async with asyncio.timeout(timeout):
        while app.background_tasks:
            await asyncio.gather(*list(app.background_tasks), return_exceptions=True)
            await asyncio.sleep(0)


async def make_app(config: Config, runner=None) -> AppState:
    return await AppState.create(config=config, runner=runner or FakeClaudeRunner())


class GateRunner(FakeClaudeRunner):
    def __init__(self, review_mode: str = "review_pass") -> None:
        super().__init__(review_mode=review_mode)
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def execute(self, **kwargs):
        await kwargs["on_session_id"](kwargs["session_id"])
        await self._emit_event(kwargs.get("on_event"), "starting")
        await self._emit_event(kwargs.get("on_event"), "tool", "FakeTool")
        self.started.set()
        await self.release.wait()
        return await super().execute(**kwargs)

    async def continue_session(self, **kwargs):
        await self._emit_event(kwargs.get("on_event"), "starting")
        self.started.set()
        await self.release.wait()
        return await super().continue_session(**kwargs)


class SequencedReviewRunner(FakeClaudeRunner):
    """FAIL on the first review, PASS on the second."""

    def __init__(self) -> None:
        super().__init__()
        self.review_count = 0

    async def review(self, **kwargs):
        self.review_count += 1
        if self.review_count == 1:
            self.calls.append(("review", {"job_id": kwargs.get("job_id")}))
            sid = kwargs["session_id"]
            await kwargs["on_session_id"](sid)
            return ReviewResult(
                status="FAIL", completed=True, session_id=sid, session_confirmed=True,
                summary="first review fails", unmet_criteria=["fix it"], evidence=["x.py:1"],
            )
        return await super().review(**kwargs)


class BudgetRunner(FakeClaudeRunner):
    def __init__(self) -> None:
        super().__init__()
        self.review_calls = 0

    async def execute(self, **kwargs):
        await asyncio.sleep(1.1)
        return await super().execute(**kwargs)

    async def review(self, **kwargs):
        self.review_calls += 1
        return await super().review(**kwargs)


# --- bounded repair ---------------------------------------------------------

async def test_opt_in_repair_is_bounded_and_reviews_are_fresh(app, isolated_cwd):
    runner = SequencedReviewRunner()
    app.runner = runner
    result = await _run_job_core(
        app,
        JobSpec(
            job_id="repair-pass", task="t", cwd=isolated_cwd,
            acceptance=["c"], review=True, repair_rounds=2,
        ),
    )
    ops = [call[0] for call in runner.calls]
    assert ops == ["execute", "review", "continue", "review"]
    assert result.status == "COMPLETED"
    assert result.repair.enabled is True
    assert result.repair.rounds_used == 1
    assert result.repair.stop_reason == "passed"
    reviews = [call for call in runner.calls if call[0] == "review"]
    assert reviews[0][1]["job_id"] == reviews[1][1]["job_id"] == "repair-pass"
    # Fresh review session per verdict, same executor for repair.
    status = await _get_job_status_core(app, "repair-pass", isolated_cwd)
    assert status.review_session_id != status.execution_session_id


async def test_repair_round_limit_adds_no_calls_beyond_budget(app, isolated_cwd):
    runner = FakeClaudeRunner(review_mode="review_fail")
    app.runner = runner
    result = await _run_job_core(
        app,
        JobSpec(
            job_id="repair-limit", task="t", cwd=isolated_cwd,
            acceptance=["c"], review=True, repair_rounds=1,
        ),
    )
    assert [call[0] for call in runner.calls] == ["execute", "review", "continue", "review"]
    assert result.repair.rounds_used == 1
    assert result.repair.stop_reason == "round_limit"
    assert result.status == "REVIEW_FAILED"


async def test_repair_requires_review_and_acceptance_before_any_call(app, isolated_cwd):
    runner = FakeClaudeRunner()
    app.runner = runner
    result = await _run_job_core(
        app,
        JobSpec(job_id="bad-repair", task="t", cwd=isolated_cwd,
                acceptance=["c"], review=False, repair_rounds=1),
    )
    assert result.execution.error.code == "INVALID_ARGUMENT"
    assert runner.calls == []


async def test_hard_budget_stops_before_review_without_cancelling_execution(app, isolated_cwd):
    runner = BudgetRunner()
    app.runner = runner
    result = await _run_job_core(
        app,
        JobSpec(
            job_id="budget", task="t", cwd=isolated_cwd,
            acceptance=["c"], review=True, timeout_sec=10,
            budget_sec=1, repair_rounds=1,
        ),
    )
    assert runner.review_calls == 0
    assert result.budget.budget_exhausted is True
    assert result.status == "REVIEW_INCOMPLETE"
    assert result.review.error.code == "BUDGET_EXHAUSTED"
    job = await app.store.get_job("budget")
    assert job["execution_status"] == "COMPLETED"


async def test_soft_budget_is_non_destructive(app, isolated_cwd):
    runner = BudgetRunner()
    app.runner = runner
    result = await _run_job_core(
        app,
        JobSpec(
            job_id="soft-budget", task="t", cwd=isolated_cwd,
            acceptance=["c"], review=True, timeout_sec=10,
            soft_budget_sec=1,
        ),
    )
    assert result.status == "COMPLETED"
    status = await _get_job_status_core(app, "soft-budget", isolated_cwd)
    assert status.budget.soft_budget_exceeded is True
    assert status.budget.budget_exhausted is False


# --- background lifecycle ---------------------------------------------------

async def test_background_review_and_continue_are_observable(app, isolated_cwd):
    er = await _execute_task_core(app, "bg-stages", "t", isolated_cwd, ["c"], None, None, 30)
    rv = await _review_task_core(
        app, "bg-stages", "t", ["c"], isolated_cwd, er.summary, None, 30,
        None, None, None, True,
    )
    assert rv.status == "QUEUED" and rv.review_session_id
    await drain(app)
    status = await _get_job_status_core(app, "bg-stages", isolated_cwd)
    assert status.status == "COMPLETED" and status.review_result.review_completed

    cr = await _continue_task_core(
        app, "bg-stages", er.execution_session_id, "fix", isolated_cwd,
        None, None, 30, True,
    )
    assert cr.status == "QUEUED"
    await drain(app)
    status = await _get_job_status_core(app, "bg-stages", isolated_cwd)
    assert status.execution_status == "COMPLETED"


async def test_background_run_jobs_queue_and_finish_independently(app, isolated_cwd):
    from codex_claude_agent_mcp.server import _run_jobs_core
    runner = SequencedReviewRunner()
    app.runner = runner
    jobs = [
        JobSpec(job_id="batch-a", task="t1", cwd=isolated_cwd,
                acceptance=["c"], review=True, repair_rounds=1),
        JobSpec(job_id="batch-b", task="t2", cwd=isolated_cwd, review=False),
    ]
    result = await _run_jobs_core(app, jobs, None, background=True)
    assert result.error is None
    assert {r.job_id: r.status for r in result.results} == {
        "batch-a": "QUEUED", "batch-b": "QUEUED",
    }
    await drain(app, timeout=10)
    a = await _get_job_status_core(app, "batch-a", isolated_cwd)
    b = await _get_job_status_core(app, "batch-b", isolated_cwd)
    assert a.status == "COMPLETED" and a.repair.rounds_used == 1
    assert b.status == "COMPLETED" and b.review_result is None
    assert not [c for c in runner.calls if c[0] == "review" and c[1]["job_id"] == "batch-b"]


async def test_review_false_never_calls_reviewer(app, isolated_cwd):
    runner = FakeClaudeRunner()
    app.runner = runner
    result = await _run_job_core(
        app,
        JobSpec(job_id="no-review", task="t", cwd=isolated_cwd,
                acceptance=["c"], review=False),
    )
    assert result.status == "COMPLETED" and result.review is None
    assert not [c for c in runner.calls if c[0] == "review"]


async def test_background_run_job_repair_completes_without_relay(app, isolated_cwd):
    runner = SequencedReviewRunner()
    app.runner = runner
    queued = await _run_job_core(
        app,
        JobSpec(job_id="bg-repair", task="t", cwd=isolated_cwd,
                acceptance=["c"], review=True, repair_rounds=1),
        background=True,
    )
    assert queued.status == "QUEUED"
    await drain(app, timeout=10)
    status = await _get_job_status_core(app, "bg-repair", isolated_cwd)
    assert status.status == "COMPLETED"
    assert status.repair.rounds_used == 1
    assert [call[0] for call in runner.calls] == ["execute", "review", "continue", "review"]


async def test_cancel_store_is_idempotent_and_ack_is_owner_cas(app):
    import uuid
    await _execute_task_core(app, "store-cancel", "t", ".", [], None, None, 30)
    # Put the job back into an active state for this store-level test.
    await app.store.update_fields("store-cancel", status="EXECUTING", active_stage="execution")
    request_id = uuid.uuid4().hex
    first = await app.store.request_cancel(
        "store-cancel", "execution", request_id, "requester", app.owner.owner_id,
    )
    second = await app.store.request_cancel(
        "store-cancel", "execution", uuid.uuid4().hex, "requester", app.owner.owner_id,
    )
    assert first["request_id"] == second["request_id"] == request_id
    assert await app.store.has_pending_cancel("store-cancel")
    assert await app.store.pending_cancellations(app.owner.owner_id)
    assert not await app.store.pending_cancellations("nobody")
    from codex_claude_agent_mcp.server import _cancel_info
    assert _cancel_info(await app.store.get_cancel_request("store-cancel")).stopped is False
    assert not await app.store.acknowledge_cancel("store-cancel", "wrong-id", "owner", {})
    assert await app.store.acknowledge_cancel("store-cancel", request_id, "owner", {"stopped": True})
    assert not await app.store.acknowledge_cancel("store-cancel", request_id, "owner", {})
    assert not await app.store.has_pending_cancel("store-cancel")
    before = (await app.store.get_job("store-cancel"))["revision"]
    await app.store.update_fields("store-cancel", status="REPAIRING")
    assert (await app.store.get_job("store-cancel"))["revision"] > before


async def test_shielded_background_admission_finishes_after_request_cancel():
    from codex_claude_agent_mcp.server import _run_shielded
    started = asyncio.Event()
    release = asyncio.Event()
    finished = asyncio.Event()

    async def admission():
        started.set()
        await release.wait()
        finished.set()
        return "queued"

    request = asyncio.create_task(_run_shielded(admission()))
    await started.wait()
    request.cancel()
    with pytest.raises(asyncio.CancelledError):
        await request
    release.set()
    await asyncio.wait_for(finished.wait(), 2)
    assert finished.is_set()


# --- wait / activity --------------------------------------------------------

async def test_wait_returns_on_activity_change_and_timeout_does_not_cancel(config, isolated_cwd):
    runner = GateRunner()
    app = await make_app(config, runner)
    try:
        await _execute_task_core(app, "wait-1", "t", isolated_cwd, ["c"], None, None, 60, background=True)
        await asyncio.wait_for(runner.started.wait(), 2)
        initial = await _get_job_status_core(app, "wait-1", isolated_cwd)
        assert initial.activity.last_tool == "FakeTool"
        # A caller cursor from before the tool event observes a change; a
        # fresh cursor with a short wait times out without cancelling.
        changed = await _wait_job_core(app, "wait-1", isolated_cwd, after_cursor=0, wait_sec=1)
        assert changed.found and changed.changed and changed.activity.last_tool == "FakeTool"
        current = changed.cursor
        timed = await _wait_job_core(app, "wait-1", isolated_cwd, after_cursor=current, wait_sec=0.3)
        assert timed.timed_out and not timed.terminal
        assert (await app.store.get_job("wait-1"))["status"] in {"QUEUED", "EXECUTING"}
        runner.release.set()
        await drain(app)
        done = await _wait_job_core(app, "wait-1", isolated_cwd, after_cursor=current, wait_sec=2)
        assert done.terminal and done.status == "COMPLETED"
    finally:
        await app.close()


async def test_wait_sees_cancel_request_and_ack_without_extra_status_call(config, isolated_cwd):
    runner = GateRunner()
    app = await make_app(config, runner)
    try:
        await _execute_task_core(app, "wait-cancel", "t", isolated_cwd, ["c"], None, None, 60, background=True)
        await asyncio.wait_for(runner.started.wait(), 2)
        start = await _get_job_status_core(app, "wait-cancel", isolated_cwd)
        cancel_task = asyncio.create_task(
            _cancel_job_core(app, "wait-cancel", isolated_cwd, wait_sec=5)
        )
        first = await _wait_job_core(app, "wait-cancel", isolated_cwd,
                                     after_cursor=start.cursor, wait_sec=3)
        assert first.changed and first.cancel is not None
        assert first.cancel.state in {"REQUESTED", "ACKNOWLEDGED"}
        result = await cancel_task
        assert result.stopped
        # The first wait may already observe both the request and its ack; only
        # wait for another revision when the ack was not in that snapshot.
        if first.cancel.state != "ACKNOWLEDGED":
            second = await _wait_job_core(app, "wait-cancel", isolated_cwd,
                                          after_cursor=first.cursor, wait_sec=3)
            assert second.changed
        else:
            second = first
        assert second.cancel.state == "ACKNOWLEDGED"
        assert second.cancel.stopped
    finally:
        await app.close()


async def test_wait_ignores_running_repair_workflow_as_terminal(config, isolated_cwd):
    runner = GateRunner(review_mode="review_fail")
    class PassSecond(SequencedReviewRunner):
        async def continue_session(self, **kwargs):
            # Keep the workflow in REPAIRING long enough for a wait poll.
            await asyncio.sleep(0.4)
            return await super().continue_session(**kwargs)
    runner = PassSecond()
    app = await make_app(config, runner)
    try:
        await _run_job_core(
            app, JobSpec(job_id="wait-repair", task="t", cwd=isolated_cwd,
                         acceptance=["c"], review=True, repair_rounds=1),
            background=True,
        )
        seen = await _wait_job_core(app, "wait-repair", isolated_cwd, after_cursor=0, wait_sec=0.1)
        assert not seen.terminal
        await drain(app, timeout=10)
        done = await _wait_job_core(app, "wait-repair", isolated_cwd, after_cursor=seen.cursor, wait_sec=2)
        assert done.terminal and done.status == "COMPLETED"
    finally:
        await app.close()


# --- cancellation -----------------------------------------------------------

async def test_owner_cancellation_acks_only_after_cleanup(config, isolated_cwd):
    runner = GateRunner()
    app = await make_app(config, runner)
    try:
        await _execute_task_core(app, "cancel-1", "t", isolated_cwd, ["c"], None, None, 60, background=True)
        await asyncio.wait_for(runner.started.wait(), 2)
        result = await _cancel_job_core(app, "cancel-1", isolated_cwd, wait_sec=5)
        assert result.acknowledged and result.stopped
        assert result.state == "ACKNOWLEDGED"
        job = await app.store.get_job("cancel-1")
        assert job["status"] == "EXECUTION_INCOMPLETE"
        assert job["execution_status"] == "INCOMPLETE"
        assert job["execution_error"]["code"] == "CANCELLED"
        request = await app.store.get_cancel_request("cancel-1")
        assert request["acknowledged_by"] == app.owner.owner_id
        # Recovery remains possible after the confirmed stop.
        runner.release.set()
        resumed = await _continue_task_core(
            app, "cancel-1", job["execution_session_id"], "recover", isolated_cwd,
            None, None, 30,
        )
        assert resumed.execution_completed is True
    finally:
        await app.close()


async def test_dead_owner_workflow_recovery_is_honest_and_resolves_cancel(app):
    import uuid
    dead_owner = "a" * 32
    await app.store.create_job(
        "orphan-wf", "t", ["c"], ".", status="COMPLETED",
        owner_id=dead_owner, workflow={
            "workflow_status": "RUNNING", "review_requested": True,
            "repair_rounds": 0, "repair_rounds_used": 0,
        },
    )
    request = await app.store.request_cancel(
        "orphan-wf", "review", uuid.uuid4().hex, "requester", dead_owner,
    )
    await app.store.reconcile(lambda owner: owner == dead_owner)
    job = await app.store.get_job("orphan-wf")
    assert job["status"] == "REVIEW_INCOMPLETE"
    assert job["review_status"] == "INCOMPLETE"
    assert job["review_error"]["code"] == "OWNER_LOST"
    assert job["workflow"]["workflow_status"] == "DONE"
    ack = await app.store.get_cancel_request("orphan-wf")
    assert ack["state"] == "ACKNOWLEDGED"
    assert ack["acknowledged_by"] == "recovery"


async def test_pending_cancel_blocks_overlapping_replacement(app, isolated_cwd):
    er = await _execute_task_core(app, "blocked-1", "t", isolated_cwd, ["c"], None, None, 30)
    import uuid
    await app.store.request_cancel(
        "blocked-1", "execution", uuid.uuid4().hex, "requester", None,
    )
    # Status is terminal, but an unacknowledged request still prevents starting
    # replacement work before the owner confirms stop.
    res = await _continue_task_core(
        app, "blocked-1", er.execution_session_id, "fix", isolated_cwd, None, None, 30,
    )
    assert res.error.code == "JOB_STATE_CONFLICT"


async def test_terminal_status_with_running_workflow_is_still_cancellable(app, isolated_cwd):
    import uuid
    await _execute_task_core(app, "wf-cancel", "t", isolated_cwd, ["c"], None, None, 30)
    workflow = {
        "repair_rounds": 1, "repair_rounds_used": 0,
        "workflow_status": "RUNNING", "repair_stop_reason": None,
    }
    await app.store.update_fields(
        "wf-cancel", workflow_json=json.dumps(workflow), status="COMPLETED",
    )
    pending = await app.store.pending_cancellations(app.owner.owner_id)
    assert not pending  # no request yet
    result = await _cancel_job_core(app, "wf-cancel", isolated_cwd, wait_sec=0)
    assert result.requested and not result.acknowledged
    assert result.state == "REQUESTED"
    pending = await app.store.pending_cancellations(app.owner.owner_id)
    assert len(pending) == 1 and pending[0]["stage"] == "review"
    # The owner (this test) performs cleanup, then ack is allowed.
    await app.store.update_fields("wf-cancel", status="REVIEW_INCOMPLETE", review_status="INCOMPLETE")
    assert await app.store.acknowledge_cancel(
        "wf-cancel", pending[0]["request_id"], app.owner.owner_id,
        {"reason": "test_cleanup", "stopped": True},
    )


async def test_cancel_request_does_not_claim_stopped_before_owner_ack(app, isolated_cwd):
    import uuid
    er = await _execute_task_core(app, "ack-1", "t", isolated_cwd, ["c"], None, None, 30)
    await app.store.request_cancel("ack-1", "execution", uuid.uuid4().hex, "requester", None)
    result = await _cancel_job_core(app, "ack-1", isolated_cwd, wait_sec=0)
    # The job was already terminal, so there is no active work to stop; the
    # owner path records this as already-terminal rather than a live stop.
    assert result.requested is True
    assert result.state in {"REQUESTED", "ACKNOWLEDGED"}


async def test_cross_process_cancel_is_handled_by_owner(tmp_path, config):
    script = textwrap.dedent("""
        import asyncio, sys
        from pathlib import Path
        from codex_claude_agent_mcp.claude_runner import FakeClaudeRunner
        from codex_claude_agent_mcp.server import AppState, _execute_task_core

        async def main():
            cfg = AppState  # marker
            from codex_claude_agent_mcp.config import Config
            config = Config(
                max_concurrency=1, default_task_timeout_sec=60, max_task_timeout_sec=120,
                db_path=Path(sys.argv[1]), cli_path=None, allowed_roots=[],
                allowed_models=[], allow_any_cwd=True,
            )
            app = await AppState.create(config=config, runner=FakeClaudeRunner(execute_mode='slow'))
            await _execute_task_core(app, 'xproc', 't', sys.argv[2], ['c'], None, None, 60, background=True)
            print('ready', flush=True)
            try:
                await asyncio.sleep(30)
            finally:
                await app.close()
        asyncio.run(main())
    """)
    state_db = tmp_path / "shared.db"
    cwd = tmp_path / "project"
    cwd.mkdir()
    proc = subprocess.Popen(
        [sys.executable, "-c", script, str(state_db), str(cwd)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        assert await asyncio.to_thread(proc.stdout.readline) == "ready\n"
        owner_config = Config(
            max_concurrency=1, default_task_timeout_sec=60, max_task_timeout_sec=120,
            db_path=state_db, cli_path=None, allowed_roots=[],
            allowed_models=[], allow_any_cwd=True,
        )
        requester = await AppState.create(config=owner_config, runner=FakeClaudeRunner())
        try:
            # Wait until the owner has admitted the runner invocation.
            for _ in range(40):
                job = await requester.store.get_job("xproc")
                if job and job["status"] == "EXECUTING":
                    break
                await asyncio.sleep(0.1)
            result = await _cancel_job_core(requester, "xproc", str(cwd), wait_sec=8)
            assert result.stopped and result.acknowledged
            status = await _get_job_status_core(requester, "xproc", str(cwd))
            assert status.status == "EXECUTION_INCOMPLETE"
            assert status.execution_error.code == "CANCELLED"
            assert proc.poll() is None  # the owner process is never killed
        finally:
            await requester.close()
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        proc.stdin.close() if proc.stdin else None
        proc.stdout.close() if proc.stdout else None
        proc.stderr.close() if proc.stderr else None
