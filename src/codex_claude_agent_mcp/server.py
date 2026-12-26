"""Claude-Agent MCP STDIO server (spec §11).

Tools:
    ping           - liveness / protocol sanity check + runtime metadata
    execute_task   - run a scoped task via Claude, capture session_id (no auto review)
    review_task    - fresh read-only Claude session judges PASS/FAIL
    continue_task  - resume an execution session with feedback
    run_job        - execute (+ optional review) as one deterministic flow
    run_jobs       - batch of independently-scoped jobs, bounded concurrency
    get_job_status - persisted job state for post-timeout recovery

Core logic lives in ``_execute_task`` / ``_review_task`` / ... so tests can call
them directly with an injected :class:`AppState` (FakeClaudeRunner, temp DB).
The ``@mcp.tool`` wrappers are thin and only adapt MCP I/O.
"""

from __future__ import annotations

import asyncio
import contextvars
from contextlib import asynccontextmanager
import json
import os
import time
import uuid
from pathlib import Path
from typing import Any

from mcp.server.fastmcp import FastMCP

from . import __version__
from .claude_runner import (
    VALID_EFFORTS,
    ClaudeRunner,
    ExecutionResult,
    RealClaudeRunner,
    ReviewResult,
    resolve_cli_path,
    resolve_cli_version,
    sdk_version,
)
from .config import Config, get_config
from .errors import (
    BUDGET_EXHAUSTED,
    CANCELLED,
    CLAUDE_PROTOCOL_ERROR,
    INVALID_ARGUMENT,
    JOB_CONTEXT_MISMATCH,
    JOB_STATE_CONFLICT,
    MCPError,
    REVIEW_REQUIRES_ACCEPTANCE,
    SESSION_MISMATCH,
    SESSION_NOT_FOUND,
    VERIFICATION_UNSUPPORTED,
    internal_error,
)
from .logging import configure_logging, get_logger
from .models import (
    ActivityInfo,
    BudgetInfo,
    CancelInfo,
    CancelJobResult,
    ContinueTaskInput,
    ContinueTaskResult,
    Criterion,
    CriteriaRequired,
    Effort,
    ErrorInfo,
    ExecuteTaskInput,
    ExecuteTaskResult,
    JobSpec,
    JobId,
    FeedbackText,
    JobStatusResult,
    PathText,
    PositiveSeconds,
    ProjectRoot,
    PingResult,
    RepairInfo,
    ReviewTaskInput,
    ReviewTaskResult,
    RunJobInput,
    RunJobResult,
    RunJobsInput,
    RunJobsResult,
    StageMeta,
    TaskText,
    VerificationInfo,
    VerificationSpec,
    WaitJobResult,
)
from .compact import compact_payload
from .ownership import ProcessOwner
from .scheduler import Scheduler
from .session_store import SessionStore
from .verification import (
    VerificationEnvironment,
    os_isolation_mechanism,
    preflight_verification,
    prepare_verification,
)

log = get_logger("server")


# --- Application state ------------------------------------------------------

class AppState:
    """Process-wide dependencies, injectable for tests."""

    def __init__(self, config: Config, store: SessionStore, runner: ClaudeRunner, scheduler: Scheduler) -> None:
        self.config = config
        self.store = store
        self.runner = runner
        self.scheduler = scheduler
        self.owner = ProcessOwner(store.db_path)
        self.background_tasks: set[asyncio.Task] = set()
        # Jobs whose worker task runs in this process. The watchdog cancels a
        # queued task; active runner calls are stopped through cancel_events.
        self.active_tasks: dict[str, set[asyncio.Task]] = {}
        self.cancel_events: dict[tuple[str, str], asyncio.Event] = {}
        self._watchdog_task: asyncio.Task | None = None
        self.closing = False

    @classmethod
    async def create(cls, config: Config | None = None, runner: ClaudeRunner | None = None) -> "AppState":
        config = config or get_config()
        store = SessionStore(config.db_path)
        await store.init()
        runner = runner or RealClaudeRunner(cli_path=config.cli_path, max_buffer_size=config.max_buffer_size)
        scheduler = Scheduler(config.max_concurrency)
        state = cls(config=config, store=store, runner=runner, scheduler=scheduler)
        try:
            await store.reconcile(state.owner.is_dead)
        except BaseException:
            state.owner.close()
            await store.close()
            raise
        state._watchdog_task = asyncio.create_task(
            state._cancellation_watchdog(), name=f"cancel-watchdog:{state.owner.owner_id[:8]}"
        )
        return state

    async def close(self) -> None:
        if self.closing:
            return
        self.closing = True
        watchdog = self._watchdog_task
        if watchdog is not None:
            watchdog.cancel()
            await asyncio.gather(watchdog, return_exceptions=True)
        tasks = list(self.background_tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        try:
            await self.store.reconcile(self.owner.is_dead, owner_id=self.owner.owner_id)
            await self.store.acknowledge_owner_cancels(
                self.owner.owner_id,
                {"reason": "mcp_shutdown", "acknowledged_by": "owner"},
            )
        finally:
            await self.store.close()
            self.owner.close()

    def spawn(self, coro, job_id: str) -> asyncio.Task:
        # A fresh context prevents request cancellation/deadline contextvars
        # from leaking into the detached execution.
        task = asyncio.create_task(coro, name=f"background:{job_id}", context=contextvars.Context())
        self.background_tasks.add(task)
        self.active_tasks.setdefault(job_id, set()).add(task)

        def done(task):
            self.background_tasks.discard(task)
            bucket = self.active_tasks.get(job_id)
            if bucket is not None:
                bucket.discard(task)
                if not bucket:
                    self.active_tasks.pop(job_id, None)
            if not task.cancelled():
                error = task.exception()  # Always retrieve exceptions.
                if error:
                    log.error("background task failed job=%s", job_id,
                              exc_info=(type(error), error, error.__traceback__))
        task.add_done_callback(done)
        return task

    @asynccontextmanager
    async def track(self, job_id: str):
        """Register the current task as this job's worker (for cancellation)."""
        task = asyncio.current_task()
        if task is None:
            yield
            return
        self.active_tasks.setdefault(job_id, set()).add(task)
        try:
            yield
        finally:
            bucket = self.active_tasks.get(job_id)
            if bucket is not None:
                bucket.discard(task)
                if not bucket:
                    self.active_tasks.pop(job_id, None)

    def cancel_event(self, job_id: str, stage: str) -> asyncio.Event:
        key = (job_id, stage)
        event = self.cancel_events.get(key)
        if event is None:
            event = asyncio.Event()
            self.cancel_events[key] = event
        return event

    async def _cancellation_watchdog(self) -> None:
        """Poll persisted requests; the owner (never the requester) stops work."""
        while not self.closing:
            try:
                await asyncio.sleep(0.25)
                requests = await self.store.pending_cancellations(self.owner.owner_id)
                for request in requests:
                    job_id = request["job_id"]
                    stage = request["stage"]
                    event = self.cancel_events.get((job_id, stage))
                    if event is not None and not event.is_set():
                        event.set()
                        continue
                    tasks = [t for t in self.active_tasks.get(job_id, set()) if not t.done()]
                    if tasks:
                        for task in tasks:
                            task.cancel()
                        continue
                    await self._resolve_request_without_worker(request)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("cancellation watchdog iteration failed")

    async def _resolve_request_without_worker(self, request: dict[str, Any]) -> None:
        """No worker can still be running: mark cleanup evidence before ack."""
        job_id = request["job_id"]
        job = await self.store.get_job(job_id)
        if job is None:
            await self.store.acknowledge_cancel(
                job_id, request["request_id"], self.owner.owner_id,
                {"reason": "job_missing", "stopped": True},
            )
            return
        status = job["status"]
        workflow = job.get("workflow") or {}
        workflow_running = workflow.get("workflow_status") == "RUNNING"
        if status in _TERMINAL_JOB_STATUSES and not workflow_running:
            await self.store.acknowledge_cancel(
                job_id, request["request_id"], self.owner.owner_id,
                {"reason": "already_terminal", "job_status": status, "stopped": True},
            )
            return
        if workflow_running:
            # No worker can finish this workflow; make the interruption
            # explicit and terminate its bookkeeping before acknowledging.
            await _finalize_workflow(self, job_id, "cancelled")
            stage = _cancel_stage(job)
            await app_store_mark_cancelled(self, job_id, status, stage)
        else:
            stage = "review" if status == "REVIEWING" else "execution"
            await app_store_mark_cancelled(self, job_id, status, stage)
        current = await self.store.get_job(job_id)
        if current is None or not _is_terminal(current.get("status")):
            # The owner could not be proven to have finished cleanup; leave the
            # request pending instead of claiming a stop that did not happen.
            return
        await _ack_cancel(
            self, job_id, reason="no_active_worker",
            resolved_status="EXECUTION_INCOMPLETE" if stage == "execution" else "REVIEW_INCOMPLETE",
        )


_app: AppState | None = None
_app_lock = asyncio.Lock()


async def get_app() -> AppState:
    global _app
    async with _app_lock:
        if _app is None:
            _app = await AppState.create()
        return _app


async def set_app(app: AppState) -> None:
    """Inject a custom state (used by tests)."""
    global _app
    if _app is not None:
        await _app.close()
    _app = app


# --- helpers ----------------------------------------------------------------

_TERMINAL_JOB_STATUSES = frozenset({
    "COMPLETED", "BLOCKED", "FAILED", "EXECUTION_INCOMPLETE",
    "REVIEW_FAILED", "REVIEW_INCOMPLETE", "CANCELLED",
})


def _err(exc: MCPError) -> ErrorInfo:
    return ErrorInfo(code=exc.code, message=exc.message, retryable=exc.retryable, details=exc.details)


def _is_terminal(status: str | None) -> bool:
    return status in _TERMINAL_JOB_STATUSES


def _metadata(requested_model: str | None, requested_effort: str | None,
              reported_model: str | None = None,
              reported_provider: str | None = None) -> dict[str, Any]:
    return {
        "requested_model": requested_model,
        "requested_effort": requested_effort,
        "reported_model": reported_model,
        "reported_provider": reported_provider,
        "metadata_source": "sdk_result" if reported_model else "unknown",
    }


def _stage_meta(meta: dict[str, Any] | None) -> StageMeta | None:
    if not isinstance(meta, dict):
        return None
    return StageMeta(
        requested_model=meta.get("requested_model"),
        requested_effort=meta.get("requested_effort"),
        reported_model=meta.get("reported_model"),
        reported_provider=meta.get("reported_provider"),
        metadata_source=meta.get("metadata_source") or "unknown",
    )


def _activity_info(activity: dict[str, Any] | None) -> ActivityInfo | None:
    if not isinstance(activity, dict):
        return None
    return ActivityInfo(
        phase=activity.get("phase"),
        last_tool=activity.get("last_tool"),
        last_event_at=activity.get("last_event_at"),
        session_confirmed=bool(activity.get("session_confirmed")),
    )


def _budget_info(job: dict[str, Any] | None, workflow: dict[str, Any] | None = None) -> BudgetInfo | None:
    if job is None:
        return None
    workflow = workflow or {}
    return BudgetInfo(
        hard_budget_sec=workflow.get("budget_sec"),
        soft_budget_sec=workflow.get("soft_budget_sec", job.get("soft_budget_sec")),
        hard_deadline_at=workflow.get("hard_deadline_at"),
        soft_deadline_at=job.get("soft_deadline_at"),
        stage_deadline_at=job.get("stage_deadline_at"),
        budget_exhausted=bool(job.get("budget_exhausted") or workflow.get("budget_exhausted")),
        soft_budget_exceeded=bool(job.get("soft_budget_exceeded")),
    )


def _repair_info(workflow: dict[str, Any] | None) -> RepairInfo | None:
    if not isinstance(workflow, dict) or "repair_rounds" not in workflow:
        return None
    return RepairInfo(
        enabled=int(workflow.get("repair_rounds") or 0) > 0,
        max_rounds=int(workflow.get("repair_rounds") or 0),
        rounds_used=int(workflow.get("repair_rounds_used") or 0),
        stop_reason=workflow.get("repair_stop_reason"),
        last_review_status=workflow.get("last_review_status"),
    )


def _cancel_info(request: dict[str, Any] | None) -> CancelInfo | None:
    if not isinstance(request, dict):
        return None
    result = request.get("result") or {}
    return CancelInfo(
        request_id=request.get("request_id"),
        stage=request.get("stage"),
        state=request.get("state"),
        requested_at=request.get("requested_at"),
        acknowledged_at=request.get("acknowledged_at"),
        acknowledged_by=request.get("acknowledged_by"),
        stopped=bool(request.get("state") == "ACKNOWLEDGED" or result.get("stopped")),
        reason=result.get("reason"),
    )


def _verification_info(value: dict[str, Any] | None) -> VerificationInfo | None:
    if not isinstance(value, dict):
        return None
    return VerificationInfo(
        status=value.get("status") or "unknown",
        mode=value.get("mode"),
        enforcement=value.get("enforcement"),
        copy_path=value.get("copy_path"),
        evidence_path=value.get("evidence_path"),
        snapshot_sha256=value.get("snapshot_sha256"),
        commands=int(value.get("commands") or 0),
        runs=int(value.get("runs") or 0),
        max_runs=value.get("max_runs"),
        official_unchanged=value.get("official_unchanged"),
        implementation_unchanged=value.get("implementation_unchanged"),
        unsupported_reason=value.get("unsupported_reason"),
    )


async def _check_soft_budget(app: AppState, job_id: str, soft_deadline_at: float | None,
                             already: bool = False) -> bool:
    """Record a soft threshold; never terminate or block the task."""
    if already or soft_deadline_at is None or time.time() < soft_deadline_at:
        return already
    try:
        await app.store.update_fields(job_id, soft_budget_exceeded=1)
    except Exception:
        log.debug("soft budget update failed job=%s", job_id, exc_info=True)
    return True


def _activity_callback(app: AppState, job_id: str, stage: str,
                       soft_deadline_at: float | None):
    """Throttled compact activity writer; no model calls and no transcript."""
    last_key: tuple[Any, Any] | None = None
    last_write = 0.0
    soft_recorded = False

    async def callback(event: dict[str, Any]) -> None:
        nonlocal last_key, last_write, soft_recorded
        now = time.time()
        key = (event.get("phase"), event.get("last_tool"))
        if key == last_key and now - last_write < 1.0:
            return
        last_key, last_write = key, now
        payload = {
            "phase": event.get("phase"),
            "last_tool": event.get("last_tool"),
            "last_event_at": event.get("last_event_at") or now,
            "session_confirmed": bool(event.get("session_confirmed")),
        }
        try:
            await app.store.record_activity(
                job_id, payload, active_stage=stage, soft_deadline_at=soft_deadline_at,
            )
        except Exception:
            log.debug("activity update failed job=%s", job_id, exc_info=True)
        soft_recorded = await _check_soft_budget(app, job_id, soft_deadline_at, soft_recorded)

    return callback


async def _ack_cancel(app: AppState, job_id: str, *, reason: str,
                      resolved_status: str | None = None) -> None:
    """Acknowledge only after cleanup: status/persistence already updated."""
    request = await app.store.get_cancel_request(job_id)
    if not request or request.get("state") != "REQUESTED":
        return
    job = await app.store.get_job(job_id)
    stage = request.get("stage")
    if job is None:
        return
    if not _is_terminal(job.get("status")) and job.get(f"{stage}_status") != "INCOMPLETE":
        # The worker's cleanup did not reach a terminal/incomplete stage; do
        # not convert a pending request into a false "stopped" acknowledgement.
        return
    await app.store.acknowledge_cancel(
        job_id, request["request_id"], app.owner.owner_id,
        {
            "reason": reason,
            "job_status": job.get("status") if job else None,
            "resolved_status": resolved_status,
            "session_confirmed": bool(
                job and job.get(f"{request.get('stage')}_session_confirmed")
            ),
        },
    )


async def _app_store_mark_cancelled(app: AppState, job_id: str, expected_status: str,
                                    stage: str) -> None:
    await _mark_cancelled(app, job_id, expected_status, stage)


def _exec_to_result(job_id: str, r: ExecutionResult) -> ExecuteTaskResult:
    return ExecuteTaskResult(
        job_id=job_id,
        status=r.status,
        execution_completed=r.completed,
        execution_session_id=r.session_id,
        execution_session_confirmed=r.session_confirmed,
        summary=r.summary,
        files_changed=r.files_changed,
        validation=r.validation,
        requested_model=r.requested_model,
        requested_effort=r.requested_effort,
        reported_model=r.reported_model,
        reported_provider=r.reported_provider,
        error=_err(r.error) if r.error else None,
        usage=r.usage,
        output_truncated=r.output_truncated,
        omitted=r.omitted,
    )


def _review_to_result(job_id: str, r: ReviewResult, verification: dict[str, Any] | None = None) -> ReviewTaskResult:
    completed = r.completed and r.status in ("PASS", "FAIL") and r.error is None
    return ReviewTaskResult(
        job_id=job_id,
        status=r.status,
        review_session_id=r.session_id,
        review_session_confirmed=r.session_confirmed,
        summary=r.summary,
        review_completed=completed,
        # An incomplete review has no verdict payload: null the criteria/
        # evidence so the caller cannot mistake absence for "nothing unmet".
        unmet_criteria=r.unmet_criteria if completed else None,
        evidence=r.evidence if completed else None,
        requested_model=r.requested_model,
        requested_effort=r.requested_effort,
        reported_model=r.reported_model,
        reported_provider=r.reported_provider,
        verification=_verification_info(verification),
        error=_err(r.error) if r.error else None,
        usage=r.usage,
        output_truncated=r.output_truncated,
        omitted=r.omitted,
    )


def _validate_effort(effort: str | None) -> str | None:
    if effort is None:
        return None
    if effort not in VALID_EFFORTS:
        raise MCPError(
            INVALID_ARGUMENT,
            f"effort must be one of {VALID_EFFORTS}",
            details={"effort": effort},
        )
    return effort


def _require_text(value: str, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise MCPError(INVALID_ARGUMENT, f"{field} must be a non-empty string", details={"field": field})
    return value.strip()


def _validate_criteria(acceptance: list[str] | None, *, required: bool) -> list[str]:
    values = acceptance or []
    if required and not values:
        raise MCPError(REVIEW_REQUIRES_ACCEPTANCE, "review requires non-empty acceptance criteria")
    if any(not isinstance(item, str) or not item.strip() for item in values):
        raise MCPError(INVALID_ARGUMENT, "acceptance criteria must be non-empty strings")
    return [item.strip() for item in values]


def _request_id() -> str:
    return uuid.uuid4().hex


async def _run_shielded(coro):
    """Finish background admission even if the requesting call is cancelled.

    The admission task is not the job worker; it only persists/claims state and
    spawns the tracked worker. Its eventual exception is always retrieved.
    """
    task = asyncio.create_task(coro)
    task.add_done_callback(
        lambda done: None if done.cancelled() else done.exception()
    )
    return await asyncio.shield(task)


def _context_mismatch(job_id: str, fields: list[str]) -> MCPError:
    return MCPError(
        JOB_CONTEXT_MISMATCH,
        f"request context does not match the persisted job: {', '.join(fields)}",
        details={"job_id": job_id, "mismatched_fields": fields},
    )


def _stored_project_root(job: dict[str, Any]) -> Path | None:
    """The job's persisted authorization root (``None`` = permanent roots basis).

    A resume or review inherits this value; it is never replaced by (or widened
    to) a newly supplied ``project_root``.
    """
    stored = job.get("project_root")
    return Path(stored).resolve() if stored else None


def _state_conflict(job_id: str, status: str | None, operation: str) -> MCPError:
    return MCPError(
        JOB_STATE_CONFLICT,
        f"cannot start {operation}; job is currently in state {status!r}",
        retryable=True,
        details={"job_id": job_id, "status": status, "operation": operation},
    )


async def _mark_cancelled(app: AppState, job_id: str, expected_status: str, stage: str) -> None:
    """Best-effort stage-aware update from a cancelled request task."""
    try:
        await asyncio.shield(app.store.mark_cancelled(
            job_id, expected_status, stage, app.owner.owner_id))
    except asyncio.CancelledError:
        # A second cancellation must not turn cancellation cleanup into a tool
        # failure or overwrite a state already completed by another coroutine.
        pass
    except Exception:
        log.exception("failed to persist cancellation job=%s", job_id)


def _session_confirmation_binding(app: AppState, job_id: str, kind: str):
    """Mark a preallocated id confirmed when the SDK stream echoes it."""
    async def _confirm(session_id: str) -> None:
        await app.store.confirm_session(job_id, kind, session_id)

    return _confirm


def _error_session_id(exc: MCPError) -> str | None:
    sid = (exc.details or {}).get("session_id")
    return sid if isinstance(sid, str) and sid else None


def _stage_error(exc: MCPError, stage: str, session_id: str | None, confirmed: bool) -> MCPError:
    exc.details.setdefault("stage", stage)
    exc.details.setdefault("session_id", session_id)
    exc.details.setdefault("session_confirmed", confirmed)
    return exc


# --- core logic (testable) --------------------------------------------------

async def _invoke(
    app: AppState, job_id: str, operation: str, session_id: str, call,
    *, deadline_at: float | None = None, soft_deadline_at: float | None = None,
):
    """One journal row per actual runner invocation, including failed calls.

    A persisted cancellation request is applied by this process through an
    event; the SDK call is cancelled and cleaned up before ``CANCELLED`` is
    persisted and acknowledged. Wait timeouts never reach this path.
    """
    stage = "review" if operation == "review" else "execution"
    invocation_id = uuid.uuid4().hex
    if operation == "execute":
        await app.store.transition_status(job_id, from_statuses={"QUEUED"}, to_status="EXECUTING")
        await app.store.update_fields(job_id, execution_status="EXECUTING", active_stage="execution")
    else:
        await app.store.update_fields(job_id, active_stage=stage)
    await app.store.start_invocation(invocation_id, job_id, stage, operation,
                                     session_id, app.owner.owner_id)
    await app.store.record_activity(
        job_id,
        {"phase": "starting", "last_tool": None, "last_event_at": time.time(),
         "session_confirmed": bool((await app.store.get_job(job_id) or {}).get(f"{stage}_session_confirmed"))},
        stage_deadline_at=deadline_at, soft_deadline_at=soft_deadline_at,
        active_stage=stage,
    )
    event = app.cancel_event(job_id, stage)
    task = asyncio.create_task(call())
    cancel_wait = asyncio.create_task(event.wait())
    try:
        done, _ = await asyncio.wait({task, cancel_wait}, return_when=asyncio.FIRST_COMPLETED)
        if cancel_wait in done and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await asyncio.shield(app.store.finish_invocation(invocation_id, "INCOMPLETE", None))
            raise MCPError(
                CANCELLED, f"{stage} was cancelled by its owner",
                details={"stage": stage, "session_id": session_id, "cancel_requested": True},
            )
        if not task.done():
            # The event fired while the call was also finishing; prefer the
            # real result only if it already completed successfully.
            await asyncio.wait({task})
        cancel_wait.cancel()
        result = await task
    except asyncio.CancelledError:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await asyncio.shield(app.store.finish_invocation(invocation_id, "INCOMPLETE", None))
        raise
    except BaseException:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        await asyncio.shield(app.store.finish_invocation(invocation_id, "INCOMPLETE", None))
        raise
    finally:
        cancel_wait.cancel()
        await asyncio.gather(cancel_wait, return_exceptions=True)
        if app.cancel_events.get((job_id, stage)) is event:
            app.cancel_events.pop((job_id, stage), None)
    await app.store.finish_invocation(invocation_id,
        result.status if result.completed else "INCOMPLETE", result.usage)
    fields = ("summary", "unmet_criteria", "evidence") if stage == "review" else ("summary", "files_changed", "validation")
    payload = compact_payload({**{key: getattr(result, key) for key in fields},
                               "output_truncated": result.output_truncated,
                               "omitted": result.omitted}, stage)
    for key, value in payload.items():
        setattr(result, key, value)
    return result


def _validate_execution_args(
    app: AppState, task: str, cwd: str, acceptance: list[str] | None,
    model: str | None, effort: str | None, timeout_sec: int | None,
    project_root: str | None,
) -> tuple[str, Path, Path | None, list[str], str | None, str | None, int]:
    cfg = app.config
    task = _require_text(task, "task")
    acceptance = _validate_criteria(acceptance, required=False)
    # An explicit project_root authorizes this job only; without one the
    # permanent ALLOWED_PROJECT_ROOTS check still applies.
    root = cfg.resolve_project_root(project_root)
    resolved = cfg.authorize_cwd(cwd, root).cwd
    model = cfg.validate_model(model)
    effort = _validate_effort(effort)
    timeout = cfg.clamp_timeout(timeout_sec)
    return task, resolved, root, acceptance, model, effort, timeout


async def _execute_task_core(
    app: AppState, job_id: str, task: str, cwd: str,
    acceptance: list[str] | None, model: str | None,
    effort: str | None, timeout_sec: int | None,
    project_root: str | None = None, background: bool = False,
    soft_timeout_sec: int | None = None,
) -> ExecuteTaskResult:
    coro = _execute_task_impl(app, job_id, task, cwd, acceptance, model, effort,
                             timeout_sec, project_root, background, soft_timeout_sec)
    if background:
        # Admission is managed too: cancellation during SQLite creation must
        # not leave a committed QUEUED job without a worker in a live process.
        return await asyncio.shield(app.spawn(coro, job_id))
    return await coro


async def _execute_task_impl(
    app: AppState, job_id: str, task: str, cwd: str,
    acceptance: list[str] | None, model: str | None,
    effort: str | None, timeout_sec: int | None,
    project_root: str | None = None,
    background: bool = False,
    soft_timeout_sec: int | None = None,
) -> ExecuteTaskResult:
    if app.closing:
        return ExecuteTaskResult(job_id=job_id, error=_err(MCPError(CANCELLED, "MCP is shutting down")))
    try:
        job_id = _require_text(job_id, "job_id")
        task, resolved, root, acceptance, model, effort, timeout = _validate_execution_args(
            app, task, cwd, acceptance, model, effort, timeout_sec, project_root,
        )
        soft_deadline = time.time() + soft_timeout_sec if soft_timeout_sec else None
    except MCPError as exc:
        log.warning("execute_task invalid args job=%s code=%s", job_id, exc.code)
        return ExecuteTaskResult(job_id=job_id, error=_err(exc))

    execution_session_id = str(uuid.uuid4())
    try:
        await app.store.create_job(
            job_id, task, acceptance, str(resolved), status="QUEUED" if background else "EXECUTING",
            owner_id=app.owner.owner_id,
            project_root=str(root) if root is not None else None,
            execution_status="QUEUED" if background else "EXECUTING",
            execution_session_id=execution_session_id,
            soft_deadline_at=soft_deadline,
        )
    except MCPError as exc:
        return ExecuteTaskResult(job_id=job_id, error=_err(exc))

    if background:
        app.spawn(
            _background_execute(app, job_id, task, resolved, acceptance, model,
                                effort, timeout, execution_session_id, soft_deadline),
            job_id,
        )
        return ExecuteTaskResult(
            job_id=job_id, status="QUEUED",
            execution_session_id=execution_session_id,
            requested_model=model, requested_effort=effort,
        )
    async with app.track(job_id):
        return await _execute_admitted(app, job_id, task, resolved, acceptance, model,
                                       effort, timeout, execution_session_id, soft_deadline)


async def _background_execute(app, job_id, *args):
    try:
        async with app.track(job_id):
            await _execute_admitted(app, job_id, *args)
    except asyncio.CancelledError:
        await _mark_cancelled(app, job_id, "QUEUED", "execution")
        await _mark_cancelled(app, job_id, "EXECUTING", "execution")
        await _ack_cancel(app, job_id, reason="cancelled")
        raise
    except Exception as exc:
        log.exception("background execution failed job=%s", job_id)
        await app.store.set_execution_session(
            job_id, None, "EXECUTION_INCOMPLETE", None, execution_status="INCOMPLETE",
            error=_err(internal_error(str(exc))).model_dump())


async def _execute_admitted(app, job_id, task, resolved, acceptance, model, effort,
                            timeout, execution_session_id, soft_deadline_at=None):
    deadline_at = time.time() + timeout
    try:
        r: ExecutionResult = await app.scheduler.run(
            lambda: _invoke(app, job_id, "execute", execution_session_id, lambda: app.runner.execute(
                task=task, cwd=str(resolved), acceptance=acceptance,
                model=model, effort=effort, timeout_sec=timeout, job_id=job_id,
                session_id=execution_session_id,
                on_session_id=_session_confirmation_binding(app, job_id, "execution"),
                on_event=_activity_callback(app, job_id, "execution", soft_deadline_at),
            ), deadline_at=deadline_at, soft_deadline_at=soft_deadline_at),
            label=f"execute:{job_id}",
        )
    except asyncio.CancelledError:
        await _mark_cancelled(app, job_id, "EXECUTING", "execution")
        await _mark_cancelled(app, job_id, "QUEUED", "execution")
        await _ack_cancel(app, job_id, reason="cancelled")
        raise
    except MCPError as exc:
        stored = await app.store.get_job(job_id)
        confirmed = bool(stored and stored.get("execution_session_confirmed"))
        exc = _stage_error(exc, "execution", execution_session_id, confirmed)
        meta = _metadata(model, effort)
        await app.store.set_execution_session(
            job_id, execution_session_id, "EXECUTION_INCOMPLETE", None,
            execution_status="INCOMPLETE", session_confirmed=confirmed,
            error=_err(exc).model_dump(), meta=meta,
        )
        if exc.code == CANCELLED:
            await _ack_cancel(app, job_id, reason="cancelled", resolved_status="EXECUTION_INCOMPLETE")
        return ExecuteTaskResult(
            job_id=job_id, status="FAILED", execution_session_id=execution_session_id,
            execution_session_confirmed=confirmed, requested_model=model,
            requested_effort=effort, error=_err(exc),
        )
    except Exception as exc:
        log.exception("execute_task unexpected job=%s", job_id)
        stored = await app.store.get_job(job_id)
        confirmed = bool(stored and stored.get("execution_session_confirmed"))
        err = _stage_error(
            internal_error(f"{type(exc).__name__}: {exc}"),
            "execution", execution_session_id, confirmed,
        )
        await app.store.set_execution_session(
            job_id, execution_session_id, "EXECUTION_INCOMPLETE", None,
            execution_status="INCOMPLETE", session_confirmed=confirmed,
            error=_err(err).model_dump(), meta=_metadata(model, effort),
        )
        return ExecuteTaskResult(
            job_id=job_id, status="FAILED", execution_session_id=execution_session_id,
            execution_session_confirmed=confirmed, requested_model=model,
            requested_effort=effort, error=_err(err),
        )

    if r.session_id and r.session_id != execution_session_id:
        r = ExecutionResult(
            status="FAILED", session_id=execution_session_id,
            session_confirmed=False,
            requested_model=model, requested_effort=effort,
            error=MCPError(
                CLAUDE_PROTOCOL_ERROR, "runner returned an unexpected execution session id",
                details={"observed_session_id": r.session_id},
            ),
        )
    r.session_id = execution_session_id
    r.requested_model = r.requested_model or model
    r.requested_effort = r.requested_effort or effort
    stored = await app.store.get_job(job_id)
    r.session_confirmed = r.session_confirmed or bool(stored and stored.get("execution_session_confirmed"))
    if r.error:
        r.error = _stage_error(r.error, "execution", execution_session_id, r.session_confirmed)
    stage_status = r.status if r.completed else "INCOMPLETE"
    overall_status = r.status if r.completed else "EXECUTION_INCOMPLETE"
    await app.store.set_execution_session(
        job_id, execution_session_id, overall_status, r.summary,
        execution_status=stage_status, session_confirmed=r.session_confirmed,
        error=_err(r.error).model_dump() if r.error else None,
        result=_exec_to_result(job_id, r).model_dump(),
        meta=_metadata(model, effort, r.reported_model, r.reported_provider),
    )
    if r.error and r.error.code == CANCELLED:
        await _ack_cancel(app, job_id, reason="cancelled", resolved_status="EXECUTION_INCOMPLETE")
    return _exec_to_result(job_id, r)


async def _review_task_core(
    app: AppState, job_id: str, original_task: str, acceptance: list[str],
    cwd: str, execution_summary: str | None, model: str | None, timeout_sec: int | None,
    project_root: str | None = None, effort: str | None = None,
    verification: VerificationSpec | None = None, background: bool = False,
    soft_timeout_sec: int | None = None,
) -> ReviewTaskResult:
    cfg = app.config
    try:
        job_id = _require_text(job_id, "job_id")
        original_task = _require_text(original_task, "original_task")
        acceptance = _validate_criteria(acceptance, required=True)
        supplied_root = cfg.resolve_project_root(project_root)
        model = cfg.validate_model(model)
        effort = _validate_effort(effort)
        timeout = cfg.clamp_timeout(timeout_sec)
        soft_deadline = time.time() + soft_timeout_sec if soft_timeout_sec else None
    except MCPError as exc:
        log.warning("review_task invalid args job=%s code=%s", job_id, exc.code)
        return ReviewTaskResult(job_id=job_id, error=_err(exc))

    # Link to an existing job only when the caller repeats the exact persisted
    # task package.  This prevents a reused job_id from reviewing another task
    # or acceptance list while the store still identifies the original job.
    review_session_id = str(uuid.uuid4())
    existing = await app.store.get_job(job_id)
    if existing is None:
        try:
            resolved = cfg.authorize_cwd(cwd, supplied_root).cwd
        except MCPError as exc:
            return ReviewTaskResult(job_id=job_id, error=_err(exc))
        stored_root_value = supplied_root
    else:
        # An existing job owns its authorization root: review inherits the
        # stored root, and a supplied project_root must match it exactly. It can
        # neither add a root to a permanent-roots job nor switch/widen the root.
        stored_root = _stored_project_root(existing)
        mismatches: list[str] = []
        if existing["task"] != original_task:
            mismatches.append("original_task")
        if existing["acceptance"] != acceptance:
            mismatches.append("acceptance")
        if supplied_root is not None and supplied_root != stored_root:
            mismatches.append("project_root")
        if mismatches:
            return ReviewTaskResult(job_id=job_id, error=_err(_context_mismatch(job_id, mismatches)))
        try:
            resolved = cfg.authorize_cwd(cwd, stored_root).cwd
        except MCPError as exc:
            return ReviewTaskResult(job_id=job_id, error=_err(exc))
        if Path(existing["cwd"]).resolve() != resolved:
            return ReviewTaskResult(job_id=job_id, error=_err(_context_mismatch(job_id, ["cwd"])))
        if await app.store.has_pending_cancel(job_id):
            current = await app.store.get_job(job_id)
            return ReviewTaskResult(
                job_id=job_id,
                error=_err(_state_conflict(job_id, current["status"] if current else None, "review")),
            )
        stored_root_value = stored_root

    # Prepare the pinned verification snapshot before claiming any state: an
    # unsupported boundary fails closed without launching a reviewer call.
    verification_env: VerificationEnvironment | None = None
    verification_info: dict[str, Any] = {
        "status": "not_requested", "mode": None, "enforcement": "read_only_tools",
        "commands": 0, "runs": 0,
    }
    if verification is not None:
        try:
            verification_env = prepare_verification(
                resolved, job_id, review_session_id, verification, cfg,
            )
            verification_info = verification_env.info()
        except MCPError as exc:
            log.warning("review verification unavailable job=%s code=%s", job_id, exc.code)
            info = {
                "status": "unsupported" if exc.code == VERIFICATION_UNSUPPORTED else "failed",
                "mode": verification.mode,
                "enforcement": None,
                "commands": len(verification.commands),
                "runs": 0,
                "unsupported_reason": exc.message,
            }
            exc = _stage_error(exc, "review", review_session_id, False)
            return ReviewTaskResult(
                job_id=job_id, status="FAILED", review_session_id=review_session_id,
                review_session_confirmed=False, requested_model=model,
                requested_effort=effort, verification=_verification_info(info),
                error=_err(exc),
            )

    if existing is None:
        try:
            await app.store.create_job(
                job_id, original_task, acceptance, str(resolved), status="REVIEWING",
                project_root=str(stored_root_value) if stored_root_value is not None else None,
                review_status="REVIEWING",
                owner_id=app.owner.owner_id,
                review_session_id=review_session_id,
                soft_deadline_at=soft_deadline,
                active_stage="review",
            )
        except MCPError as exc:
            return ReviewTaskResult(
                job_id=job_id, requested_model=model, requested_effort=effort,
                verification=_verification_info(verification_info), error=_err(exc),
            )
    else:
        claimed = await app.store.transition_status(
            job_id,
            from_statuses={"COMPLETED", "BLOCKED", "FAILED", "REVIEW_FAILED",
                           "REVIEW_INCOMPLETE", "CANCELLED"},
            to_status="REVIEWING",
            owner_id=app.owner.owner_id,
        )
        if not claimed:
            current = await app.store.get_job(job_id)
            return ReviewTaskResult(
                job_id=job_id,
                error=_err(_state_conflict(job_id, current["status"] if current else None, "review")),
            )
        review_fields: dict[str, Any] = {
            "review_status": "REVIEWING",
            "review_session_id": review_session_id,
            "review_session_confirmed": 0,
            "review_error_json": None,
            "review_result_json": None,
            "verification_json": json.dumps(verification_info),
            "active_stage": "review",
        }
        if soft_deadline is not None:
            review_fields["soft_deadline_at"] = soft_deadline
        await app.store.update_fields(job_id, **review_fields)

    if background:
        app.spawn(
            _background_review(
                app, job_id, original_task, acceptance, resolved,
                execution_summary, model, effort, timeout, review_session_id,
                verification_env, verification_info, soft_deadline,
            ),
            job_id,
        )
        return ReviewTaskResult(
            job_id=job_id, status="QUEUED", review_session_id=review_session_id,
            review_session_confirmed=False, requested_model=model,
            requested_effort=effort, verification=_verification_info(verification_info),
        )
    async with app.track(job_id):
        return await _review_admitted(
            app, job_id, original_task, acceptance, resolved, execution_summary,
            model, effort, timeout, review_session_id, verification_env,
            verification_info, soft_deadline,
        )


async def _background_review(
    app: AppState, job_id: str, original_task: str, acceptance: list[str],
    resolved: Path, execution_summary: str | None, model: str | None,
    effort: str | None, timeout: int, review_session_id: str,
    verification_env: VerificationEnvironment | None,
    verification_info: dict[str, Any], soft_deadline_at: float | None,
) -> None:
    try:
        async with app.track(job_id):
            await _review_admitted(
                app, job_id, original_task, acceptance, resolved, execution_summary,
                model, effort, timeout, review_session_id, verification_env,
                verification_info, soft_deadline_at,
            )
    except asyncio.CancelledError:
        await _mark_cancelled(app, job_id, "REVIEWING", "review")
        await _ack_cancel(app, job_id, reason="cancelled")
        raise
    except Exception as exc:
        log.exception("background review failed job=%s", job_id)
        await app.store.set_review_session(
            job_id, review_session_id, "REVIEW_INCOMPLETE", None,
            review_status="INCOMPLETE",
            error=_err(internal_error(f"{type(exc).__name__}: {exc}")).model_dump(),
        )


async def _review_admitted(
    app: AppState, job_id: str, original_task: str, acceptance: list[str],
    resolved: Path, execution_summary: str | None, model: str | None,
    effort: str | None, timeout: int, review_session_id: str,
    verification_env: VerificationEnvironment | None,
    verification_info: dict[str, Any], soft_deadline_at: float | None,
) -> ReviewTaskResult:
    deadline_at = time.time() + timeout
    try:
        r: ReviewResult = await app.scheduler.run(
            lambda: _invoke(app, job_id, "review", review_session_id, lambda: app.runner.review(
                original_task=original_task, acceptance=acceptance, cwd=str(resolved),
                execution_summary=execution_summary, model=model, effort=effort,
                timeout_sec=timeout, job_id=job_id,
                session_id=review_session_id,
                on_session_id=_session_confirmation_binding(app, job_id, "review"),
                verification=verification_env,
                on_event=_activity_callback(app, job_id, "review", soft_deadline_at),
            ), deadline_at=deadline_at, soft_deadline_at=soft_deadline_at),
            label=f"review:{job_id}",
        )
    except asyncio.CancelledError:
        await _mark_cancelled(app, job_id, "REVIEWING", "review")
        await _ack_cancel(app, job_id, reason="cancelled")
        raise
    except MCPError as exc:
        stored = await app.store.get_job(job_id)
        confirmed = bool(stored and stored.get("review_session_confirmed"))
        exc = _stage_error(exc, "review", review_session_id, confirmed)
        await app.store.set_review_session(
            job_id, review_session_id, "REVIEW_INCOMPLETE", None,
            review_status="INCOMPLETE", session_confirmed=confirmed,
            error=_err(exc).model_dump(), meta=_metadata(model, effort),
            verification=verification_info,
        )
        if exc.code == CANCELLED:
            await _ack_cancel(app, job_id, reason="cancelled", resolved_status="REVIEW_INCOMPLETE")
        return ReviewTaskResult(
            job_id=job_id, status="FAILED", review_session_id=review_session_id,
            review_session_confirmed=confirmed, requested_model=model,
            requested_effort=effort, verification=_verification_info(verification_info),
            error=_err(exc),
        )
    except Exception as exc:
        log.exception("review_task unexpected job=%s", job_id)
        stored = await app.store.get_job(job_id)
        confirmed = bool(stored and stored.get("review_session_confirmed"))
        err = _stage_error(
            internal_error(f"{type(exc).__name__}: {exc}"),
            "review", review_session_id, confirmed,
        )
        await app.store.set_review_session(
            job_id, review_session_id, "REVIEW_INCOMPLETE", None,
            review_status="INCOMPLETE", session_confirmed=confirmed,
            error=_err(err).model_dump(), meta=_metadata(model, effort),
            verification=verification_info,
        )
        return ReviewTaskResult(
            job_id=job_id, status="FAILED", review_session_id=review_session_id,
            review_session_confirmed=confirmed, requested_model=model,
            requested_effort=effort, verification=_verification_info(verification_info),
            error=_err(err),
        )

    # Map the review verdict to the job-level state machine (spec §12):
    #   PASS -> COMPLETED, FAIL -> REVIEW_FAILED,
    #   FAILED(error) -> REVIEW_INCOMPLETE (never masks completed execution)
    if r.session_id and r.session_id != review_session_id:
        r = ReviewResult(
            status="FAILED", session_id=review_session_id,
            requested_model=model, requested_effort=effort,
            error=MCPError(
                CLAUDE_PROTOCOL_ERROR, "runner returned an unexpected review session id",
                details={"observed_session_id": r.session_id},
            ),
        )
    r.session_id = review_session_id
    r.requested_model = r.requested_model or model
    r.requested_effort = r.requested_effort or effort
    stored = await app.store.get_job(job_id)
    r.session_confirmed = r.session_confirmed or bool(stored and stored.get("review_session_confirmed"))
    if r.error:
        r.error = _stage_error(r.error, "review", review_session_id, r.session_confirmed)

    # The pinned snapshot is checked only after the reviewer has finished.
    # Any official-tree or out-of-scope implementation change invalidates the
    # review instead of being reported as a verdict.
    if verification_env is not None:
        verification_info = await verification_env.finalize()
        integrity = verification_env.integrity_error(verification_info)
        if integrity is not None:
            r = ReviewResult(
                status="FAILED", completed=False, session_id=review_session_id,
                session_confirmed=r.session_confirmed,
                summary="Verification integrity check failed; review is invalid.",
                error=_stage_error(integrity, "review", review_session_id, r.session_confirmed),
                requested_model=model, requested_effort=effort,
            )

    if r.completed and r.status == "PASS":
        job_status = "COMPLETED"
        review_status = "PASS"
    elif r.completed and r.status == "FAIL":
        job_status = "REVIEW_FAILED"
        review_status = "FAIL"
    else:
        job_status = "REVIEW_INCOMPLETE"
        review_status = "INCOMPLETE"
    await app.store.set_review_session(
        job_id, review_session_id, job_status, r.summary,
        review_status=review_status, session_confirmed=r.session_confirmed,
        error=_err(r.error).model_dump() if r.error else None,
        result=_review_to_result(job_id, r, verification_info).model_dump(),
        meta=_metadata(model, effort, r.reported_model, r.reported_provider),
        verification=verification_info,
    )
    if r.error and r.error.code == CANCELLED:
        await _ack_cancel(app, job_id, reason="cancelled", resolved_status="REVIEW_INCOMPLETE")
    return _review_to_result(job_id, r, verification_info)


async def _continue_task_core(
    app: AppState, job_id: str, execution_session_id: str, feedback: str,
    cwd: str, model: str | None, effort: str | None, timeout_sec: int | None,
    background: bool = False, soft_timeout_sec: int | None = None,
) -> ContinueTaskResult:
    cfg = app.config
    try:
        job_id = _require_text(job_id, "job_id")
        execution_session_id = _require_text(execution_session_id, "execution_session_id")
        feedback = _require_text(feedback, "feedback")
        model = cfg.validate_model(model)
        effort = _validate_effort(effort)
        timeout = cfg.clamp_timeout(timeout_sec)
        soft_deadline = time.time() + soft_timeout_sec if soft_timeout_sec else None
    except MCPError as exc:
        return ContinueTaskResult(job_id=job_id, error=_err(exc))

    existing = await app.store.get_job(job_id)
    if existing is None:
        return ContinueTaskResult(
            job_id=job_id,
            error=_err(MCPError(SESSION_NOT_FOUND, f"job not found: {job_id}", details={"job_id": job_id})),
        )
    # A resume has no project_root input: it inherits the stored root (or the
    # permanent ALLOWED_PROJECT_ROOTS basis for jobs created without one), so it
    # can never enlarge this job's authorization.
    try:
        resolved = cfg.authorize_cwd(cwd, _stored_project_root(existing)).cwd
    except MCPError as exc:
        return ContinueTaskResult(job_id=job_id, error=_err(exc))
    mismatches: list[str] = []
    if Path(existing["cwd"]).resolve() != resolved:
        mismatches.append("cwd")
    if mismatches:
        return ContinueTaskResult(job_id=job_id, error=_err(_context_mismatch(job_id, mismatches)))

    stored_session_id = existing.get("execution_session_id")
    if not stored_session_id:
        return ContinueTaskResult(
            job_id=job_id,
            error=_err(MCPError(
                SESSION_NOT_FOUND,
                f"job has no resumable execution session: {job_id}",
                details={"job_id": job_id},
            )),
        )
    if not existing.get("execution_session_confirmed"):
        return ContinueTaskResult(
            job_id=job_id,
            execution_session_id=stored_session_id,
            execution_session_confirmed=False,
            error=_err(MCPError(
                SESSION_NOT_FOUND,
                "execution session was allocated but never confirmed by Claude",
                details={
                    "job_id": job_id,
                    "session_id": stored_session_id,
                    "session_confirmed": False,
                },
            )),
        )
    if execution_session_id != stored_session_id:
        return ContinueTaskResult(
            job_id=job_id,
            error=_err(MCPError(
                SESSION_MISMATCH,
                "execution_session_id does not belong to this job",
                details={"job_id": job_id},
            )),
        )

    if await app.store.has_pending_cancel(job_id):
        return ContinueTaskResult(
            job_id=job_id,
            error=_err(_state_conflict(job_id, existing["status"], "resume")),
        )
    claimed = await app.store.transition_status(
        job_id,
        from_statuses={"COMPLETED", "BLOCKED", "FAILED", "EXECUTION_INCOMPLETE",
                       "REVIEW_FAILED", "REVIEW_INCOMPLETE", "CANCELLED", "REPAIRING"},
        to_status="RESUMING_EXECUTION",
        owner_id=app.owner.owner_id,
    )
    if not claimed:
        current = await app.store.get_job(job_id)
        return ContinueTaskResult(
            job_id=job_id,
            error=_err(_state_conflict(job_id, current["status"] if current else None, "resume")),
        )
    fields: dict[str, Any] = {
        "execution_status": "EXECUTING",
        "execution_error_json": None,
        "execution_result_json": None,
        "active_stage": "execution",
    }
    if soft_deadline is not None:
        fields["soft_deadline_at"] = soft_deadline
    if existing.get("review_status") or existing.get("review_session_id"):
        fields["review_status"] = "STALE"
    await app.store.update_fields(job_id, **fields)

    if background:
        app.spawn(
            _background_continue(
                app, job_id, execution_session_id, feedback, resolved, model,
                effort, timeout, soft_deadline,
            ),
            job_id,
        )
        return ContinueTaskResult(
            job_id=job_id, status="QUEUED",
            execution_session_id=execution_session_id,
            execution_session_confirmed=bool(existing.get("execution_session_confirmed")),
            requested_model=model, requested_effort=effort,
        )
    async with app.track(job_id):
        return await _continue_admitted(
            app, job_id, execution_session_id, feedback, resolved, model,
            effort, timeout, soft_deadline,
        )


async def _background_continue(
    app: AppState, job_id: str, execution_session_id: str, feedback: str,
    resolved: Path, model: str | None, effort: str | None, timeout: int,
    soft_deadline_at: float | None,
) -> None:
    try:
        async with app.track(job_id):
            await _continue_admitted(
                app, job_id, execution_session_id, feedback, resolved,
                model, effort, timeout, soft_deadline_at,
            )
    except asyncio.CancelledError:
        await _mark_cancelled(app, job_id, "RESUMING_EXECUTION", "execution")
        await _ack_cancel(app, job_id, reason="cancelled")
        raise
    except Exception as exc:
        log.exception("background continue failed job=%s", job_id)
        await app.store.set_execution_session(
            job_id, execution_session_id, "EXECUTION_INCOMPLETE", None,
            execution_status="INCOMPLETE",
            error=_err(internal_error(f"{type(exc).__name__}: {exc}")).model_dump(),
        )


async def _continue_admitted(
    app: AppState, job_id: str, execution_session_id: str, feedback: str,
    resolved: Path, model: str | None, effort: str | None, timeout: int,
    soft_deadline_at: float | None,
) -> ContinueTaskResult:
    deadline_at = time.time() + timeout
    try:
        r: ExecutionResult = await app.scheduler.run(
            lambda: _invoke(app, job_id, "continue", execution_session_id, lambda: app.runner.continue_session(
                execution_session_id=execution_session_id, feedback=feedback,
                cwd=str(resolved), model=model, effort=effort,
                timeout_sec=timeout, job_id=job_id,
                on_session_id=_session_confirmation_binding(app, job_id, "execution"),
                on_event=_activity_callback(app, job_id, "execution", soft_deadline_at),
            ), deadline_at=deadline_at, soft_deadline_at=soft_deadline_at),
            label=f"continue:{job_id}",
        )
    except asyncio.CancelledError:
        await _mark_cancelled(app, job_id, "RESUMING_EXECUTION", "execution")
        await _ack_cancel(app, job_id, reason="cancelled")
        raise
    except MCPError as exc:
        stored = await app.store.get_job(job_id)
        confirmed = bool(stored and stored.get("execution_session_confirmed"))
        exc = _stage_error(exc, "execution", execution_session_id, confirmed)
        await app.store.set_execution_session(
            job_id, execution_session_id, "EXECUTION_INCOMPLETE", None,
            execution_status="INCOMPLETE", session_confirmed=confirmed,
            error=_err(exc).model_dump(), meta=_metadata(model, effort),
        )
        if exc.code == CANCELLED:
            await _ack_cancel(app, job_id, reason="cancelled", resolved_status="EXECUTION_INCOMPLETE")
        return ContinueTaskResult(
            job_id=job_id, status="FAILED", execution_session_id=execution_session_id,
            execution_session_confirmed=confirmed, requested_model=model,
            requested_effort=effort, error=_err(exc),
        )
    except Exception as exc:
        log.exception("continue_task unexpected job=%s", job_id)
        stored = await app.store.get_job(job_id)
        confirmed = bool(stored and stored.get("execution_session_confirmed"))
        err = _stage_error(
            internal_error(f"{type(exc).__name__}: {exc}"),
            "execution", execution_session_id, confirmed,
        )
        await app.store.set_execution_session(
            job_id, execution_session_id, "EXECUTION_INCOMPLETE", None,
            execution_status="INCOMPLETE", session_confirmed=confirmed,
            error=_err(err).model_dump(), meta=_metadata(model, effort),
        )
        return ContinueTaskResult(
            job_id=job_id, status="FAILED", execution_session_id=execution_session_id,
            execution_session_confirmed=confirmed, requested_model=model,
            requested_effort=effort, error=_err(err),
        )

    r.session_id = execution_session_id
    r.requested_model = r.requested_model or model
    r.requested_effort = r.requested_effort or effort
    stored = await app.store.get_job(job_id)
    r.session_confirmed = r.session_confirmed or bool(stored and stored.get("execution_session_confirmed"))
    if r.error:
        r.error = _stage_error(r.error, "execution", execution_session_id, r.session_confirmed)
    stage_status = r.status if r.completed else "INCOMPLETE"
    overall_status = r.status if r.completed else "EXECUTION_INCOMPLETE"
    await app.store.set_execution_session(
        job_id, execution_session_id, overall_status, r.summary,
        execution_status=stage_status, session_confirmed=r.session_confirmed,
        error=_err(r.error).model_dump() if r.error else None,
        result=_exec_to_result(job_id, r).model_dump(),
        meta=_metadata(model, effort, r.reported_model, r.reported_provider),
    )
    if r.error and r.error.code == CANCELLED:
        await _ack_cancel(app, job_id, reason="cancelled", resolved_status="EXECUTION_INCOMPLETE")
    return ContinueTaskResult(
        job_id=job_id,
        status=r.status,
        execution_completed=r.completed,
        execution_session_id=execution_session_id,
        execution_session_confirmed=r.session_confirmed,
        summary=r.summary,
        files_changed=r.files_changed,
        validation=r.validation,
        requested_model=model,
        requested_effort=effort,
        reported_model=r.reported_model,
        reported_provider=r.reported_provider,
        error=_err(r.error) if r.error else None,
        usage=r.usage,
        output_truncated=r.output_truncated,
        omitted=r.omitted,
    )


def _repair_feedback(review: ReviewTaskResult) -> str:
    parts = ["A fresh independent review FAILED the pinned result."]
    if review.unmet_criteria:
        parts.append("Unmet criteria:\n" + "\n".join(f"- {item}" for item in review.unmet_criteria))
    if review.evidence:
        parts.append("Review evidence:\n" + "\n".join(f"- {item}" for item in review.evidence))
    parts.append(
        "Fix within the original scope, address every unmet criterion, and rerun "
        "the smallest targeted validation. Do not widen scope."
    )
    return "\n\n".join(parts)[:50_000]


def _remaining_timeout(deadline_at: float | None, timeout: int) -> int | None:
    if deadline_at is None:
        return timeout
    remaining = deadline_at - time.time()
    if remaining <= 0:
        return None
    return min(timeout, max(1, int(remaining)))


def _run_job_budget_info(workflow: dict[str, Any]) -> BudgetInfo:
    return BudgetInfo(
        hard_budget_sec=workflow.get("budget_sec"),
        soft_budget_sec=workflow.get("soft_budget_sec"),
        hard_deadline_at=workflow.get("hard_deadline_at"),
        soft_deadline_at=workflow.get("soft_deadline_at"),
        stage_deadline_at=None,
        budget_exhausted=bool(workflow.get("budget_exhausted")),
        soft_budget_exceeded=bool(workflow.get("soft_budget_exceeded")),
    )


async def _finalize_workflow(app: AppState, job_id: str, reason: str) -> None:
    """Mark a background workflow finished after an error/cancel/restart."""
    try:
        job = await app.store.get_job(job_id)
        workflow = dict((job or {}).get("workflow") or {})
        if not workflow:
            return
        workflow["workflow_status"] = "DONE"
        workflow.setdefault("repair_stop_reason", reason)
        await app.store.update_fields(job_id, workflow_json=json.dumps(workflow))
    except Exception:
        log.debug("workflow finalize failed job=%s", job_id, exc_info=True)


async def _persist_workflow(app: AppState, job_id: str, workflow: dict[str, Any],
                            *, status: str | None = None,
                            budget_exhausted: bool | None = None) -> None:
    fields: dict[str, Any] = {
        "workflow_json": json.dumps(workflow),
        "soft_deadline_at": workflow.get("soft_deadline_at"),
    }
    if status is not None:
        fields["status"] = status
    if budget_exhausted is not None:
        fields["budget_exhausted"] = int(budget_exhausted)
    await app.store.update_fields(job_id, **fields)


async def _run_job_after_execution(
    app: AppState, spec: JobSpec, exec_result: ExecuteTaskResult,
    resolved: Path, review_model: str | None, review_effort: str | None,
    timeout: int, execution_session_id: str, workflow: dict[str, Any],
) -> RunJobResult:
    """Deterministic review + explicitly bounded repair. Never adds calls."""
    job_id = spec.job_id
    review_result: ReviewTaskResult | None = None
    combined_status = (
        exec_result.status if exec_result.execution_completed else "EXECUTION_INCOMPLETE"
    )
    hard_deadline = workflow.get("hard_deadline_at")

    if spec.review and exec_result.execution_completed and exec_result.status == "COMPLETED":
        remaining = _remaining_timeout(hard_deadline, timeout)
        if remaining is None:
            workflow["budget_exhausted"] = True
            workflow["repair_stop_reason"] = "budget_exhausted"
            combined_status = "REVIEW_INCOMPLETE"
            review_result = ReviewTaskResult(
                job_id=job_id, status="FAILED", review_completed=False,
                requested_model=review_model, requested_effort=review_effort,
                error=_err(MCPError(
                    BUDGET_EXHAUSTED,
                    "hard budget exhausted before the requested review",
                    details={"job_id": job_id},
                )),
            )
            await app.store.update_fields(
                job_id, status="REVIEW_INCOMPLETE", review_status="INCOMPLETE",
                review_error_json=json.dumps(review_result.error.model_dump()),
                budget_exhausted=1,
            )
        else:
            review_result = await _review_task_core(
                app, job_id, spec.task, spec.acceptance, spec.cwd,
                exec_result.summary, review_model, remaining, None,
                effort=review_effort, verification=spec.verification,
            )
            workflow["last_review_status"] = review_result.status
            if review_result.status == "PASS":
                combined_status = "COMPLETED"
                workflow["repair_stop_reason"] = "passed"
            elif review_result.status == "FAIL":
                combined_status = "REVIEW_FAILED"
                workflow["repair_stop_reason"] = "review_failed"
            else:
                combined_status = "REVIEW_INCOMPLETE"
                workflow["repair_stop_reason"] = "review_incomplete"

        # Bounded repair: opt-in only, same executor, fresh reviewer each round,
        # and never more than repair_rounds*2 additional calls.
        while (
            spec.repair_rounds > 0
            and review_result is not None
            and review_result.status == "FAIL"
            and review_result.review_completed
            and workflow.get("repair_rounds_used", 0) < spec.repair_rounds
            and (exec_result.execution_session_id and exec_result.execution_session_confirmed)
        ):
            remaining = _remaining_timeout(hard_deadline, timeout)
            if remaining is None:
                workflow["budget_exhausted"] = True
                workflow["repair_stop_reason"] = "budget_exhausted"
                combined_status = "REVIEW_FAILED"
                break
            await _persist_workflow(
                app, job_id, workflow, status="REPAIRING",
            )
            continue_result = await _continue_task_core(
                app, job_id, exec_result.execution_session_id,
                _repair_feedback(review_result), spec.cwd, spec.model,
                spec.effort, remaining,
            )
            if not (continue_result.execution_completed and continue_result.status == "COMPLETED"):
                combined_status = (
                    "EXECUTION_INCOMPLETE" if not continue_result.execution_completed
                    else continue_result.status
                )
                workflow["repair_stop_reason"] = (
                    "cancelled" if continue_result.error and continue_result.error.code == CANCELLED
                    else "execution_blocked" if continue_result.status == "BLOCKED"
                    else "execution_failed"
                )
                break
            remaining = _remaining_timeout(hard_deadline, timeout)
            if remaining is None:
                workflow["budget_exhausted"] = True
                workflow["repair_stop_reason"] = "budget_exhausted"
                combined_status = "REVIEW_FAILED"
                break
            workflow["repair_rounds_used"] = int(workflow.get("repair_rounds_used", 0)) + 1
            review_result = await _review_task_core(
                app, job_id, spec.task, spec.acceptance, spec.cwd,
                continue_result.summary, review_model, remaining, None,
                effort=review_effort, verification=spec.verification,
            )
            workflow["last_review_status"] = review_result.status
            if review_result.status == "PASS":
                combined_status = "COMPLETED"
                workflow["repair_stop_reason"] = "passed"
                break
            if review_result.status != "FAIL" or not review_result.review_completed:
                combined_status = "REVIEW_INCOMPLETE"
                workflow["repair_stop_reason"] = "review_incomplete"
                break
            combined_status = "REVIEW_FAILED"
            workflow["repair_stop_reason"] = (
                "round_limit"
                if workflow["repair_rounds_used"] >= spec.repair_rounds
                else "repairing"
            )
            if workflow["repair_rounds_used"] >= spec.repair_rounds:
                break

        if spec.repair_rounds > 0 and (
            workflow.get("repair_stop_reason") == "repair_failed"
        ):
            workflow["repair_stop_reason"] = "round_limit"
    elif spec.review and not (exec_result.execution_completed and exec_result.status == "COMPLETED"):
        combined_status = exec_result.status if exec_result.execution_completed else "EXECUTION_INCOMPLETE"
        workflow["repair_stop_reason"] = (
            "execution_blocked" if exec_result.status == "BLOCKED" else "execution_incomplete"
        )

    if (
        spec.repair_rounds > 0
        and review_result is not None
        and review_result.status == "FAIL"
        and workflow.get("repair_stop_reason") == "review_failed"
    ):
        workflow["repair_stop_reason"] = (
            "repair_unavailable"
            if not (exec_result.execution_session_id and exec_result.execution_session_confirmed)
            else "budget_exhausted"
            if workflow.get("budget_exhausted")
            else "review_failed"
        )
    workflow["workflow_status"] = "DONE"
    if await app.store.get_job(job_id) is not None:
        # A repair round can leave the job at COMPLETED before a later review
        # or budget outcome; persist the final aggregate status explicitly.
        final_status = (
            combined_status
            if combined_status in {"COMPLETED", "BLOCKED", "FAILED",
                                   "EXECUTION_INCOMPLETE", "REVIEW_FAILED",
                                   "REVIEW_INCOMPLETE"}
            else None
        )
        await _persist_workflow(
            app, job_id, workflow, status=final_status,
            budget_exhausted=bool(workflow.get("budget_exhausted")),
        )
    return RunJobResult(
        job_id=job_id,
        execution=exec_result,
        review=review_result,
        status=combined_status,
        execution_status=exec_result.status if exec_result.execution_completed else "INCOMPLETE",
        review_status=(
            review_result.status if review_result and review_result.review_completed
            else "INCOMPLETE" if review_result else None
        ),
        repair=_repair_info(workflow),
        budget=_run_job_budget_info(workflow),
    )


def _new_workflow(spec: JobSpec, *, started_at: float) -> dict[str, Any]:
    hard_deadline = started_at + spec.budget_sec if spec.budget_sec else None
    soft_deadline = started_at + spec.soft_budget_sec if spec.soft_budget_sec else None
    return {
        "budget_sec": spec.budget_sec,
        "soft_budget_sec": spec.soft_budget_sec,
        "hard_deadline_at": hard_deadline,
        "soft_deadline_at": soft_deadline,
        "review_requested": spec.review,
        "repair_rounds": spec.repair_rounds,
        "repair_rounds_used": 0,
        "repair_stop_reason": None,
        "last_review_status": None,
        "budget_exhausted": False,
        "workflow_status": "RUNNING",
    }


async def _run_job_core(app: AppState, spec: JobSpec, background: bool = False,
                        batch_sem: asyncio.Semaphore | None = None) -> RunJobResult:
    cfg = app.config
    # review=true + empty acceptance is an input error (spec §6.3).
    if spec.review and not spec.acceptance:
        return RunJobResult(
            job_id=spec.job_id,
            execution=ExecuteTaskResult(job_id=spec.job_id, error=_err(MCPError(
                REVIEW_REQUIRES_ACCEPTANCE,
                "review=true requires non-empty acceptance",
                details={"job_id": spec.job_id},
            ))),
            status=None,
        )
    if spec.repair_rounds > 0 and not spec.review:
        return RunJobResult(
            job_id=spec.job_id,
            execution=ExecuteTaskResult(job_id=spec.job_id, error=_err(MCPError(
                INVALID_ARGUMENT,
                "repair_rounds requires review=true and non-empty acceptance",
                details={"job_id": spec.job_id},
            ))),
            status=None,
        )

    review_model = spec.review_model if spec.review_model is not None else spec.model
    review_effort = spec.review_effort if spec.review_effort is not None else spec.effort
    try:
        cfg.validate_model(review_model)
        _validate_effort(review_effort)
        if spec.review and spec.verification is not None:
            preflight_verification(spec.verification)
        task, resolved, root, acceptance, model, effort, timeout = _validate_execution_args(
            app, spec.task, spec.cwd, spec.acceptance, spec.model,
            spec.effort, spec.timeout_sec, spec.project_root,
        )
    except MCPError as exc:
        return RunJobResult(
            job_id=spec.job_id,
            execution=ExecuteTaskResult(job_id=spec.job_id, error=_err(exc)),
            status=None,
        )

    started = time.time()
    workflow = _new_workflow(spec, started_at=started)

    if background:
        execution_session_id = str(uuid.uuid4())
        try:
            await app.store.create_job(
                spec.job_id, task, acceptance, str(resolved), status="QUEUED",
                owner_id=app.owner.owner_id,
                project_root=str(root) if root is not None else None,
                execution_status="QUEUED",
                execution_session_id=execution_session_id,
                workflow=workflow,
                soft_deadline_at=workflow.get("soft_deadline_at"),
            )
        except MCPError as exc:
            return RunJobResult(
                job_id=spec.job_id,
                execution=ExecuteTaskResult(job_id=spec.job_id, error=_err(exc)),
                status=None,
            )
        app.spawn(
            _background_run_job(
                app, spec, resolved, review_model, review_effort, timeout,
                execution_session_id, workflow, batch_sem,
            ),
            spec.job_id,
        )
        return RunJobResult(
            job_id=spec.job_id,
            execution=ExecuteTaskResult(
                job_id=spec.job_id, status="QUEUED",
                execution_session_id=execution_session_id,
                requested_model=spec.model, requested_effort=spec.effort,
            ),
            status="QUEUED",
            execution_status="QUEUED",
            repair=_repair_info(workflow),
            budget=_run_job_budget_info(workflow),
        )

    stage_timeout = _remaining_timeout(workflow.get("hard_deadline_at"), timeout)
    if stage_timeout is None:
        workflow["budget_exhausted"] = True
        workflow["repair_stop_reason"] = "budget_exhausted"
        return RunJobResult(
            job_id=spec.job_id,
            execution=ExecuteTaskResult(job_id=spec.job_id, status="FAILED", error=_err(MCPError(
                BUDGET_EXHAUSTED, "hard budget exhausted before execution",
                details={"budget_sec": spec.budget_sec},
            ))),
            status="EXECUTION_INCOMPLETE",
            execution_status="INCOMPLETE",
            repair=_repair_info(workflow),
            budget=_run_job_budget_info(workflow),
        )
    try:
        async with app.track(spec.job_id):
            exec_result = await _execute_task_core(
                app, spec.job_id, task, str(resolved), acceptance,
                model, effort, stage_timeout, spec.project_root, False,
                soft_timeout_sec=spec.soft_budget_sec,
            )
            if await app.store.get_job(spec.job_id) is not None:
                await _persist_workflow(app, spec.job_id, workflow)
            return await _run_job_after_execution(
                app, spec, exec_result, resolved, review_model, review_effort,
                timeout, exec_result.execution_session_id or "", workflow,
            )
    except asyncio.CancelledError:
        job = await app.store.get_job(spec.job_id)
        if job is not None:
            await _mark_cancelled(app, spec.job_id, job.get("status"), _cancel_stage(job))
            await _finalize_workflow(app, spec.job_id, "cancelled")
            await _ack_cancel(app, spec.job_id, reason="cancelled")
        raise


async def _background_run_job_body(
    app: AppState, spec: JobSpec, resolved: Path, review_model: str | None,
    review_effort: str | None, timeout: int, execution_session_id: str,
    workflow: dict[str, Any],
) -> None:
    hard_deadline = workflow.get("hard_deadline_at")
    stage_timeout = _remaining_timeout(hard_deadline, timeout)
    if stage_timeout is None:
        workflow["budget_exhausted"] = True
        workflow["repair_stop_reason"] = "budget_exhausted"
        workflow["workflow_status"] = "DONE"
        await app.store.set_execution_session(
            spec.job_id, execution_session_id, "EXECUTION_INCOMPLETE", None,
            execution_status="INCOMPLETE",
            error=_err(MCPError(
                BUDGET_EXHAUSTED, "hard budget exhausted before execution",
                details={"budget_sec": spec.budget_sec},
            )).model_dump(),
        )
        await _persist_workflow(app, spec.job_id, workflow, budget_exhausted=True)
        return
    exec_result = await _execute_admitted(
        app, spec.job_id, spec.task, resolved, spec.acceptance,
        spec.model, spec.effort, stage_timeout, execution_session_id,
        workflow.get("soft_deadline_at"),
    )
    await _run_job_after_execution(
        app, spec, exec_result, resolved, review_model, review_effort,
        timeout, execution_session_id, workflow,
    )


async def _background_run_job(
    app: AppState, spec: JobSpec, resolved: Path, review_model: str | None,
    review_effort: str | None, timeout: int, execution_session_id: str,
    workflow: dict[str, Any], batch_sem: asyncio.Semaphore | None = None,
) -> None:
    job_id = spec.job_id
    try:
        async with app.track(job_id):
            if batch_sem is not None:
                async with batch_sem:
                    await _background_run_job_body(
                        app, spec, resolved, review_model, review_effort,
                        timeout, execution_session_id, workflow,
                    )
            else:
                await _background_run_job_body(
                    app, spec, resolved, review_model, review_effort,
                    timeout, execution_session_id, workflow,
                )
    except asyncio.CancelledError:
        job = await app.store.get_job(job_id)
        status = job.get("status") if job else "QUEUED"
        stage = _cancel_stage(job) if job else "execution"
        await _mark_cancelled(app, job_id, status or "QUEUED", stage)
        await _finalize_workflow(app, job_id, "cancelled")
        await _ack_cancel(app, job_id, reason="cancelled")
        raise
    except Exception as exc:
        log.exception("background run_job failed job=%s", job_id)
        job = await app.store.get_job(job_id)
        status = job.get("status") if job else None
        if status == "REVIEWING":
            await app.store.set_review_session(
                job_id, None, "REVIEW_INCOMPLETE", None, review_status="INCOMPLETE",
                error=_err(internal_error(f"{type(exc).__name__}: {exc}")).model_dump(),
            )
        else:
            await app.store.set_execution_session(
                job_id, execution_session_id, "EXECUTION_INCOMPLETE", None,
                execution_status="INCOMPLETE",
                error=_err(internal_error(f"{type(exc).__name__}: {exc}")).model_dump(),
            )
        await _finalize_workflow(app, job_id, "internal_error")


async def _run_jobs_core(app: AppState, jobs: list[JobSpec], max_concurrency: int | None,
                         background: bool = False) -> RunJobsResult:
    # job_id uniqueness within the batch.
    seen: set[str] = set()
    for j in jobs:
        if j.job_id in seen:
            return RunJobsResult(error=_err(MCPError(
                INVALID_ARGUMENT,
                f"duplicate job_id in batch: {j.job_id}",
                details={"job_id": j.job_id},
            )))
        seen.add(j.job_id)

    cfg = app.config
    if max_concurrency and max_concurrency < 1:
        return RunJobsResult(error=_err(MCPError(INVALID_ARGUMENT, "max_concurrency must be >= 1")))
    effective = min(max_concurrency or cfg.max_concurrency, cfg.max_concurrency)
    batch_sem = asyncio.Semaphore(effective)

    # NOTE: the batch semaphore is intentionally SEPARATE from the process-wide
    # scheduler. _run_job_core -> _execute_task_core/_review_task_core already
    # acquire the scheduler around each Claude call (and release it between
    # execute and review). Wrapping the whole job in the SAME scheduler again
    # would re-enter it and deadlock once concurrent jobs reach the limit.
    async def _run_one(spec: JobSpec) -> RunJobResult:
        if background:
            # Each job is admitted/created synchronously; its workflow runs in
            # the background and is observed through wait_job/get_job_status.
            # The batch slot is held for the whole workflow.
            return await _run_job_core(app, spec, background=True, batch_sem=batch_sem)
        async with batch_sem:
            return await _run_job_core(app, spec)

    raw = await asyncio.gather(*(_run_one(j) for j in jobs), return_exceptions=True)

    results: list[RunJobResult] = []
    for spec, item in zip(jobs, raw):
        if isinstance(item, BaseException):
            log.exception("run_jobs job failed job=%s", spec.job_id, exc_info=item)
            results.append(RunJobResult(
                job_id=spec.job_id,
                execution=ExecuteTaskResult(job_id=spec.job_id, status="FAILED",
                                            error=_err(internal_error(f"{type(item).__name__}: {item}"))),
                status="FAILED",
            ))
        else:
            results.append(item)
    return RunJobsResult(results=results)


async def _get_job_status_core(app: AppState, job_id: str, cwd: str) -> JobStatusResult:
    """Authorized persisted state lookup for post-timeout recovery."""
    try:
        job_id = _require_text(job_id, "job_id")
    except MCPError as exc:
        return JobStatusResult(job_id=job_id, error=_err(exc))
    await app.store.reconcile(app.owner.is_dead)
    job = await app.store.get_job(job_id)
    if job is None:
        return JobStatusResult(job_id=job_id, found=False)
    try:
        resolved = app.config.authorize_cwd(cwd, _stored_project_root(job)).cwd
    except MCPError as exc:
        return JobStatusResult(job_id=job_id, found=False, error=_err(exc))
    if Path(job["cwd"]).resolve() != resolved:
        return JobStatusResult(
            job_id=job_id, found=False,
            error=_err(_context_mismatch(job_id, ["cwd"])),
        )
    await _check_soft_budget(app, job_id, job.get("soft_deadline_at"),
                             bool(job.get("soft_budget_exceeded")))
    job = await app.store.get_job(job_id) or job
    workflow = job.get("workflow")
    verification = job.get("verification") or (job.get("review_result") or {}).get("verification")
    return JobStatusResult(
        job_id=job_id,
        found=True,
        cursor=int(job.get("revision") or 0),
        usage=await app.store.get_usage(job_id),
        execution_result=job.get("execution_result"),
        review_result=job.get("review_result"),
        status=job.get("status"),
        execution_status=job.get("execution_status"),
        review_status=job.get("review_status"),
        execution_session_id=job.get("execution_session_id") or None,
        execution_session_confirmed=bool(job.get("execution_session_confirmed")),
        review_session_id=job.get("review_session_id") or None,
        review_session_confirmed=bool(job.get("review_session_confirmed")),
        execution_summary=job.get("execution_summary"),
        review_summary=job.get("review_summary"),
        execution_error=job.get("execution_error"),
        review_error=job.get("review_error"),
        execution_meta=_stage_meta(job.get("execution_meta")),
        review_meta=_stage_meta(job.get("review_meta")),
        activity=_activity_info(job.get("activity")),
        budget=_budget_info(job, workflow),
        cancel=_cancel_info(await app.store.get_cancel_request(job_id)),
        repair=_repair_info(workflow),
        verification=_verification_info(verification),
        created_at=job.get("created_at"),
        updated_at=job.get("updated_at"),
    )


async def _wait_job_core(
    app: AppState, job_id: str, cwd: str, after_cursor: int = 0,
    wait_sec: int = 0, include_result: bool = False,
) -> WaitJobResult:
    """Bounded DB-only wait. Timeout/silence never cancels or extends work."""
    try:
        job_id = _require_text(job_id, "job_id")
        wait = app.config.clamp_wait(wait_sec)
        if after_cursor < 0:
            raise MCPError(INVALID_ARGUMENT, "after_cursor must be >= 0")
    except MCPError as exc:
        return WaitJobResult(job_id=job_id, error=_err(exc))
    await app.store.reconcile(app.owner.is_dead)
    deadline = time.monotonic() + wait
    last_cursor = after_cursor
    while True:
        job = await app.store.get_job(job_id)
        if job is None:
            return WaitJobResult(job_id=job_id, found=False, cursor=last_cursor,
                                 timed_out=False, error=None)
        try:
            resolved = app.config.authorize_cwd(cwd, _stored_project_root(job)).cwd
        except MCPError as exc:
            return WaitJobResult(job_id=job_id, found=False, cursor=last_cursor, error=_err(exc))
        if Path(job["cwd"]).resolve() != resolved:
            return WaitJobResult(
                job_id=job_id, found=False, cursor=last_cursor,
                error=_err(_context_mismatch(job_id, ["cwd"])),
            )
        await _check_soft_budget(app, job_id, job.get("soft_deadline_at"),
                                 bool(job.get("soft_budget_exceeded")))
        job = await app.store.get_job(job_id) or job
        workflow = job.get("workflow") or {}
        cursor = int(job.get("revision") or 0)
        last_cursor = cursor
        # A running combined workflow passes through REVIEW_FAILED (repair
        # follows) and COMPLETED after a repair execution (fresh review still
        # follows). Keep those non-terminal until workflow_status is DONE; a
        # STARTUP recovery/catch finalizes orphan workflows so this is bounded.
        terminal = _is_terminal(job.get("status")) and not (
            workflow.get("workflow_status") == "RUNNING"
            and job.get("status") in {"REVIEW_FAILED", "COMPLETED"}
        )
        changed = cursor != after_cursor
        if changed or terminal or wait <= 0:
            request = await app.store.get_cancel_request(job_id)
            return WaitJobResult(
                job_id=job_id, found=True, changed=changed, terminal=terminal,
                timed_out=False, cursor=cursor, status=job.get("status"),
                execution_status=job.get("execution_status"),
                review_status=job.get("review_status"),
                activity=_activity_info(job.get("activity")),
                budget=_budget_info(job, workflow),
                cancel=_cancel_info(request),
                repair=_repair_info(workflow),
                execution_result=job.get("execution_result") if include_result else None,
                review_result=job.get("review_result") if include_result else None,
            )
        if time.monotonic() >= deadline:
            return WaitJobResult(
                job_id=job_id, found=True, changed=False, terminal=False,
                timed_out=True, cursor=cursor, status=job.get("status"),
                execution_status=job.get("execution_status"),
                review_status=job.get("review_status"),
                activity=_activity_info(job.get("activity")),
                budget=_budget_info(job, workflow),
                cancel=_cancel_info(await app.store.get_cancel_request(job_id)),
                repair=_repair_info(workflow),
            )
        await asyncio.sleep(min(0.25, max(0.01, deadline - time.monotonic())))


def _cancel_stage(job: dict[str, Any]) -> str:
    """The stage that owns (or will next own) work for this job."""
    active = job.get("active_stage")
    if active in ("execution", "review"):
        return active
    status = job.get("status")
    if status in ("REVIEWING", "REVIEW_INCOMPLETE"):
        return "review"
    workflow = job.get("workflow") or {}
    if workflow.get("workflow_status") == "RUNNING":
        # After a successful repair execution the next stage is the fresh
        # review; after REVIEW_FAILED it is the repair execution.
        return "review" if status == "COMPLETED" else "execution"
    return "execution"


async def _cancel_job_core(
    app: AppState, job_id: str, cwd: str, stage: str | None = None,
    wait_sec: int = 0,
) -> CancelJobResult:
    """Record an authorized cancellation request; only the owner performs it."""
    try:
        job_id = _require_text(job_id, "job_id")
        wait = app.config.clamp_wait(wait_sec)
        if stage is not None and stage not in ("execution", "review"):
            raise MCPError(INVALID_ARGUMENT, "stage must be 'execution' or 'review'")
    except MCPError as exc:
        return CancelJobResult(job_id=job_id, error=_err(exc))
    await app.store.reconcile(app.owner.is_dead)
    job = await app.store.get_job(job_id)
    if job is None:
        return CancelJobResult(
            job_id=job_id,
            error=_err(MCPError(SESSION_NOT_FOUND, f"job not found: {job_id}",
                                details={"job_id": job_id})),
        )
    try:
        resolved = app.config.authorize_cwd(cwd, _stored_project_root(job)).cwd
    except MCPError as exc:
        return CancelJobResult(job_id=job_id, error=_err(exc))
    if Path(job["cwd"]).resolve() != resolved:
        return CancelJobResult(job_id=job_id, error=_err(_context_mismatch(job_id, ["cwd"])))

    workflow = job.get("workflow") or {}
    workflow_running = workflow.get("workflow_status") == "RUNNING"
    active_stage = _cancel_stage(job)
    if not _is_terminal(job.get("status")) or workflow_running:
        if stage is not None and stage != active_stage:
            return CancelJobResult(
                job_id=job_id, stage=active_stage, status=job.get("status"),
                error=_err(_state_conflict(job_id, job.get("status"), "cancel")),
            )
        stage = active_stage
    else:
        stage = stage or active_stage

    owner_id = job.get("owner_id")
    owner_alive = None if not owner_id else not app.owner.is_dead(owner_id)
    request_id = uuid.uuid4().hex
    request = await app.store.request_cancel(
        job_id, stage, request_id, app.owner.owner_id, owner_id,
    )
    # An already-terminal job with no running workflow has no active work to
    # clean up. A dead owner is resolved only after OS-lock-proven recovery
    # marks the job terminal.
    if _is_terminal(job.get("status")) and not workflow_running:
        await app.store.acknowledge_cancel(
            job_id, request["request_id"], app.owner.owner_id,
            {"reason": "already_terminal", "job_status": job.get("status"), "stopped": True},
        )
    elif owner_id and owner_alive is False:
        await app.store.reconcile(app.owner.is_dead)
        current = await app.store.get_job(job_id)
        if current is not None and _is_terminal(current.get("status")):
            await app.store.acknowledge_cancel(
                job_id, request["request_id"], app.owner.owner_id,
                {"reason": "owner_stopped", "resolved_by": "recovery",
                 "job_status": current.get("status"), "stopped": True},
            )

    deadline = time.monotonic() + wait
    while wait > 0:
        request = await app.store.get_cancel_request(job_id) or request
        if request.get("state") == "ACKNOWLEDGED":
            break
        if time.monotonic() >= deadline:
            break
        await asyncio.sleep(min(0.25, max(0.01, deadline - time.monotonic())))
    request = await app.store.get_cancel_request(job_id) or request
    current = await app.store.get_job(job_id) or job
    acknowledged = request.get("state") == "ACKNOWLEDGED"
    return CancelJobResult(
        job_id=job_id,
        request_id=request.get("request_id"),
        stage=request.get("stage"),
        state=request.get("state"),
        requested=True,
        acknowledged=acknowledged,
        stopped=acknowledged,
        owner_alive=owner_alive,
        cursor=int(current.get("revision") or 0),
        status=current.get("status"),
        activity=_activity_info(current.get("activity")),
    )


def _ping_metadata() -> PingResult:
    """Runtime metadata without touching Claude or the provider."""
    cfg = get_config()
    cli_path = resolve_cli_path(cfg.cli_path)
    mechanism, _ = os_isolation_mechanism()
    return PingResult(
        ok=True,
        pid=os.getpid(),
        version=__version__,
        sdk_version=sdk_version(),
        cli_path=cli_path,
        cli_version=resolve_cli_version(cli_path),
        max_buffer_size=cfg.max_buffer_size,
        wait_max_sec=cfg.wait_max_sec,
        verification_tool_policy=True,
        verification_os_isolation=mechanism,
    )


# --- FastMCP server & tool wrappers -----------------------------------------

def build_server() -> FastMCP:
    @asynccontextmanager
    async def lifespan(server):
        app = await get_app()
        try:
            yield app
        finally:
            # Shield graceful cleanup from transport/request cancel scopes.
            import anyio
            with anyio.CancelScope(shield=True):
                await app.close()
            global _app
            if _app is app:
                _app = None

    mcp = FastMCP("codex-claude-agent-mcp", lifespan=lifespan)

    @mcp.tool()
    async def ping() -> PingResult:
        """pid/version/SDK/CLI metadata; no CC call."""
        log.debug("ping_tool rid=%s", _request_id())
        return _ping_metadata()

    @mcp.tool()
    async def execute_task(
        job_id: JobId, task: TaskText, cwd: PathText,
        project_root: ProjectRoot | None = None,
        acceptance: list[Criterion] | None = None,
        model: str | None = None,
        effort: Effort | None = None,
        timeout_sec: PositiveSeconds = 3600,
        soft_timeout_sec: PositiveSeconds | None = None,
        background: bool = False,
    ) -> ExecuteTaskResult:
        """Execute one scoped CC task; no review."""
        app = await get_app()
        log.info("execute_tool job=%s rid=%s", job_id, _request_id())
        return await _execute_task_core(
            app, job_id, task, cwd, acceptance, model, effort, timeout_sec,
            project_root, background, soft_timeout_sec,
        )

    @mcp.tool()
    async def review_task(
        job_id: JobId, original_task: TaskText, acceptance: CriteriaRequired, cwd: PathText,
        project_root: ProjectRoot | None = None,
        execution_summary: str | None = None,
        model: str | None = None,
        effort: Effort | None = None,
        timeout_sec: PositiveSeconds = 3600,
        soft_timeout_sec: PositiveSeconds | None = None,
        verification: VerificationSpec | None = None,
        background: bool = False,
    ) -> ReviewTaskResult:
        """Fresh CC review; read-only unless verification is opted in."""
        app = await get_app()
        log.info("review_tool job=%s rid=%s", job_id, _request_id())
        call = _review_task_core(
            app, job_id, original_task, acceptance, cwd, execution_summary,
            model, timeout_sec, project_root, effort, verification, background,
            soft_timeout_sec,
        )
        return await (_run_shielded(call) if background else call)

    @mcp.tool()
    async def continue_task(
        job_id: JobId, execution_session_id: JobId, feedback: FeedbackText, cwd: PathText,
        model: str | None = None,
        effort: Effort | None = None,
        timeout_sec: PositiveSeconds = 3600,
        soft_timeout_sec: PositiveSeconds | None = None,
        background: bool = False,
    ) -> ContinueTaskResult:
        """Resume this job's CC session with feedback."""
        app = await get_app()
        log.info("continue_tool job=%s rid=%s", job_id, _request_id())
        call = _continue_task_core(
            app, job_id, execution_session_id, feedback, cwd, model, effort,
            timeout_sec, background, soft_timeout_sec,
        )
        return await (_run_shielded(call) if background else call)

    @mcp.tool()
    async def run_job(
        job_id: JobId, task: TaskText, cwd: PathText,
        project_root: ProjectRoot | None = None,
        acceptance: list[Criterion] | None = None,
        review: bool = False,
        model: str | None = None,
        effort: Effort | None = None,
        review_model: str | None = None,
        review_effort: Effort | None = None,
        timeout_sec: PositiveSeconds = 3600,
        budget_sec: PositiveSeconds | None = None,
        soft_budget_sec: PositiveSeconds | None = None,
        repair_rounds: int = 0,
        verification: VerificationSpec | None = None,
        background: bool = False,
    ) -> RunJobResult:
        """Execute, optional review, opt-in bounded repair."""
        app = await get_app()
        log.info("run_job_tool job=%s review=%s repair=%s rid=%s",
                 job_id, review, repair_rounds, _request_id())
        spec = JobSpec(
            job_id=job_id, task=task, cwd=cwd, project_root=project_root,
            acceptance=acceptance or [], review=review, model=model, effort=effort,
            review_model=review_model, review_effort=review_effort,
            timeout_sec=timeout_sec, budget_sec=budget_sec,
            soft_budget_sec=soft_budget_sec, repair_rounds=repair_rounds,
            verification=verification,
        )
        call = _run_job_core(app, spec, background)
        return await (_run_shielded(call) if background else call)

    @mcp.tool()
    async def run_jobs(jobs: list[JobSpec], max_concurrency: int | None = None,
                       background: bool = False) -> RunJobsResult:
        """Run independent jobs with bounded concurrency."""
        app = await get_app()
        log.info("run_jobs_tool n=%d rid=%s", len(jobs), _request_id())
        call = _run_jobs_core(app, list(jobs), max_concurrency, background)
        return await (_run_shielded(call) if background else call)

    @mcp.tool()
    async def get_job_status(job_id: JobId, cwd: PathText) -> JobStatusResult:
        """Read persisted job state; no CC call."""
        app = await get_app()
        log.info("get_job_status_tool job=%s rid=%s", job_id, _request_id())
        return await _get_job_status_core(app, job_id, cwd)

    @mcp.tool()
    async def wait_job(
        job_id: JobId, cwd: PathText, after_cursor: int = 0,
        wait_sec: int = 0, include_result: bool = False,
    ) -> WaitJobResult:
        """Bounded status wait; timeout is not cancellation."""
        app = await get_app()
        log.info("wait_job_tool job=%s wait=%s rid=%s", job_id, wait_sec, _request_id())
        return await _wait_job_core(app, job_id, cwd, after_cursor, wait_sec, include_result)

    @mcp.tool()
    async def cancel_job(
        job_id: JobId, cwd: PathText, stage: str | None = None, wait_sec: int = 0,
    ) -> CancelJobResult:
        """Request owner-handled cancellation; stopped only after cleanup."""
        app = await get_app()
        log.info("cancel_job_tool job=%s stage=%s rid=%s", job_id, stage, _request_id())
        return await _cancel_job_core(app, job_id, cwd, stage, wait_sec)

    return mcp


# --- entrypoint -------------------------------------------------------------

def main() -> None:
    """Module entrypoint: ``python -m codex_claude_agent_mcp`` or the console script."""
    configure_logging()
    log.info("codex-claude-agent-mcp starting (pid=%s)", os.getpid())
    # FastMCP lifespan initializes and closes AppState in the serving loop.
    mcp = build_server()
    mcp.run(transport="stdio")
