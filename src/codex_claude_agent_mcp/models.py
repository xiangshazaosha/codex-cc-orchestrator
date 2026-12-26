"""Pydantic models for MCP tool inputs and structured results.

Inputs are expressed as Pydantic models so FastMCP can generate a precise
input JSON schema for Codex. Results are Pydantic models returned by the tools;
FastMCP delivers them as ``structuredContent`` plus a JSON text block, which
Codex can parse directly (spec §22: do not return full transcripts).

Every result carries an optional ``error`` field. On success it is ``null``; on
a transport/semantic failure it carries the structured error object (spec §18).
"""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import BaseModel, Field, StringConstraints, field_validator, model_validator

from .usage import Usage, JobUsage
from .compact import compact_payload, compact_error


JobId = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=200)]
TaskText = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=200_000)]
Criterion = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=20_000)]
PathText = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=32_000)]
FeedbackText = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=200_000)]
CriteriaRequired = Annotated[list[Criterion], Field(min_length=1)]
PositiveSeconds = Annotated[int, Field(ge=1)]
Effort = Literal["low", "medium", "high", "xhigh", "max"]
NonNegativeRounds = Annotated[int, Field(ge=0, le=20)]


# --- Error ------------------------------------------------------------------

class ErrorInfo(BaseModel):
    output_truncated: bool = False
    omitted: dict[str, int] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def bound(cls, value):
        return compact_error(value) if isinstance(value, dict) else value

    code: str
    message: str
    retryable: bool = False
    details: dict[str, Any] = Field(default_factory=dict)


# --- Inputs -----------------------------------------------------------------

_PROJECT_ROOT_DESC = (
    "Optional job-only trusted absolute root supplied by Codex; cwd must be inside it. "
    "Works outside ALLOWED_PROJECT_ROOTS and is never inferred from the MCP process cwd."
)

# Shared annotation so the tool input schema carries the description.
ProjectRoot = Annotated[PathText, Field(description=_PROJECT_ROOT_DESC)]


class VerificationCommand(BaseModel):
    """One caller-approved verification command, executed without a shell."""
    label: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=200)] = "check"
    argv: Annotated[list[str], Field(min_length=1, max_length=100)]
    timeout_sec: PositiveSeconds = 600

    @field_validator("argv")
    @classmethod
    def _argv_items(cls, value: list[str]) -> list[str]:
        if any(not isinstance(item, str) or not item or len(item) > 8000 or "\x00" in item for item in value):
            raise ValueError("argv items must be non-empty strings without NUL bytes")
        return value


class VerificationSpec(BaseModel):
    """Opt-in reviewer runtime verification against a pinned snapshot.

    ``tool`` mode enforces the verification boundary through SDK PreToolUse
    policy plus an MCP-owned command runner. ``strict`` additionally requires an
    OS sandbox for the approved commands and fails closed when unavailable.
    """
    mode: Literal["tool", "strict"] = "tool"
    commands: Annotated[list[VerificationCommand], Field(min_length=1, max_length=20)]
    writable_paths: Annotated[list[str], Field(min_length=1, max_length=50)] = Field(
        ..., description="Relative path patterns the reviewer may write (usually test paths)."
    )
    env: dict[str, str] = Field(default_factory=dict)
    include_sensitive: bool = False
    max_runs: Annotated[int, Field(ge=1, le=100)] = 20

    @field_validator("writable_paths")
    @classmethod
    def _relative_patterns(cls, value: list[str]) -> list[str]:
        result: list[str] = []
        for pattern in value:
            if not isinstance(pattern, str) or not pattern.strip():
                raise ValueError("writable_paths entries must be non-empty")
            normalized = pattern.strip().replace("\\", "/")
            if normalized.startswith("/") or ".." in normalized.split("/"):
                raise ValueError("writable_paths must be relative and may not contain '..'")
            result.append(normalized)
        return result

    @field_validator("env")
    @classmethod
    def _env_bounds(cls, value: dict[str, str]) -> dict[str, str]:
        if len(value) > 30:
            raise ValueError("verification env supports at most 30 entries")
        for key, item in value.items():
            if not key or len(key) > 100 or len(item) > 4000 or "\x00" in key or "\x00" in item:
                raise ValueError("invalid verification env entry")
        return value


class ExecuteTaskInput(BaseModel):
    background: bool = False
    job_id: JobId = Field(..., description="Stable identifier for this job within the MCP instance.")
    task: TaskText = Field(..., description="The already-scoped coding task to execute.")
    cwd: PathText = Field(..., description="Absolute working directory; must be under project_root when supplied, otherwise under ALLOWED_PROJECT_ROOTS.")
    project_root: ProjectRoot | None = None
    acceptance: list[Criterion] | None = Field(None, description="Optional acceptance criteria (not enforced here).")
    model: str | None = Field(None, description="Claude model override.")
    effort: Effort | None = Field(None, description="Reasoning effort: low|medium|high|xhigh|max.")
    timeout_sec: PositiveSeconds = Field(3600, description="Per-task timeout in seconds.")
    soft_timeout_sec: PositiveSeconds | None = Field(
        None, description="Non-destructive soft indication threshold; never cancels the task."
    )


class ReviewTaskInput(BaseModel):
    job_id: JobId
    original_task: TaskText
    acceptance: CriteriaRequired = Field(..., description="At least one criterion is required.")
    cwd: PathText
    project_root: ProjectRoot | None = None
    execution_summary: str | None = None
    model: str | None = None
    effort: Effort | None = None
    timeout_sec: PositiveSeconds = 3600
    soft_timeout_sec: PositiveSeconds | None = None
    background: bool = False
    verification: VerificationSpec | None = Field(
        None, description="Opt-in pinned snapshot; absent means read-only inspection (no runtime tests)."
    )


class ContinueTaskInput(BaseModel):
    """Resume request. Deliberately has no project_root: a resume inherits the
    stored root and can never enlarge the job's authorization."""
    job_id: JobId
    execution_session_id: JobId = Field(..., description="Session id returned by execute_task to resume.")
    feedback: FeedbackText
    cwd: PathText
    model: str | None = None
    effort: Effort | None = None
    timeout_sec: PositiveSeconds = 3600
    soft_timeout_sec: PositiveSeconds | None = None
    background: bool = False


class RunJobInput(BaseModel):
    job_id: JobId
    task: TaskText
    cwd: PathText
    project_root: ProjectRoot | None = None
    acceptance: list[Criterion] = Field(default_factory=list)
    review: bool = False
    model: str | None = None
    effort: Effort | None = None
    review_model: str | None = Field(None, description="Review model; inherits model when omitted.")
    review_effort: Effort | None = Field(None, description="Review effort; inherits effort when omitted.")
    timeout_sec: PositiveSeconds = 3600
    budget_sec: PositiveSeconds | None = Field(
        None, description="Hard overall wall-clock budget for this workflow; no new stage starts past it."
    )
    soft_budget_sec: PositiveSeconds | None = Field(
        None, description="Soft overall budget; recorded as an indication, never cancels work."
    )
    repair_rounds: NonNegativeRounds = Field(
        0, description="Explicit opt-in bounded repair cycles after a fresh-review FAIL."
    )
    verification: VerificationSpec | None = None
    background: bool = False


class JobSpec(BaseModel):
    """A single job inside a run_jobs batch."""
    job_id: JobId
    task: TaskText
    cwd: PathText
    project_root: ProjectRoot | None = None
    acceptance: list[Criterion] = Field(default_factory=list)
    review: bool = False
    model: str | None = None
    effort: Effort | None = None
    review_model: str | None = None
    review_effort: Effort | None = None
    timeout_sec: PositiveSeconds = 3600
    budget_sec: PositiveSeconds | None = None
    soft_budget_sec: PositiveSeconds | None = None
    repair_rounds: NonNegativeRounds = 0
    verification: VerificationSpec | None = None


class RunJobsInput(BaseModel):
    jobs: list[JobSpec]
    max_concurrency: Annotated[int, Field(ge=1)] | None = Field(
        None, description="Override per-process concurrency for this batch."
    )
    background: bool = False


# --- Results ----------------------------------------------------------------

class WorkerResult(BaseModel):
    @model_validator(mode="before")
    @classmethod
    def bound(cls, value):
        if not isinstance(value, dict):
            return value
        result = compact_payload(value, "review" if cls.__name__ == "ReviewTaskResult" else "execution")
        error = result.get("error")
        if error:
            error = ErrorInfo.model_validate(error)
            result["error"] = error
            if error.output_truncated:
                result["output_truncated"] = True
                result["omitted"]["error"] = 1
        return result


class StageMeta(BaseModel):
    """Requested values plus SDK-reported observations; unknown stays null."""
    requested_model: str | None = None
    requested_effort: str | None = None
    reported_model: str | None = None
    reported_provider: str | None = None
    metadata_source: Literal["sdk_result", "unknown"] = "unknown"


class ActivityInfo(BaseModel):
    """Compact SDK activity; activity is not a measure of progress."""
    phase: str | None = None
    last_tool: str | None = None
    last_event_at: float | None = None
    session_confirmed: bool = False
    note: str = "activity_is_not_progress"


class BudgetInfo(BaseModel):
    hard_budget_sec: int | None = None
    soft_budget_sec: int | None = None
    hard_deadline_at: float | None = None
    soft_deadline_at: float | None = None
    stage_deadline_at: float | None = None
    budget_exhausted: bool = False
    soft_budget_exceeded: bool = False


class CancelInfo(BaseModel):
    request_id: str | None = None
    stage: str | None = None
    state: str | None = None  # REQUESTED | ACKNOWLEDGED | ALREADY_TERMINAL | NONE
    requested_at: float | None = None
    acknowledged_at: float | None = None
    acknowledged_by: str | None = None
    stopped: bool = False
    reason: str | None = None


class VerificationInfo(BaseModel):
    status: str = "not_requested"  # not_requested | prepared | unsupported | failed | integrity_failed
    mode: str | None = None
    enforcement: str | None = None  # read_only_tools | sdk_tool_policy | os:<mechanism>
    copy_path: str | None = None
    evidence_path: str | None = None
    snapshot_sha256: str | None = None
    commands: int = 0
    runs: int = 0
    max_runs: int | None = None
    official_unchanged: bool | None = None
    implementation_unchanged: bool | None = None
    unsupported_reason: str | None = None


class RepairInfo(BaseModel):
    enabled: bool = False
    max_rounds: int = 0
    rounds_used: int = 0
    stop_reason: str | None = None
    last_review_status: str | None = None


class ExecuteTaskResult(WorkerResult):
    usage: Usage | None = None
    output_truncated: bool = False
    omitted: dict[str, int] = Field(default_factory=dict)
    job_id: str
    status: str | None = None  # COMPLETED | BLOCKED | FAILED | None (input error)
    execution_completed: bool = False
    execution_session_id: str | None = None
    execution_session_confirmed: bool = False
    summary: str | None = None
    files_changed: list[str] = Field(default_factory=list)
    validation: list[str] = Field(default_factory=list)
    requested_model: str | None = None
    requested_effort: str | None = None
    reported_model: str | None = None
    reported_provider: str | None = None
    error: ErrorInfo | None = None


class ReviewTaskResult(WorkerResult):
    usage: Usage | None = None
    output_truncated: bool = False
    omitted: dict[str, int] = Field(default_factory=dict)
    job_id: str
    status: str | None = None  # PASS | FAIL | FAILED | None (input error)
    review_session_id: str | None = None
    review_session_confirmed: bool = False
    summary: str | None = None
    # False when the review did not complete (timeout/transport/provider/
    # protocol error or input error); then unmet_criteria/evidence are null.
    # A completed PASS/FAIL keeps both arrays as before.
    review_completed: bool = False
    unmet_criteria: list[str] | None = None
    evidence: list[str] | None = None
    requested_model: str | None = None
    requested_effort: str | None = None
    reported_model: str | None = None
    reported_provider: str | None = None
    verification: VerificationInfo | None = None
    error: ErrorInfo | None = None


class ContinueTaskResult(WorkerResult):
    usage: Usage | None = None
    output_truncated: bool = False
    omitted: dict[str, int] = Field(default_factory=dict)
    job_id: str
    status: str | None = None  # COMPLETED | BLOCKED | FAILED
    execution_completed: bool = False
    execution_session_id: str | None = None
    execution_session_confirmed: bool = False
    summary: str | None = None
    files_changed: list[str] = Field(default_factory=list)
    validation: list[str] = Field(default_factory=list)
    requested_model: str | None = None
    requested_effort: str | None = None
    reported_model: str | None = None
    reported_provider: str | None = None
    error: ErrorInfo | None = None


class RunJobResult(BaseModel):
    """Combined execute (+optional bounded repair/review) result for run_job."""
    job_id: str
    execution: ExecuteTaskResult
    review: ReviewTaskResult | None = None
    status: str | None = None  # COMPLETED | EXECUTION_INCOMPLETE | REVIEW_FAILED | REVIEW_INCOMPLETE | BLOCKED | FAILED
    # Additive per-stage mirrors of the nested result statuses.
    execution_status: str | None = None
    review_status: str | None = None
    repair: RepairInfo | None = None
    budget: BudgetInfo | None = None
    error: ErrorInfo | None = None


class JobStatusResult(BaseModel):
    """Persisted job state for post-timeout recovery (no Claude call)."""
    @model_validator(mode="before")
    @classmethod
    def bound_legacy(cls, value):
        if isinstance(value, dict):
            value = dict(value)
            for stage in ("execution", "review"):
                summary = value.get(stage + "_summary")
                if isinstance(summary, str) and len(summary) > 3000:
                    value[stage + "_summary"] = summary[:3000]
                    value["output_truncated"] = True
                    value.setdefault("omitted", {})[stage + "_summary_chars"] = len(summary) - 3000
        return value

    output_truncated: bool = False
    omitted: dict[str, int] = Field(default_factory=dict)
    job_id: str
    found: bool = False
    cursor: int = 0
    usage: JobUsage | None = None
    execution_result: ExecuteTaskResult | None = None
    review_result: ReviewTaskResult | None = None
    status: str | None = None
    execution_status: str | None = None
    review_status: str | None = None
    execution_session_id: str | None = None
    execution_session_confirmed: bool = False
    review_session_id: str | None = None
    review_session_confirmed: bool = False
    execution_summary: str | None = None
    review_summary: str | None = None
    execution_error: ErrorInfo | None = None
    review_error: ErrorInfo | None = None
    execution_meta: StageMeta | None = None
    review_meta: StageMeta | None = None
    activity: ActivityInfo | None = None
    budget: BudgetInfo | None = None
    cancel: CancelInfo | None = None
    repair: RepairInfo | None = None
    verification: VerificationInfo | None = None
    created_at: float | None = None
    updated_at: float | None = None
    error: ErrorInfo | None = None


class WaitJobResult(BaseModel):
    """Compact bounded wait result. A timeout/silence is not cancellation."""
    job_id: str
    found: bool = False
    changed: bool = False
    terminal: bool = False
    timed_out: bool = False
    cursor: int = 0
    status: str | None = None
    execution_status: str | None = None
    review_status: str | None = None
    activity: ActivityInfo | None = None
    budget: BudgetInfo | None = None
    cancel: CancelInfo | None = None
    repair: RepairInfo | None = None
    execution_result: ExecuteTaskResult | None = None
    review_result: ReviewTaskResult | None = None
    error: ErrorInfo | None = None


class CancelJobResult(BaseModel):
    """Cancel request state; ``stopped`` is true only after owner cleanup/ack."""
    job_id: str
    request_id: str | None = None
    stage: str | None = None
    state: str | None = None
    requested: bool = False
    acknowledged: bool = False
    stopped: bool = False
    owner_alive: bool | None = None
    cursor: int = 0
    status: str | None = None
    activity: ActivityInfo | None = None
    error: ErrorInfo | None = None


class RunJobsResult(BaseModel):
    results: list[RunJobResult] = Field(default_factory=list)
    error: ErrorInfo | None = None


class PingResult(BaseModel):
    ok: bool = True
    pid: int = 0
    version: str = ""
    sdk_version: str = ""
    cli_path: str | None = None
    cli_version: str | None = None
    max_buffer_size: int = 0
    wait_max_sec: int = 30
    verification_tool_policy: bool = True
    verification_os_isolation: str | None = None
