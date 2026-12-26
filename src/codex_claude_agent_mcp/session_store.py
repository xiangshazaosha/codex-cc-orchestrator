"""SQLite-backed persistent state for jobs and Claude sessions.

Design goals (spec §15):

* Survives MCP server process exit so sessions can be resumed later.
* Tolerates **multiple MCP server processes** touching the same DB file at
  once (different Codex threads each spawn their own STDIO subprocess).

Multi-process safety is achieved with:

* ``PRAGMA journal_mode=WAL`` — concurrent readers + one writer.
* ``PRAGMA busy_timeout`` — wait instead of raising SQLITE_BUSY on contention.
* ``BEGIN IMMEDIATE`` for writes — acquire the write lock up front.
* ``UNIQUE`` on ``job_id`` — duplicate job submission is a structured error.

All access is funneled through an :class:`asyncio.Lock` *within* one process,
so the single sqlite3 connection is never used concurrently on the event loop.
Cross-process coordination is handled by SQLite itself.
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import time
from pathlib import Path
from typing import Any

from .errors import CANCELLED, OWNER_LOST, MCPError, SESSION_MISMATCH, STATE_STORE_ERROR
from .logging import get_logger
from .usage import Usage, aggregate_usage

log = get_logger("session_store")

_SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    job_id                TEXT    PRIMARY KEY,
    task                  TEXT    NOT NULL,
    acceptance_json       TEXT    NOT NULL DEFAULT '[]',
    cwd                   TEXT    NOT NULL,
    project_root          TEXT,
    status                TEXT    NOT NULL,
    execution_status      TEXT,
    review_status         TEXT,
    execution_session_id  TEXT,
    execution_session_confirmed INTEGER NOT NULL DEFAULT 0,
    review_session_id     TEXT,
    review_session_confirmed INTEGER NOT NULL DEFAULT 0,
    execution_summary     TEXT,
    review_summary        TEXT,
    execution_error_json  TEXT,
    review_error_json     TEXT,
    created_at            REAL    NOT NULL,
    updated_at            REAL    NOT NULL
);
CREATE TABLE IF NOT EXISTS invocations (
    invocation_id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL REFERENCES jobs(job_id),
    stage TEXT NOT NULL,
    operation TEXT NOT NULL,
    session_id TEXT NOT NULL,
    owner_id TEXT,
    started_at REAL NOT NULL,
    finished_at REAL,
    status TEXT NOT NULL,
    usage_json TEXT
);
CREATE INDEX IF NOT EXISTS invocations_job ON invocations(job_id, started_at);
CREATE TABLE IF NOT EXISTS cancel_requests (
    job_id          TEXT PRIMARY KEY,
    request_id      TEXT NOT NULL,
    stage           TEXT NOT NULL,
    requested_at    REAL NOT NULL,
    requested_by    TEXT,
    owner_id        TEXT,
    state           TEXT NOT NULL,
    acknowledged_at REAL,
    acknowledged_by TEXT,
    result_json     TEXT
);
"""

# Additive, backward-compatible migrations for databases created by an older
# server version. ``project_root`` stays NULL for pre-existing jobs, which keeps
# them on the legacy ALLOWED_PROJECT_ROOTS authorization basis; a job never
# switches root afterwards (the column is not writable via ``update_fields``).
# Stage statuses separate completed verdicts from INCOMPLETE transport/protocol
# outcomes and are recorded alongside the aggregate job status.
_MIGRATIONS: tuple[tuple[str, str], ...] = (
    ("owner_id", "ALTER TABLE jobs ADD COLUMN owner_id TEXT;"),
    ("execution_result_json", "ALTER TABLE jobs ADD COLUMN execution_result_json TEXT;"),
    ("review_result_json", "ALTER TABLE jobs ADD COLUMN review_result_json TEXT;"),
    ("project_root", "ALTER TABLE jobs ADD COLUMN project_root TEXT;"),
    ("execution_status", "ALTER TABLE jobs ADD COLUMN execution_status TEXT;"),
    ("review_status", "ALTER TABLE jobs ADD COLUMN review_status TEXT;"),
    ("execution_session_confirmed", "ALTER TABLE jobs ADD COLUMN execution_session_confirmed INTEGER NOT NULL DEFAULT 0;"),
    ("review_session_confirmed", "ALTER TABLE jobs ADD COLUMN review_session_confirmed INTEGER NOT NULL DEFAULT 0;"),
    ("execution_error_json", "ALTER TABLE jobs ADD COLUMN execution_error_json TEXT;"),
    ("review_error_json", "ALTER TABLE jobs ADD COLUMN review_error_json TEXT;"),
    ("revision", "ALTER TABLE jobs ADD COLUMN revision INTEGER NOT NULL DEFAULT 0;"),
    ("activity_json", "ALTER TABLE jobs ADD COLUMN activity_json TEXT;"),
    ("workflow_json", "ALTER TABLE jobs ADD COLUMN workflow_json TEXT;"),
    ("verification_json", "ALTER TABLE jobs ADD COLUMN verification_json TEXT;"),
    ("execution_meta_json", "ALTER TABLE jobs ADD COLUMN execution_meta_json TEXT;"),
    ("review_meta_json", "ALTER TABLE jobs ADD COLUMN review_meta_json TEXT;"),
    ("stage_deadline_at", "ALTER TABLE jobs ADD COLUMN stage_deadline_at REAL;"),
    ("soft_deadline_at", "ALTER TABLE jobs ADD COLUMN soft_deadline_at REAL;"),
    ("budget_exhausted", "ALTER TABLE jobs ADD COLUMN budget_exhausted INTEGER NOT NULL DEFAULT 0;"),
    ("soft_budget_exceeded", "ALTER TABLE jobs ADD COLUMN soft_budget_exceeded INTEGER NOT NULL DEFAULT 0;"),
    ("active_stage", "ALTER TABLE jobs ADD COLUMN active_stage TEXT;"),
)


def _apply_migrations(conn: sqlite3.Connection) -> None:
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(jobs);")}
    added_execution_confirmation = "execution_session_confirmed" not in columns
    added_review_confirmation = "review_session_confirmed" not in columns
    for column, ddl in _MIGRATIONS:
        if column not in columns:
            conn.execute(ddl)
            log.info("session store migration: added jobs.%s", column)
    # Legacy ids were written only after the SDK returned them, so they are
    # safe to mark confirmed. Newly preallocated ids remain unconfirmed until
    # the stream echoes them.
    if added_execution_confirmation:
        conn.execute(
            "UPDATE jobs SET execution_session_confirmed = 1 "
            "WHERE execution_session_id IS NOT NULL AND execution_session_id <> '';"
        )
    if added_review_confirmation:
        conn.execute(
            "UPDATE jobs SET review_session_confirmed = 1 "
            "WHERE review_session_id IS NOT NULL AND review_session_id <> '';"
        )


class SessionStore:
    """Async wrapper around a multi-process-safe SQLite database."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = asyncio.Lock()
        self._conn: sqlite3.Connection | None = None

    @staticmethod
    async def _thread(func, *args):
        task = asyncio.create_task(asyncio.to_thread(func, *args))
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            # Keep the sqlite connection locked until the outstanding operation
            # finishes; cancellation cannot abandon a still-writing thread.
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    continue
            task.result()
            raise

    # -- lifecycle -----------------------------------------------------------

    async def init(self) -> None:
        def _open() -> sqlite3.Connection:
            conn = sqlite3.connect(
                str(self.db_path),
                timeout=30.0,           # busy_timeout equivalent
                isolation_level=None,   # autocommit; we manage txns manually
                check_same_thread=False,
            )
            try:
                conn.execute("PRAGMA journal_mode=WAL;")
            except sqlite3.Error as exc:
                conn.close()
                raise
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA busy_timeout=30000;")
            conn.execute("PRAGMA foreign_keys=ON;")
            conn.row_factory = sqlite3.Row  # name-keyed rows, immune to column order
            conn.executescript(_SCHEMA)
            # Serialize PRAGMA inspection + ALTER across simultaneous upgrades.
            conn.execute("BEGIN IMMEDIATE;")
            try:
                _apply_migrations(conn)
                conn.execute("COMMIT;")
            except BaseException:
                conn.execute("ROLLBACK;")
                conn.close()
                raise
            return conn

        def open_with_retry():
            # Windows can briefly retain a killed process's WAL mapping, making
            # recovery truncation fail. Retry only this verified open-time
            # failure with a fresh connection; never replay arbitrary writes.
            for attempt in range(4):
                try:
                    return _open()
                except sqlite3.OperationalError as exc:
                    if os.name != "nt" or getattr(exc, "sqlite_errorname", "") != "SQLITE_IOERR_TRUNCATE" or attempt == 3:
                        raise
                    time.sleep(0.1 * (attempt + 1))

        async with self._lock:
            self._conn = await self._thread(open_with_retry)
        log.info("session store ready: %s", self.db_path)

    async def close(self) -> None:
        async with self._lock:
            if self._conn is not None:
                await self._thread(self._conn.close)
                self._conn = None

    @property
    def conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise MCPError(STATE_STORE_ERROR, "session store not initialized")
        return self._conn

    # -- helpers -------------------------------------------------------------

    @staticmethod
    def _now() -> float:
        return time.time()

    @staticmethod
    def _row_to_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
        if row is None:
            return None
        # sqlite3.Row maps by column *name*, so future schema migrations that
        # add/reorder columns cannot silently mis-map fields (the old positional
        # zip against a hardcoded tuple would truncate at the shortest side).
        d = dict(row)
        d["acceptance"] = json.loads(d.pop("acceptance_json"))
        for field in (
            "execution_error_json", "review_error_json", "execution_result_json",
            "review_result_json", "activity_json", "workflow_json",
            "verification_json", "execution_meta_json", "review_meta_json",
        ):
            raw = d.pop(field, None)
            d[field.removesuffix("_json")] = json.loads(raw) if raw else None
        d["execution_session_confirmed"] = bool(d.get("execution_session_confirmed"))
        d["review_session_confirmed"] = bool(d.get("review_session_confirmed"))
        d["budget_exhausted"] = bool(d.get("budget_exhausted"))
        d["soft_budget_exceeded"] = bool(d.get("soft_budget_exceeded"))
        d["revision"] = int(d.get("revision") or 0)
        return d

    # -- operations ----------------------------------------------------------

    async def create_job(
        self,
        job_id: str,
        task: str,
        acceptance: list[str],
        cwd: str,
        status: str = "QUEUED",
        project_root: str | None = None,
        execution_status: str | None = None,
        review_status: str | None = None,
        execution_session_id: str | None = None,
        review_session_id: str | None = None,
        owner_id: str | None = None,
        workflow: dict[str, Any] | None = None,
        soft_deadline_at: float | None = None,
        active_stage: str | None = None,
    ) -> dict[str, Any]:
        """Insert a new job. Raises MCPError(STATE_STORE_ERROR) on duplicate job_id.

        ``project_root`` is the resolved job-scoped authorization root supplied by
        the caller; ``None`` means the legacy ALLOWED_PROJECT_ROOTS basis. It is
        persisted for the life of the job and is intentionally not updatable.
        ``workflow`` is compact deterministic bookkeeping (budgets/repair), never
        a transcript.
        """
        now = self._now()
        activity = json.dumps({"phase": "queued", "last_event_at": now})

        def _do() -> dict[str, Any]:
            conn = self.conn
            try:
                conn.execute("BEGIN IMMEDIATE;")
                conn.execute(
                    """INSERT INTO jobs
                       (job_id, task, acceptance_json, cwd, project_root, status,
                        execution_status, review_status,
                        execution_session_id, review_session_id,
                        execution_summary, review_summary,
                        execution_error_json, review_error_json,
                        revision, activity_json, workflow_json, soft_deadline_at,
                        active_stage, created_at, updated_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, NULL,
                               1, ?, ?, ?, ?, ?, ?);""",
                    (
                        job_id, task, json.dumps(acceptance), cwd, project_root,
                        status, execution_status, review_status,
                        execution_session_id, review_session_id,
                        activity, json.dumps(workflow) if workflow else None,
                        soft_deadline_at, active_stage, now, now,
                    ),
                )
                conn.execute("UPDATE jobs SET owner_id = ? WHERE job_id = ?", (owner_id, job_id))
                conn.execute("COMMIT;")
            except sqlite3.IntegrityError as exc:
                conn.execute("ROLLBACK;")
                raise MCPError(
                    STATE_STORE_ERROR,
                    f"duplicate job_id: {job_id}",
                    retryable=False,
                    details={"job_id": job_id},
                ) from exc
            except Exception as exc:
                try:
                    conn.execute("ROLLBACK;")
                except sqlite3.Error:
                    pass
                raise MCPError(STATE_STORE_ERROR, f"create_job failed: {exc}") from exc
            return {
                "job_id": job_id, "task": task, "acceptance": acceptance,
                "cwd": cwd, "project_root": project_root, "status": status,
                "execution_status": execution_status, "review_status": review_status,
                "execution_session_id": execution_session_id,
                "execution_session_confirmed": False,
                "review_session_id": review_session_id,
                "review_session_confirmed": False,
                "execution_summary": None, "review_summary": None,
                "execution_error": None, "review_error": None,
                "revision": 1, "activity": json.loads(activity),
                "workflow": workflow, "verification": None,
                "execution_meta": None, "review_meta": None,
                "stage_deadline_at": None, "soft_deadline_at": soft_deadline_at,
                "budget_exhausted": False, "soft_budget_exceeded": False,
                "active_stage": active_stage,
                "created_at": now, "updated_at": now,
            }

        async with self._lock:
            return await self._thread(_do)

    async def get_job(self, job_id: str) -> dict[str, Any] | None:
        def _do() -> dict[str, Any] | None:
            cur = self.conn.execute("SELECT * FROM jobs WHERE job_id = ?;", (job_id,))
            return self._row_to_dict(cur.fetchone())

        async with self._lock:
            return await self._thread(_do)

    async def update_fields(self, job_id: str, **fields: Any) -> None:
        """Update arbitrary columns and bump updated_at.

        ``task``, ``acceptance_json``, ``cwd`` and ``project_root`` are job
        identity: they are deliberately not updatable, so a persisted job can
        never switch its task package or its authorization root.
        """
        if not fields:
            return
        allowed = {
            "status", "execution_status", "review_status",
            "execution_session_id", "review_session_id",
            "execution_session_confirmed", "review_session_confirmed",
            "execution_summary", "review_summary",
            "execution_error_json", "review_error_json",
            "execution_result_json", "review_result_json",
            "activity_json", "workflow_json", "verification_json",
            "execution_meta_json", "review_meta_json",
            "stage_deadline_at", "soft_deadline_at",
            "budget_exhausted", "soft_budget_exceeded", "active_stage",
        }
        bad = set(fields) - allowed
        if bad:
            raise MCPError(STATE_STORE_ERROR, f"cannot update fields: {bad}")
        now = self._now()
        cols = ", ".join(f"{k} = ?" for k in fields)
        params: list[Any] = [*fields.values(), now, job_id]

        def _do() -> None:
            conn = self.conn
            try:
                conn.execute("BEGIN IMMEDIATE;")
                conn.execute(
                    f"UPDATE jobs SET {cols}, revision = revision + 1, updated_at = ? WHERE job_id = ?;",
                    params,
                )
                conn.execute("COMMIT;")
            except Exception as exc:
                try:
                    conn.execute("ROLLBACK;")
                except sqlite3.Error:
                    pass
                raise MCPError(STATE_STORE_ERROR, f"update_fields failed: {exc}") from exc

        async with self._lock:
            await self._thread(_do)

    async def transition_status(
        self,
        job_id: str,
        *,
        from_statuses: set[str] | frozenset[str],
        to_status: str,
        owner_id: str | None = None,
    ) -> bool:
        """Atomically claim a job state transition.

        The compare-and-set happens in SQLite, so it also protects against two
        independent STDIO server processes trying to review/resume the same job
        at once.  ``False`` means the job was missing or no longer had one of
        the expected source states.
        """
        if not from_statuses:
            raise MCPError(STATE_STORE_ERROR, "from_statuses must not be empty")
        now = self._now()
        expected = sorted(from_statuses)
        placeholders = ", ".join("?" for _ in expected)

        def _do() -> bool:
            conn = self.conn
            try:
                conn.execute("BEGIN IMMEDIATE;")
                cur = conn.execute(
                    f"""UPDATE jobs
                        SET status = ?, updated_at = ?, revision = revision + 1,
                            owner_id = COALESCE(?, owner_id)
                        WHERE job_id = ? AND status IN ({placeholders});""",
                    (to_status, now, owner_id, job_id, *expected),
                )
                conn.execute("COMMIT;")
                return cur.rowcount == 1
            except Exception as exc:
                try:
                    conn.execute("ROLLBACK;")
                except sqlite3.Error:
                    pass
                raise MCPError(STATE_STORE_ERROR, f"transition_status failed: {exc}") from exc

        async with self._lock:
            return await self._thread(_do)

    async def list_jobs(self) -> list[dict[str, Any]]:
        def _do() -> list[dict[str, Any]]:
            cur = self.conn.execute("SELECT * FROM jobs ORDER BY created_at ASC;")
            return [r for r in (self._row_to_dict(row) for row in cur.fetchall()) if r]

        async with self._lock:
            return await self._thread(_do)

    # -- convenience ---------------------------------------------------------

    async def mark_cancelled(self, job_id: str, expected_status: str, stage: str, owner_id: str) -> None:
        """One CAS transaction: do not expose INCOMPLETE before its evidence.

        Otherwise another process could resume between the status update and
        error update, and receive stale cancellation data from the old worker.
        """
        if stage not in {"execution", "review"}:
            raise MCPError(STATE_STORE_ERROR, "invalid cancellation stage")
        def cancel():
            conn = self.conn
            conn.execute("BEGIN IMMEDIATE;")
            try:
                row = conn.execute("SELECT * FROM jobs WHERE job_id=? AND status=? AND owner_id=?",
                                   (job_id, expected_status, owner_id)).fetchone()
                if row:
                    error = json.dumps({"code": CANCELLED, "message": f"{stage} request was cancelled",
                        "retryable": False, "details": {"stage": stage,
                        "session_id": row[f"{stage}_session_id"],
                        "session_confirmed": bool(row[f"{stage}_session_confirmed"])}})
                    conn.execute(f"UPDATE jobs SET status=?, {stage}_status='INCOMPLETE', "
                        f"{stage}_error_json=?, {stage}_result_json=NULL, active_stage=NULL, "
                        f"revision=revision+1, updated_at=? WHERE job_id=?",
                        (stage.upper() + "_INCOMPLETE", error, self._now(), job_id))
                conn.execute("COMMIT;")
            except BaseException:
                conn.execute("ROLLBACK;")
                raise
        async with self._lock:
            await self._thread(cancel)

    async def start_invocation(self, invocation_id: str, job_id: str, stage: str,
                               operation: str, session_id: str, owner_id: str) -> None:
        async with self._lock:
            await self._thread(self.conn.execute,
                "INSERT INTO invocations VALUES (?, ?, ?, ?, ?, ?, ?, NULL, 'RUNNING', NULL)",
                (invocation_id, job_id, stage, operation, session_id, owner_id, self._now()))

    async def finish_invocation(self, invocation_id: str, status: str, usage: Usage | None) -> None:
        async with self._lock:
            await self._thread(self.conn.execute,
                "UPDATE invocations SET finished_at=?, status=?, usage_json=? "
                "WHERE invocation_id=? AND status='RUNNING'",
                (self._now(), status, usage.model_dump_json() if usage else None, invocation_id))

    async def get_invocations(self, job_id: str) -> list[dict]:
        def read():
            rows = self.conn.execute(
                "SELECT * FROM invocations WHERE job_id=? ORDER BY started_at, invocation_id", (job_id,))
            result = []
            for row in rows:
                item = dict(row)
                raw = item.pop("usage_json")
                item["usage"] = json.loads(raw) if raw else None
                result.append(item)
            return result
        async with self._lock:
            return await self._thread(read)

    async def get_usage(self, job_id: str):
        return aggregate_usage(await self.get_invocations(job_id))

    # -- compact observation / cancellation ---------------------------------

    async def record_activity(
        self,
        job_id: str,
        activity: dict[str, Any],
        *,
        stage_deadline_at: float | None = None,
        soft_deadline_at: float | None = None,
        active_stage: str | None = None,
    ) -> None:
        """Persist only compact, structured SDK activity (never transcript text)."""
        fields: dict[str, Any] = {"activity_json": json.dumps(activity)}
        if stage_deadline_at is not None:
            fields["stage_deadline_at"] = stage_deadline_at
        if soft_deadline_at is not None:
            fields["soft_deadline_at"] = soft_deadline_at
        if active_stage is not None:
            fields["active_stage"] = active_stage
        await self.update_fields(job_id, **fields)

    async def get_cancel_request(self, job_id: str) -> dict[str, Any] | None:
        def _do():
            row = self.conn.execute(
                "SELECT * FROM cancel_requests WHERE job_id=?;", (job_id,)
            ).fetchone()
            if row is None:
                return None
            item = dict(row)
            raw = item.pop("result_json", None)
            item["result"] = json.loads(raw) if raw else None
            return item

        async with self._lock:
            return await self._thread(_do)

    async def has_pending_cancel(self, job_id: str) -> bool:
        def _do() -> bool:
            row = self.conn.execute(
                "SELECT 1 FROM cancel_requests WHERE job_id=? AND state='REQUESTED';",
                (job_id,),
            ).fetchone()
            return row is not None

        async with self._lock:
            return await self._thread(_do)

    async def request_cancel(
        self, job_id: str, stage: str, request_id: str, requested_by: str | None,
        owner_id: str | None,
    ) -> dict[str, Any]:
        """Idempotently record a cancellation request; the owner performs it.

        The request never changes job status. A previously acknowledged record
        for the same job is replaced by a fresh request if the job is active
        again, so stale acknowledgement can never be mistaken for a new stop.
        """
        now = self._now()

        def _do() -> dict[str, Any]:
            conn = self.conn
            try:
                conn.execute("BEGIN IMMEDIATE;")
                row = conn.execute(
                    "SELECT * FROM cancel_requests WHERE job_id=?;", (job_id,)
                ).fetchone()
                if row is not None and row["state"] == "REQUESTED":
                    conn.execute("COMMIT;")
                    return dict(row)
                conn.execute(
                    """INSERT INTO cancel_requests
                       (job_id, request_id, stage, requested_at, requested_by,
                        owner_id, state, acknowledged_at, acknowledged_by, result_json)
                       VALUES (?, ?, ?, ?, ?, ?, 'REQUESTED', NULL, NULL, NULL)
                       ON CONFLICT(job_id) DO UPDATE SET
                         request_id=excluded.request_id, stage=excluded.stage,
                         requested_at=excluded.requested_at,
                         requested_by=excluded.requested_by,
                         owner_id=excluded.owner_id, state='REQUESTED',
                         acknowledged_at=NULL, acknowledged_by=NULL, result_json=NULL;""",
                    (job_id, request_id, stage, now, requested_by, owner_id),
                )
                conn.execute(
                    "UPDATE jobs SET revision=revision+1, updated_at=? WHERE job_id=?;",
                    (now, job_id),
                )
                conn.execute("COMMIT;")
                return {
                    "job_id": job_id, "request_id": request_id, "stage": stage,
                    "requested_at": now, "requested_by": requested_by,
                    "owner_id": owner_id, "state": "REQUESTED",
                    "acknowledged_at": None, "acknowledged_by": None,
                    "result": None,
                }
            except Exception as exc:
                try:
                    conn.execute("ROLLBACK;")
                except sqlite3.Error:
                    pass
                raise MCPError(STATE_STORE_ERROR, f"request_cancel failed: {exc}") from exc

        async with self._lock:
            return await self._thread(_do)

    async def pending_cancellations(self, owner_id: str) -> list[dict[str, Any]]:
        """Requests that belong to this process and still have active work.

        A terminal job status can still carry a RUNNING combined workflow (for
        example COMPLETED after repair, before the fresh review); cancellation
        must reach that owner too.
        """
        def _do():
            rows = self.conn.execute(
                """SELECT c.*, j.status AS job_status, j.owner_id AS job_owner,
                          j.active_stage AS active_stage, j.revision AS revision,
                          j.workflow_json AS workflow_json
                   FROM cancel_requests c JOIN jobs j ON j.job_id=c.job_id
                   WHERE c.state='REQUESTED' AND j.owner_id=?;""",
                (owner_id,),
            ).fetchall()
            result = []
            active_statuses = {
                "QUEUED", "EXECUTING", "RESUMING_EXECUTION", "REVIEWING", "REPAIRING",
            }
            for row in rows:
                item = dict(row)
                raw_workflow = item.pop("workflow_json", None)
                try:
                    workflow = json.loads(raw_workflow) if raw_workflow else {}
                except (TypeError, ValueError):
                    workflow = {}
                if item["job_status"] not in active_statuses and workflow.get("workflow_status") != "RUNNING":
                    continue
                raw = item.pop("result_json", None)
                item["result"] = json.loads(raw) if raw else None
                item["workflow"] = workflow
                result.append(item)
            return result

        async with self._lock:
            return await self._thread(_do)

    async def acknowledge_cancel(
        self, job_id: str, request_id: str, acknowledged_by: str,
        result: dict[str, Any],
    ) -> bool:
        """CAS REQUESTED -> ACKNOWLEDGED. Only the worker that cleaned up acks."""
        now = self._now()

        def _do() -> bool:
            conn = self.conn
            try:
                conn.execute("BEGIN IMMEDIATE;")
                cur = conn.execute(
                    """UPDATE cancel_requests
                       SET state='ACKNOWLEDGED', acknowledged_at=?, acknowledged_by=?,
                           result_json=?
                       WHERE job_id=? AND request_id=? AND state='REQUESTED';""",
                    (now, acknowledged_by, json.dumps(result), job_id, request_id),
                )
                if cur.rowcount == 1:
                    conn.execute(
                        "UPDATE jobs SET revision=revision+1, updated_at=? WHERE job_id=?;",
                        (now, job_id),
                    )
                conn.execute("COMMIT;")
                return cur.rowcount == 1
            except Exception as exc:
                try:
                    conn.execute("ROLLBACK;")
                except sqlite3.Error:
                    pass
                raise MCPError(STATE_STORE_ERROR, f"acknowledge_cancel failed: {exc}") from exc

        async with self._lock:
            return await self._thread(_do)

    async def acknowledge_owner_cancels(self, owner_id: str, result: dict[str, Any]) -> int:
        """On clean shutdown, acknowledge this owner's requests after cleanup."""
        now = self._now()

        def _do() -> int:
            conn = self.conn
            try:
                conn.execute("BEGIN IMMEDIATE;")
                requested = [
                    row["job_id"] for row in conn.execute(
                        "SELECT job_id FROM cancel_requests "
                        "WHERE state='REQUESTED' AND owner_id=?;",
                        (owner_id,),
                    ).fetchall()
                ]
                cur = conn.execute(
                    """UPDATE cancel_requests SET state='ACKNOWLEDGED',
                       acknowledged_at=?, acknowledged_by=?, result_json=?
                       WHERE state='REQUESTED' AND owner_id=?""",
                    (now, owner_id, json.dumps(result), owner_id),
                )
                for job_id in requested:
                    conn.execute(
                        "UPDATE jobs SET revision=revision+1, updated_at=? WHERE job_id=?;",
                        (now, job_id),
                    )
                conn.execute("COMMIT;")
                return cur.rowcount
            except Exception as exc:
                try:
                    conn.execute("ROLLBACK;")
                except sqlite3.Error:
                    pass
                raise MCPError(STATE_STORE_ERROR, f"acknowledge_owner_cancels failed: {exc}") from exc

        async with self._lock:
            return await self._thread(_do)

    async def reconcile(self, is_dead, *, owner_id: str | None = None) -> None:
        """Atomically interrupt only owners proven gone (or our shutdown owner).

        Legacy NULL owners cannot be proven dead: leave them untouched rather
        than corrupting work in an older, simultaneously running MCP server.
        """
        def recover():
            conn = self.conn
            conn.execute("BEGIN IMMEDIATE;")
            try:
                rows = conn.execute("SELECT job_id, status, owner_id FROM jobs WHERE status IN "
                    "('QUEUED','EXECUTING','RESUMING_EXECUTION','REVIEWING')").fetchall()
                now = self._now()
                for row in rows:
                    owner = row["owner_id"]
                    if not owner or not (owner == owner_id or is_dead(owner)):
                        continue
                    stage = "review" if row["status"] == "REVIEWING" else "execution"
                    error = json.dumps({"code": CANCELLED if owner == owner_id else OWNER_LOST,
                        "message": "MCP execution owner stopped; task did not complete",
                        "retryable": False, "details": {"stage": stage}})
                    conn.execute(f"UPDATE jobs SET status=?, {stage}_status='INCOMPLETE', "
                        f"{stage}_error_json=?, {stage}_result_json=NULL, active_stage=NULL, "
                        f"revision=revision+1, updated_at=? WHERE job_id=?",
                        (stage.upper() + "_INCOMPLETE", error, now, row["job_id"]))
                    conn.execute("UPDATE invocations SET status='INCOMPLETE', finished_at=? "
                        "WHERE job_id=? AND owner_id=? AND status='RUNNING'", (now, row["job_id"], owner))
                    # A pending cancellation for a proven-dead owner can be
                    # resolved safely only after the job is terminal. The record
                    # says it was recovery, not the dead owner, that resolved it.
                    conn.execute(
                        "UPDATE cancel_requests SET state='ACKNOWLEDGED', acknowledged_at=?, "
                        "acknowledged_by='recovery', result_json=? "
                        "WHERE job_id=? AND state='REQUESTED' AND owner_id=?",
                        (now, json.dumps({"reason": "owner_stopped", "resolved_by": "recovery",
                                          "job_status": stage.upper() + "_INCOMPLETE"}),
                         row["job_id"], owner),
                    )
                # A combined workflow on a proven-dead owner can never finish;
                # record that honestly instead of leaving waiters non-terminal.
                workflows = conn.execute(
                    "SELECT job_id, status, review_status, workflow_json, owner_id FROM jobs "
                    "WHERE workflow_json IS NOT NULL;"
                ).fetchall()
                for row in workflows:
                    owner = row["owner_id"]
                    if not owner or not (owner == owner_id or is_dead(owner)):
                        continue
                    try:
                        workflow = json.loads(row["workflow_json"])
                    except (TypeError, ValueError):
                        continue
                    if workflow.get("workflow_status") != "RUNNING":
                        continue
                    workflow["workflow_status"] = "DONE"
                    workflow.setdefault("repair_stop_reason", "owner_stopped")
                    if (
                        row["status"] == "COMPLETED"
                        and workflow.get("review_requested")
                        and row["review_status"] != "PASS"
                    ):
                        # Execution completed but the requested review never
                        # produced a PASS; do not leave a false COMPLETED job.
                        error = json.dumps({
                            "code": OWNER_LOST,
                            "message": "review did not start before its MCP owner stopped",
                            "retryable": False,
                            "details": {"stage": "review"},
                        })
                        conn.execute(
                            "UPDATE jobs SET status='REVIEW_INCOMPLETE', review_status='INCOMPLETE', "
                            "review_error_json=?, active_stage=NULL, workflow_json=?, "
                            "revision=revision+1, updated_at=? WHERE job_id=?;",
                            (error, json.dumps(workflow), now, row["job_id"]),
                        )
                    else:
                        conn.execute(
                            "UPDATE jobs SET workflow_json=?, revision=revision+1, updated_at=? "
                            "WHERE job_id=?;",
                            (json.dumps(workflow), now, row["job_id"]),
                        )
                    # No active worker can remain for this proven-dead owner;
                    # resolve a pending cancellation only after the workflow
                    # bookkeeping has become terminal.
                    conn.execute(
                        "UPDATE cancel_requests SET state='ACKNOWLEDGED', acknowledged_at=?, "
                        "acknowledged_by='recovery', result_json=? "
                        "WHERE job_id=? AND state='REQUESTED' AND owner_id=?;",
                        (now, json.dumps({"reason": "owner_stopped", "resolved_by": "recovery",
                                          "workflow_finalized": True, "stopped": True}),
                         row["job_id"], owner),
                    )
                conn.execute("COMMIT;")
            except BaseException:
                conn.execute("ROLLBACK;")
                raise
        async with self._lock:
            await self._thread(recover)

    async def confirm_session(self, job_id: str, kind: str, session_id: str) -> None:
        """Confirm that the stream echoed this job's preallocated session id."""
        if kind not in {"execution", "review"}:
            raise MCPError(STATE_STORE_ERROR, f"invalid session kind: {kind}")
        id_field = f"{kind}_session_id"
        confirmed_field = f"{kind}_session_confirmed"
        now = self._now()

        def _do() -> None:
            conn = self.conn
            try:
                conn.execute("BEGIN IMMEDIATE;")
                cur = conn.execute(
                    f"""UPDATE jobs SET {confirmed_field} = 1, revision = revision + 1,
                        updated_at = ? WHERE job_id = ? AND {id_field} = ?;""",
                    (now, job_id, session_id),
                )
                if cur.rowcount != 1:
                    conn.execute("ROLLBACK;")
                    raise MCPError(
                        SESSION_MISMATCH,
                        f"observed {kind} session does not match the persisted job",
                        details={"job_id": job_id, "session_id": session_id},
                    )
                conn.execute("COMMIT;")
            except MCPError:
                raise
            except Exception as exc:
                try:
                    conn.execute("ROLLBACK;")
                except sqlite3.Error:
                    pass
                raise MCPError(STATE_STORE_ERROR, f"confirm_session failed: {exc}") from exc

        async with self._lock:
            await self._thread(_do)

    async def set_execution_session(
        self, job_id: str, session_id: str | None, status: str,
        summary: str | None, *, execution_status: str | None = None,
        session_confirmed: bool | None = None, error: dict[str, Any] | None = None,
        result: dict[str, Any] | None = None,
        meta: dict[str, Any] | None = None,
    ) -> None:
        """Persist the execution stage outcome: session id, stage and job status, summary."""
        fields: dict[str, Any] = {
            "status": status,
            "execution_status": execution_status or status,
            "execution_summary": summary,
            "execution_error_json": json.dumps(error) if error else None,
            "execution_result_json": json.dumps(result) if result else None,
            "active_stage": None,
        }
        if session_id:
            fields["execution_session_id"] = session_id
        if session_confirmed is not None:
            fields["execution_session_confirmed"] = int(session_confirmed)
        if meta is not None:
            fields["execution_meta_json"] = json.dumps(meta)
        await self.update_fields(job_id, **fields)

    async def set_review_session(
        self, job_id: str, session_id: str | None, status: str, summary: str | None,
        review_status: str | None = None, *, session_confirmed: bool | None = None,
        error: dict[str, Any] | None = None,
        result: dict[str, Any] | None = None,
        meta: dict[str, Any] | None = None,
        verification: dict[str, Any] | None = None,
    ) -> None:
        """Persist the review stage outcome.

        ``review_status`` is PASS/FAIL/INCOMPLETE; ``status`` is
        the job-level mapping (COMPLETED/REVIEW_FAILED/REVIEW_INCOMPLETE/...).
        """
        fields: dict[str, Any] = {
            "status": status,
            "review_status": review_status,
            "review_summary": summary,
            "review_error_json": json.dumps(error) if error else None,
            "review_result_json": json.dumps(result) if result else None,
            "active_stage": None,
        }
        if session_id:
            fields["review_session_id"] = session_id
        if session_confirmed is not None:
            fields["review_session_confirmed"] = int(session_confirmed)
        if meta is not None:
            fields["review_meta_json"] = json.dumps(meta)
        if verification is not None:
            fields["verification_json"] = json.dumps(verification)
        await self.update_fields(job_id, **fields)
