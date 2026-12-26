"""Pinned, tool-enforced reviewer verification environment.

The reviewer never receives Bash. It reads and (within caller-declared test
paths) writes a disposable snapshot, and runs only caller-approved argv lists
through an in-process SDK MCP tool. A PreToolUse hook allows/denies every tool
call, so the boundary is enforced by the SDK permission layer rather than by
prompt wording alone. The official tree is hashed before and after; any change
is a hard integrity failure.

``strict`` mode additionally requires a real OS boundary for the approved test
commands (bubblewrap on Linux). It fails closed elsewhere instead of claiming
read-only inspection is runtime isolation.
"""
from __future__ import annotations

import asyncio
import fnmatch
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable

from .config import Config
from .errors import (
    BUDGET_EXHAUSTED,
    INVALID_ARGUMENT,
    MCPError,
    VERIFICATION_INTEGRITY,
    VERIFICATION_UNSUPPORTED,
)
from .logging import get_logger
from .models import VerificationSpec

log = get_logger("verification")

_COPY_IGNORE_DIRS = frozenset({
    ".git", ".hg", ".svn", ".venv", "venv", "node_modules", "__pycache__",
    ".pytest_cache", ".mypy_cache", ".ruff_cache", ".tox", ".nox",
    "dist", "build", "target", ".next", ".nuxt", ".idea", ".vscode",
    ".ssh", ".aws", ".gnupg", ".azure", ".docker", ".kube",
})
_COPY_IGNORE_FILES = ("*.pyc", "*.pyo", "*.so", "*.dll", "*.dylib", "*.log")
_SENSITIVE_NAMES = (
    ".env", ".env.*", "*.pem", "*.key", "*.p12", "*.pfx", "id_rsa*",
    "id_ed25519*", ".npmrc", ".pypirc", ".netrc", "credentials",
    "credentials.*", ".aws", ".ssh", "*.keystore", "*.jks",
)

# Tools the verification reviewer may call; everything else is denied.
_ALLOWED_READ = frozenset({"Read", "Grep", "Glob"})
_ALLOWED_WRITE = frozenset({"Write", "Edit"})
_VERIFY_TOOL = "mcp__verify__run"

HookCallback = Callable[[dict[str, Any], str | None, dict[str, Any]], Awaitable[dict[str, Any]]]


def os_isolation_mechanism() -> tuple[str | None, str | None]:
    """Return ``(mechanism, unsupported_reason)`` for strict OS isolation."""
    if sys.platform.startswith("linux"):
        bwrap = shutil.which("bwrap")
        if bwrap:
            return "bwrap", None
        return None, "bwrap is not installed; strict OS isolation is unavailable"
    return None, f"no supported OS sandbox on {sys.platform} (strict mode requires Linux bwrap)"


def _safe_component(value: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", value)[:80].strip("._")
    return cleaned or "job"


def _is_excluded_dir(name: str) -> bool:
    return name in _COPY_IGNORE_DIRS


def _is_sensitive(name: str) -> bool:
    return any(fnmatch.fnmatch(name, pattern) for pattern in _SENSITIVE_NAMES)


def _is_ignored_file(name: str, *, include_sensitive: bool) -> bool:
    if any(fnmatch.fnmatch(name, pattern) for pattern in _COPY_IGNORE_FILES):
        return True
    return not include_sensitive and _is_sensitive(name)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _manifest(root: Path, *, include_sensitive: bool, max_files: int) -> dict[str, dict[str, Any]]:
    """Hash a source tree without following symlinks."""
    result: dict[str, dict[str, Any]] = {}
    root = root.resolve()
    for current, dirs, files in os.walk(root, followlinks=False):
        dirs[:] = sorted(d for d in dirs if not _is_excluded_dir(d))
        current_path = Path(current)
        for name in sorted(files):
            path = current_path / name
            if path.is_symlink() or _is_ignored_file(name, include_sensitive=include_sensitive):
                continue
            if len(result) >= max_files:
                raise MCPError(
                    VERIFICATION_UNSUPPORTED,
                    f"verification snapshot exceeds {max_files} files",
                    details={"max_files": max_files},
                )
            try:
                stat = path.stat()
                result[path.relative_to(root).as_posix()] = {
                    "sha256": _sha256_file(path), "size": stat.st_size,
                }
            except OSError as exc:
                raise MCPError(
                    VERIFICATION_UNSUPPORTED,
                    f"cannot hash source file for verification: {exc}",
                    details={"file": str(path)},
                ) from exc
    return result


def _manifest_digest(manifest: dict[str, dict[str, Any]]) -> str:
    payload = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _copy_snapshot(
    source: Path, destination: Path, *, include_sensitive: bool, max_files: int,
) -> dict[str, dict[str, Any]]:
    """Copy a snapshot (no symlinks) and return the copied-tree manifest."""
    source = source.resolve()
    destination.mkdir(parents=True, exist_ok=False)
    manifest: dict[str, dict[str, Any]] = {}
    for current, dirs, files in os.walk(source, followlinks=False):
        dirs[:] = sorted(d for d in dirs if not _is_excluded_dir(d))
        current_path = Path(current)
        rel_dir = current_path.relative_to(source)
        target_dir = destination / rel_dir
        target_dir.mkdir(parents=True, exist_ok=True)
        # Do not copy symlinked directories (os.walk does not follow them, but
        # they would appear in dirs). Replace with a skipped marker only in logs.
        for name in sorted(files):
            source_file = current_path / name
            if source_file.is_symlink():
                continue
            if _is_ignored_file(name, include_sensitive=include_sensitive):
                continue
            if len(manifest) >= max_files:
                raise MCPError(
                    VERIFICATION_UNSUPPORTED,
                    f"verification snapshot exceeds {max_files} files",
                    details={"max_files": max_files},
                )
            target_file = target_dir / name
            shutil.copy2(source_file, target_file)
            rel = (rel_dir / name).as_posix()
            manifest[rel] = {
                "sha256": _sha256_file(target_file),
                "size": target_file.stat().st_size,
            }
    return manifest


def _inside(root: Path, raw: Any) -> Path | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        path = Path(raw)
        if not path.is_absolute():
            path = root / path
        resolved = path.resolve(strict=False)
        resolved.relative_to(root.resolve())
        return resolved
    except (OSError, ValueError):
        return None


def _matches_writable(relative: Path, patterns: list[str]) -> bool:
    value = relative.as_posix()
    return any(fnmatch.fnmatch(value, pattern) for pattern in patterns)


def _deny(reason: str) -> dict[str, Any]:
    return {
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "permissionDecision": "deny",
            "permissionDecisionReason": reason,
        }
    }


def _allow(reason: str = "verification policy") -> dict[str, Any]:
    return {
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "permissionDecision": "allow",
            "permissionDecisionReason": reason,
        }
    }


def build_pre_tool_hook(
    workspace: Path, writable_paths: list[str], command_count: int,
) -> HookCallback:
    """Deny every tool call that could leave the verification snapshot.

    This runs for every tool call; Bash and unknown tools are always denied.
    Write/Edit are confined to declared test paths inside the snapshot.
    """
    workspace = workspace.resolve()

    async def hook(input: dict[str, Any], tool_use_id: str | None, context: dict[str, Any]) -> dict[str, Any]:
        try:
            name = str(input.get("tool_name") or "")
            payload = input.get("tool_input") or {}
            if name == "StructuredOutput":
                return _allow("review verdict")
            if name in (_VERIFY_TOOL, "run"):
                index = payload.get("command_index")
                if type(index) is int and 0 <= index < command_count:
                    return _allow("approved verification command")
                return _deny("verification command index is not approved")
            if name in _ALLOWED_READ:
                raw = payload.get("file_path") or payload.get("path")
                if raw is None:
                    return _allow("snapshot cwd")
                if _inside(workspace, raw) is None:
                    return _deny("read is confined to the verification snapshot")
                pattern = payload.get("pattern")
                if isinstance(pattern, str) and (
                    Path(pattern).is_absolute() or ".." in Path(pattern).parts
                ):
                    return _deny("pattern may not escape the verification snapshot")
                return _allow("snapshot read")
            if name in _ALLOWED_WRITE:
                resolved = _inside(workspace, payload.get("file_path"))
                if resolved is None:
                    return _deny("write is confined to the verification snapshot")
                try:
                    relative = resolved.relative_to(workspace)
                except ValueError:  # pragma: no cover - guarded by _inside
                    return _deny("write is confined to the verification snapshot")
                if not _matches_writable(relative, writable_paths):
                    return _deny("path is not in verification.writable_paths")
                return _allow("declared test path")
            return _deny(f"tool {name!r} is not available to the verification reviewer")
        except Exception:
            # Policy errors must fail closed.
            return _deny("verification policy could not validate this tool call")

    return hook


def _sanitized_env(spec: VerificationSpec, temp_root: Path) -> dict[str, str]:
    """Do not inherit provider credentials or the caller's full environment."""
    home = temp_root / "home"
    tmp = temp_root / "tmp"
    home.mkdir(parents=True, exist_ok=True)
    tmp.mkdir(parents=True, exist_ok=True)
    env: dict[str, str] = {
        "PATH": os.environ.get("PATH", ""),
        "HOME": str(home),
        "USERPROFILE": str(home),
        "TEMP": str(tmp),
        "TMP": str(tmp),
        "TMPDIR": str(tmp),
        "PYTHONIOENCODING": "utf-8",
        "PYTHONUNBUFFERED": "1",
        "LANG": os.environ.get("LANG", "C.UTF-8"),
    }
    for key in ("SYSTEMROOT", "WINDIR", "COMSPEC", "PATHEXT", "NUMBER_OF_PROCESSORS"):
        value = os.environ.get(key)
        if value:
            env[key] = value
    env["UV_CACHE_DIR"] = str(temp_root / "uv-cache")
    env.update({str(k): str(v) for k, v in spec.env.items()})
    return env


def _tail(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    return "[truncated]\n" + text[-limit:]


@dataclass
class VerificationEnvironment:
    """One prepared reviewer snapshot with its evidence ledger."""

    config: Config
    spec: VerificationSpec
    source_root: Path
    workspace: Path
    evidence_dir: Path
    job_id: str
    review_session_id: str
    enforcement: str
    official_manifest: dict[str, dict[str, Any]] = field(default_factory=dict)
    snapshot_sha256: str = ""
    runs: int = 0
    command_runs: list[dict[str, Any]] = field(default_factory=list)
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    @property
    def commands(self) -> list[Any]:
        return list(self.spec.commands)

    def info(self, *, status: str | None = None) -> dict[str, Any]:
        return {
            "status": status or "prepared",
            "mode": self.spec.mode,
            "enforcement": self.enforcement,
            "copy_path": str(self.workspace),
            "evidence_path": str(self.evidence_dir),
            "snapshot_sha256": self.snapshot_sha256,
            "commands": len(self.spec.commands),
            "runs": self.runs,
            "max_runs": self.spec.max_runs,
            "official_unchanged": None,
            "implementation_unchanged": None,
            "unsupported_reason": None,
        }

    def _verify_manifests(self) -> tuple[bool, bool]:
        current = _manifest(
            self.source_root,
            include_sensitive=self.spec.include_sensitive,
            max_files=self.config.verification_max_files,
        )
        official_unchanged = current == self.official_manifest
        implementation_unchanged = True
        for relative, original in self.official_manifest.items():
            if _matches_writable(Path(relative), self.spec.writable_paths):
                continue  # the reviewer may change only declared test paths
            target = self.workspace / relative
            if not target.is_file() or target.is_symlink():
                implementation_unchanged = False
                break
            if _sha256_file(target) != original["sha256"]:
                implementation_unchanged = False
                break
        return official_unchanged, implementation_unchanged

    async def finalize(self) -> dict[str, Any]:
        official_unchanged, implementation_unchanged = await asyncio.to_thread(self._verify_manifests)
        info = self.info(status="prepared")
        info["official_unchanged"] = official_unchanged
        info["implementation_unchanged"] = implementation_unchanged
        if not official_unchanged or not implementation_unchanged:
            info["status"] = "integrity_failed"
        evidence = {
            "job_id": self.job_id,
            "review_session_id": self.review_session_id,
            "snapshot_sha256": self.snapshot_sha256,
            "official_unchanged": official_unchanged,
            "implementation_unchanged": implementation_unchanged,
            "runs": self.command_runs,
        }
        (self.evidence_dir / "verification.json").write_text(
            json.dumps(evidence, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        return info

    def integrity_error(self, info: dict[str, Any]) -> MCPError | None:
        if info.get("official_unchanged") is False:
            return MCPError(
                VERIFICATION_INTEGRITY,
                "official project changed during review; the pinned review is invalid",
                details={"copy_path": str(self.workspace), "evidence_path": str(self.evidence_dir)},
            )
        if info.get("implementation_unchanged") is False:
            return MCPError(
                VERIFICATION_INTEGRITY,
                "reviewer changed implementation files outside verification.writable_paths",
                details={"copy_path": str(self.workspace), "evidence_path": str(self.evidence_dir)},
            )
        return None

    def _argv(self, argv: list[str]) -> list[str]:
        if self.spec.mode != "strict":
            return argv
        mechanism, reason = os_isolation_mechanism()
        if mechanism != "bwrap":  # pragma: no cover - preparation already fails
            raise MCPError(VERIFICATION_UNSUPPORTED, reason or "OS isolation unavailable")
        bwrap = shutil.which("bwrap") or "bwrap"
        return [
            bwrap, "--die-with-parent", "--unshare-net",
            "--ro-bind", "/", "/",
            "--bind", str(self.workspace), str(self.workspace),
            "--tmpfs", "/tmp", "--dev", "/dev", "--proc", "/proc",
            "--chdir", str(self.workspace), "--",
            *argv,
        ]

    async def run_command(self, command_index: int, note: str | None = None) -> dict[str, Any]:
        """Run one caller-approved command; never a shell, never provider env."""
        if type(command_index) is not int or not 0 <= command_index < len(self.spec.commands):
            raise MCPError(INVALID_ARGUMENT, "command_index is not approved")
        async with self._lock:
            if self.runs >= self.spec.max_runs:
                raise MCPError(
                    BUDGET_EXHAUSTED,
                    f"verification command budget exhausted ({self.spec.max_runs})",
                    details={"max_runs": self.spec.max_runs},
                )
            self.runs += 1
            index = self.runs
        command = self.spec.commands[command_index]
        argv = self._argv(list(command.argv))
        env = _sanitized_env(self.spec, self.evidence_dir / "sandbox")
        started = time.monotonic()
        try:
            completed = await asyncio.to_thread(
                subprocess.run, argv, cwd=str(self.workspace), env=env,
                capture_output=True, timeout=command.timeout_sec,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
            exit_code = completed.returncode
            stdout = completed.stdout.decode("utf-8", "replace")
            stderr = completed.stderr.decode("utf-8", "replace")
        except subprocess.TimeoutExpired as exc:
            exit_code = -1
            stdout = (exc.stdout or b"").decode("utf-8", "replace") if isinstance(exc.stdout, bytes) else str(exc.stdout or "")
            stderr = f"verification command timed out after {command.timeout_sec}s"
        except OSError as exc:
            exit_code = -1
            stdout = ""
            stderr = f"could not start verification command: {exc}"
        duration_ms = int((time.monotonic() - started) * 1000)
        record = {
            "run": index, "command_index": command_index, "label": command.label,
            "exit_code": exit_code, "duration_ms": duration_ms,
            "note": (note or "")[:500],
        }
        self.command_runs.append(record)
        log_path = self.evidence_dir / f"run-{index:03d}-{_safe_component(command.label)}.log"
        limit = self.config.verification_max_log_bytes
        with log_path.open("w", encoding="utf-8", errors="replace") as handle:
            handle.write(f"# {command.label} exit={exit_code} duration_ms={duration_ms}\n")
            handle.write("## stdout\n" + stdout[:limit] + "\n## stderr\n" + stderr[:limit] + "\n")
        return {
            "command_index": command_index,
            "label": command.label,
            "exit_code": exit_code,
            "duration_ms": duration_ms,
            "stdout": _tail(stdout, self.config.verification_output_chars),
            "stderr": _tail(stderr, self.config.verification_output_chars),
            "evidence_path": str(log_path),
        }


def preflight_verification(spec: VerificationSpec) -> None:
    """Fail closed before execution when strict isolation cannot be provided."""
    if spec.mode == "strict":
        mechanism, reason = os_isolation_mechanism()
        if mechanism is None:
            raise MCPError(
                VERIFICATION_UNSUPPORTED,
                reason or "strict OS isolation is unavailable",
                details={"mode": "strict", "platform": sys.platform,
                         "fallback_refused": "read-only inspection is not runtime isolation"},
            )


def prepare_verification(
    source_root: Path, job_id: str, review_session_id: str,
    spec: VerificationSpec, config: Config,
) -> VerificationEnvironment:
    """Create the pinned snapshot or fail closed before any reviewer call."""
    source_root = source_root.resolve()
    if not source_root.is_dir():
        raise MCPError(VERIFICATION_UNSUPPORTED, "verification source is not a directory")
    enforcement = "sdk_tool_policy"
    if spec.mode == "strict":
        mechanism, reason = os_isolation_mechanism()
        if mechanism is None:
            raise MCPError(
                VERIFICATION_UNSUPPORTED,
                reason or "strict OS isolation is unavailable",
                details={"mode": "strict", "platform": sys.platform,
                         "fallback_refused": "read-only inspection is not runtime isolation"},
            )
        enforcement = f"os:{mechanism}"

    base = config.verification_dir.resolve()
    try:
        source_root.relative_to(base)
        overlap = True
    except ValueError:
        try:
            base.relative_to(source_root)
            overlap = True
        except ValueError:
            overlap = False
    if overlap:
        raise MCPError(
            VERIFICATION_UNSUPPORTED,
            "VERIFICATION_DIR must not overlap the project being verified",
            details={"source": str(source_root), "verification_dir": str(base)},
        )
    base.mkdir(parents=True, exist_ok=True)
    job_dir = base / _safe_component(job_id)
    review_dir = job_dir / _safe_component(review_session_id)
    workspace = review_dir / "workspace"
    evidence_dir = review_dir / "evidence"
    if review_dir.exists():
        # A retry must not reuse a snapshot whose test edits are unknown.
        shutil.rmtree(review_dir)
    evidence_dir.mkdir(parents=True, exist_ok=True)
    try:
        snapshot = _copy_snapshot(
            source_root, workspace,
            include_sensitive=spec.include_sensitive,
            max_files=config.verification_max_files,
        )
        official = _manifest(
            source_root,
            include_sensitive=spec.include_sensitive,
            max_files=config.verification_max_files,
        )
    except MCPError:
        raise
    except Exception as exc:
        raise MCPError(
            VERIFICATION_UNSUPPORTED,
            f"cannot prepare verification snapshot: {type(exc).__name__}: {exc}",
            details={"copy_path": str(workspace)},
        ) from exc
    env = VerificationEnvironment(
        config=config, spec=spec, source_root=source_root,
        workspace=workspace, evidence_dir=evidence_dir,
        job_id=job_id, review_session_id=review_session_id,
        enforcement=enforcement, official_manifest=official,
        snapshot_sha256=_manifest_digest(snapshot),
    )
    (evidence_dir / "manifest.json").write_text(
        json.dumps({"snapshot": snapshot, "digest": env.snapshot_sha256}, sort_keys=True, indent=2),
        encoding="utf-8",
    )
    (evidence_dir / "commands.json").write_text(
        json.dumps(
            [{"label": c.label, "argv": c.argv, "timeout_sec": c.timeout_sec} for c in spec.commands],
            indent=2, ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    log.info("verification prepared job=%s review=%s mode=%s files=%d",
             job_id, review_session_id, spec.mode, len(snapshot))
    return env
