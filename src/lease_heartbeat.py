"""Atomic per-task JSON heartbeats and monotonic lease fencing (Protocol v1.1).

Zero-database, local-first coordination primitive designed for heterogeneous
multi-agent teams running on a single workstation or small cluster:

- Atomic per-task heartbeat writes (`temp file -> flush -> fsync -> os.replace`).
- Authoritative lease files (`state/leases/<task_id>.lease.json`) owned solely
  by the conductor/dispatcher.
- Two-gate lease fencing:
    1. Reject heartbeat writes from stale leases (`LEASE_FENCED_EXIT_CODE = 78`).
    2. Reject single-master artifact commits from stale leases, quarantining the
       stale payload and logging `FENCING_VIOLATION` without touching master.
- Four-quadrant liveness inspection separating "suspected stale" from
  "confirmed dead" using PID liveness (with start-time PID-reuse protection)
  and artifact/log mtime checks, capped at a configurable auto-reassign limit.

Python 3.10+ standard library only (uses `psutil` automatically if installed,
with pure-stdlib fallbacks on POSIX/Linux).
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time
from typing import Any, Callable
import uuid

SCHEMA_VERSION = "1.1"
LEASE_FENCED_EXIT_CODE = 78
DEFAULT_STALE_THRESHOLD_SEC = 15 * 60  # 15 minutes
DEFAULT_DOUBLE_CHECK_WAIT_SEC = 60
DEFAULT_MAX_AUTO_REASSIGN = 1
NOTE_MAX_LEN = 240

TASK_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")
ISSUE_KEY_RE = re.compile(r"^[A-Z][A-Z0-9_]+-\d+$")

VALID_STATUSES = frozenset(
    {
        "pending",
        "running",
        "resuming",  # Phase-2 reserved: crash-recovery resume transition
        "paused",  # Phase-2 reserved: staggered / RAM-throttled pause
        "suspected_stale",
        "blocked",
        "done",
        "failed",
    }
)
VALID_WORKER_TIERS = frozenset({"strong", "light"})
VALID_LEASE_REASONS = frozenset({"initial", "resume", "takeover"})

# Reserved v1.1 fields that MUST be preserved through every read/write cycle.
HEARTBEAT_RESERVED_DEFAULTS: dict[str, Any] = {
    "schema_version": SCHEMA_VERSION,
    "jira_key": None,
    "host": "local-host",
    "host_boot_time": None,
    "worker_tier": "strong",
    "pid_start_time": None,
    "master_path": None,
    "work_dir": None,
    "stage": None,
    "stage_name": None,
    "progress_pct": None,
    "checkpoint_path": None,
    "checkpoint_seq": None,
    "exit_code": None,
    "ended_at": None,
    "deadline": None,
    "note": "",
}


class LeaseFencingError(RuntimeError):
    """Raised when a worker attempts a write with a missing or stale lease_id."""

    exit_code: int = LEASE_FENCED_EXIT_CODE


class MaxReassignExceededError(RuntimeError):
    """Raised when automatic reassignment exceeds the configured safety cap."""


@dataclass(frozen=True)
class BoardMapping:
    """Mapping from heartbeat status to a 4-column human-facing task board."""

    column: str
    labels: tuple[str, ...]


@dataclass(frozen=True)
class InspectionResult:
    """Structured outcome of the 4-quadrant heartbeat inspection state machine."""

    task_id: str
    verdict: str
    status: str | None
    lease_id: int | None
    active_lease_id: int | None
    stale_seconds: float | None
    pid_alive: bool | None
    artifact_recent: bool
    reassigned_count: int
    should_reassign: bool
    board_column: str
    labels: tuple[str, ...]
    detail: str


def now_utc() -> datetime:
    """Return current timezone-aware UTC datetime."""
    return datetime.now(timezone.utc)


def now_iso(tz: timezone = timezone.utc) -> str:
    """Return current ISO-8601 timestamp with second precision."""
    return datetime.now(tz).isoformat(timespec="seconds")


def ts_to_iso(ts: float, tz: timezone = timezone.utc) -> str:
    """Convert POSIX epoch seconds to ISO-8601 string."""
    return datetime.fromtimestamp(ts, tz=tz).isoformat(timespec="seconds")


def parse_iso(value: str) -> datetime:
    """Parse an ISO-8601 timestamp (supporting trailing 'Z')."""
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


def validate_task_id(task_id: str) -> None:
    """Validate task_id to prevent path traversal or illegal filenames."""
    if not task_id or not TASK_ID_RE.match(task_id) or task_id in {".", ".."}:
        raise ValueError(f"Illegal task_id: {task_id!r}")


def validate_issue_key(issue_key: str | None) -> None:
    """Validate optional external board issue key (e.g., BOARD-42)."""
    if issue_key is not None and not ISSUE_KEY_RE.match(issue_key):
        raise ValueError(f"Illegal issue/jira key: {issue_key!r}")


def _linux_boot_time_epoch() -> float | None:
    """Read Linux host boot time (btime) from /proc/stat using stdlib only."""
    proc_stat = Path("/proc/stat")
    if not proc_stat.exists():
        return None
    try:
        for line in proc_stat.read_text(encoding="utf-8").splitlines():
            if line.startswith("btime "):
                return float(line.split()[1])
    except (OSError, ValueError, IndexError):
        return None
    return None


def _linux_proc_start_time_epoch(pid: int) -> float | None:
    """Compute process creation epoch seconds from /proc/<pid>/stat on Linux."""
    stat_path = Path(f"/proc/{pid}/stat")
    if not stat_path.exists():
        return None
    btime = _linux_boot_time_epoch()
    if btime is None:
        return None
    try:
        raw = stat_path.read_text(encoding="utf-8")
        # Field 2 (comm) can contain spaces/parens; split after the last ')'.
        rparen = raw.rfind(")")
        if rparen == -1:
            return None
        rest = raw[rparen + 2 :].split()
        # Field 22 in /proc/<pid>/stat is starttime -> index 19 after field 2.
        start_ticks = int(rest[19])
        clk_tck = os.sysconf(os.sysconf_names["SC_CLK_TCK"])
        return btime + (start_ticks / float(clk_tck))
    except (OSError, ValueError, IndexError, KeyError, AttributeError):
        return None


def get_host_boot_time_iso(tz: timezone = timezone.utc) -> str | None:
    """Return host boot time as ISO-8601 (psutil preferred, stdlib fallback)."""
    try:
        import psutil  # type: ignore[import-not-found]

        return ts_to_iso(psutil.boot_time(), tz=tz)
    except ImportError:
        btime = _linux_boot_time_epoch()
        return ts_to_iso(btime, tz=tz) if btime is not None else None


def get_process_start_time_iso(pid: int, tz: timezone = timezone.utc) -> str | None:
    """Return OS process creation time as ISO-8601 for PID-reuse protection."""
    if pid <= 0:
        return None
    try:
        import psutil  # type: ignore[import-not-found]

        try:
            return ts_to_iso(psutil.Process(pid).create_time(), tz=tz)
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            return None
    except ImportError:
        start_epoch = _linux_proc_start_time_epoch(pid)
        return ts_to_iso(start_epoch, tz=tz) if start_epoch is not None else None


def is_process_alive(
    pid: int | None,
    expected_start_time: str | None = None,
    start_time_tolerance_sec: float = 2.0,
) -> bool:
    """Check whether `pid` is alive and still represents the original process.

    When `expected_start_time` is provided and the OS exposes process creation
    time, verifies both match within `start_time_tolerance_sec` to prevent false
    positives caused by OS PID reuse.
    """
    if pid is None or pid <= 0:
        return False

    try:
        import psutil  # type: ignore[import-not-found]

        try:
            proc = psutil.Process(pid)
            if not proc.is_running() or proc.status() == psutil.STATUS_ZOMBIE:
                return False
            actual_ts = proc.create_time()
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            return False
    except ImportError:
        # Pure-stdlib liveness check
        stat_path = Path(f"/proc/{pid}/stat")
        if stat_path.exists():
            try:
                raw = stat_path.read_text(encoding="utf-8")
                rparen = raw.rfind(")")
                state_char = raw[rparen + 2 : rparen + 3] if rparen != -1 else ""
                if state_char == "Z":  # Zombie process is already dead
                    return False
            except OSError:
                return False
        else:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return False
            except PermissionError:
                pass
            except OSError:
                return False
        actual_ts = _linux_proc_start_time_epoch(pid)

    if expected_start_time is not None and actual_ts is not None:
        expected_ts = parse_iso(expected_start_time).timestamp()
        if abs(actual_ts - expected_ts) > start_time_tolerance_sec:
            return False

    return True


def atomic_write_json(
    target_path: Path, payload: dict[str, Any], retries: int = 3
) -> None:
    """Atomically write JSON via same-directory temp file + fsync + os.replace."""
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_name = f".{target_path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    tmp_path = target_path.parent / tmp_name

    serialized = json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    try:
        with open(tmp_path, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())

        last_err: PermissionError | None = None
        for attempt in range(retries):
            try:
                os.replace(tmp_path, target_path)
                return
            except PermissionError as err:
                last_err = err
                time.sleep(0.05 * (2**attempt))
        assert last_err is not None
        raise last_err
    except Exception:
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except OSError:
            pass
        raise


def read_json_safe(path: Path) -> dict[str, Any] | None:
    """Read a JSON object from disk, returning None if the file does not exist."""
    if not path.exists():
        return None
    with open(path, "r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise ValueError(f"Expected JSON object in {path}, got {type(data).__name__}")
    return data


def lease_file_path(state_root: Path, task_id: str) -> Path:
    validate_task_id(task_id)
    return state_root / "leases" / f"{task_id}.lease.json"


def heartbeat_file_path(state_root: Path, task_id: str) -> Path:
    validate_task_id(task_id)
    return state_root / "heartbeats" / f"{task_id}.json"


def map_status_to_board(status: str, needs_human: bool = False) -> BoardMapping:
    """Map heartbeat status to a 4-column board + labels without adding columns."""
    if status not in VALID_STATUSES:
        raise ValueError(f"Invalid status: {status!r}")

    if status == "pending":
        return BoardMapping("To Do", ())
    if status == "running":
        return BoardMapping("In Progress", ())
    if status == "resuming":
        return BoardMapping("In Progress", ("recovering",))
    if status == "paused":
        return BoardMapping("In Progress", ("paused",))
    if status == "suspected_stale":
        return BoardMapping("In Progress", ("suspected-stale",))
    if status == "blocked":
        labels = ("blocked", "needs-human") if needs_human else ("blocked",)
        return BoardMapping("In Progress", labels)
    if status == "done":
        return BoardMapping("In Review", ())
    # status == "failed"
    labels = ("failed", "needs-human") if needs_human else ("failed",)
    return BoardMapping("In Review", labels)


def issue_lease(
    state_root: Path,
    task_id: str,
    owner_worker: str,
    owner_model: str,
    *,
    jira_key: str | None = None,
    owner_tier: str = "strong",
    issued_by: str = "conductor",
    now: datetime | None = None,
) -> dict[str, Any]:
    """Issue initial authoritative lease (`active_lease_id = 1`) for a task."""
    validate_task_id(task_id)
    validate_issue_key(jira_key)
    if not owner_worker or not owner_model:
        raise ValueError("owner_worker and owner_model must be non-empty")
    if owner_tier not in VALID_WORKER_TIERS:
        raise ValueError(f"Invalid owner_tier: {owner_tier!r}")

    path = lease_file_path(state_root, task_id)
    if path.exists():
        raise FileExistsError(f"Lease already exists for task={task_id}: {path}")

    issued_ts = (now or now_utc()).isoformat(timespec="seconds")
    lease_doc: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "task_id": task_id,
        "jira_key": jira_key,
        "active_lease_id": 1,
        "owner_worker": owner_worker,
        "owner_model": owner_model,
        "owner_tier": owner_tier,
        "issued_at": issued_ts,
        "issued_by": issued_by,
        "reason": "initial",
        "resume_count": 0,
        "reassigned_count": 0,
        "previous_leases": [],
    }
    atomic_write_json(path, lease_doc)
    return lease_doc


def revoke_and_reassign_lease(
    state_root: Path,
    task_id: str,
    new_worker: str,
    new_model: str,
    *,
    reason: str = "takeover",
    new_tier: str = "strong",
    issued_by: str = "conductor",
    max_auto_reassign: int = DEFAULT_MAX_AUTO_REASSIGN,
    revoked_pid: int | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Atomically increment `active_lease_id` to revoke a dead worker's lease.

    Enforces `reassigned_count < max_auto_reassign` for `reason == "takeover"`
    to prevent runaway failover loops.
    """
    validate_task_id(task_id)
    if reason not in VALID_LEASE_REASONS:
        raise ValueError(f"Invalid lease reason: {reason!r}")
    if new_tier not in VALID_WORKER_TIERS:
        raise ValueError(f"Invalid new_tier: {new_tier!r}")

    path = lease_file_path(state_root, task_id)
    lease_doc = read_json_safe(path)
    if lease_doc is None:
        raise LeaseFencingError(f"Lease authority missing for task={task_id}")

    reassigned_count = int(lease_doc.get("reassigned_count", 0))
    if reason == "takeover" and reassigned_count >= max_auto_reassign:
        raise MaxReassignExceededError(
            f"Auto-reassign cap reached for task={task_id} "
            f"(reassigned_count={reassigned_count}, cap={max_auto_reassign})"
        )

    existing_hb = read_json_safe(heartbeat_file_path(state_root, task_id))
    old_pid = revoked_pid
    if old_pid is None and existing_hb is not None:
        old_pid = existing_hb.get("pid")

    ts_iso = (now or now_utc()).isoformat(timespec="seconds")
    history = list(lease_doc.get("previous_leases", []))
    history.append(
        {
            "lease_id": int(lease_doc["active_lease_id"]),
            "worker": lease_doc["owner_worker"],
            "pid": old_pid,
            "revoked_at": ts_iso,
            "reason": reason,
        }
    )

    updated = dict(lease_doc)
    updated["active_lease_id"] = int(lease_doc["active_lease_id"]) + 1
    updated["owner_worker"] = new_worker
    updated["owner_model"] = new_model
    updated["owner_tier"] = new_tier
    updated["issued_at"] = ts_iso
    updated["issued_by"] = issued_by
    updated["reason"] = reason
    if reason == "takeover":
        updated["reassigned_count"] = reassigned_count + 1
    elif reason == "resume":
        updated["resume_count"] = int(lease_doc.get("resume_count", 0)) + 1
    updated["previous_leases"] = history

    atomic_write_json(path, updated)
    return updated


def verify_lease(
    state_root: Path, task_id: str, my_lease_id: int
) -> dict[str, Any]:
    """Verify caller's `my_lease_id` against authoritative lease and heartbeat."""
    validate_task_id(task_id)
    if my_lease_id < 1:
        raise LeaseFencingError(f"Invalid lease_id={my_lease_id}; must be >= 1")

    lease_doc = read_json_safe(lease_file_path(state_root, task_id))
    if lease_doc is None:
        raise LeaseFencingError(f"Lease authority missing for task={task_id}")

    active_lease = int(lease_doc["active_lease_id"])
    if my_lease_id != active_lease:
        raise LeaseFencingError(
            f"STALE_LEASE_REJECTED task={task_id} "
            f"my_lease={my_lease_id} active_lease={active_lease}"
        )

    existing_hb = read_json_safe(heartbeat_file_path(state_root, task_id))
    if existing_hb is not None and int(existing_hb.get("lease_id", 0)) > my_lease_id:
        raise LeaseFencingError(
            f"HEARTBEAT_LEASE_REGRESSION task={task_id} "
            f"my_lease={my_lease_id} hb_lease={existing_hb['lease_id']}"
        )

    return lease_doc


def update_heartbeat_fenced(
    state_root: Path,
    payload: dict[str, Any],
    *,
    now: datetime | None = None,
) -> Path:
    """Atomically write a heartbeat JSON only if caller holds the active lease.

    Preserves all reserved v1.1 fields (and any unrecognized forward-compat
    keys) without dropping them.
    """
    task_id = str(payload["task_id"])
    validate_task_id(task_id)
    my_lease_id = int(payload["lease_id"])

    status = str(payload["status"])
    if status not in VALID_STATUSES:
        raise ValueError(f"Invalid status: {status!r}")

    worker = str(payload.get("worker", "")).strip()
    model = str(payload.get("model", "")).strip()
    if not worker or not model:
        raise ValueError("Heartbeat requires non-empty 'worker' and 'model'")

    worker_tier = str(payload.get("worker_tier", "strong"))
    if worker_tier not in VALID_WORKER_TIERS:
        raise ValueError(f"Invalid worker_tier: {worker_tier!r}")

    validate_issue_key(payload.get("jira_key"))

    progress_pct = payload.get("progress_pct")
    if progress_pct is not None and not (0 <= int(progress_pct) <= 100):
        raise ValueError(f"progress_pct must be in 0..100, got {progress_pct!r}")

    note = payload.get("note", "")
    if note is not None and len(str(note)) > NOTE_MAX_LEN:
        raise ValueError(f"note exceeds {NOTE_MAX_LEN} characters")

    verify_lease(state_root, task_id, my_lease_id)

    hb_path = heartbeat_file_path(state_root, task_id)
    existing_hb = read_json_safe(hb_path)

    merged: dict[str, Any] = dict(HEARTBEAT_RESERVED_DEFAULTS)
    # Preserve prior fields when updating within the same lease so reserved
    # Phase-2 metadata (checkpoints, stage, deadline) is never accidentally lost.
    if existing_hb is not None and int(existing_hb.get("lease_id", 0)) == my_lease_id:
        merged.update(existing_hb)
    merged.update(payload)

    merged["lease_id"] = my_lease_id
    merged["worker_tier"] = worker_tier
    if merged.get("master_path") is None and merged.get("artifact_path") is not None:
        merged["master_path"] = merged["artifact_path"]

    ts_iso = (now or now_utc()).isoformat(timespec="seconds")
    merged.setdefault("started_at", ts_iso)
    merged["last_heartbeat"] = ts_iso

    if status in {"done", "failed"} and merged.get("ended_at") is None:
        merged["ended_at"] = ts_iso

    atomic_write_json(hb_path, merged)
    return hb_path


def commit_artifact_with_fencing(
    state_root: Path,
    task_id: str,
    my_lease_id: int,
    staged_file: Path,
    master_path: Path,
    alert_log_path: Path,
    *,
    now: datetime | None = None,
) -> Path:
    """Commit `staged_file` to `master_path` only if `my_lease_id` is active.

    If fencing fails, moves `staged_file` into `state/quarantine/`, logs a
    `FENCING_VIOLATION` event to `alert_log_path`, leaves `master_path`
    untouched, and raises `LeaseFencingError`.
    """
    if not staged_file.exists():
        raise FileNotFoundError(f"Staged artifact not found: {staged_file}")

    ts_dt = now or now_utc()

    def _quarantine_and_log(err: LeaseFencingError) -> None:
        ts_slug = ts_dt.strftime("%Y%m%dT%H%M%SZ")
        q_dir = state_root / "quarantine" / f"{task_id}-lease{my_lease_id}-{ts_slug}"
        q_dir.mkdir(parents=True, exist_ok=True)
        quarantined = q_dir / staged_file.name
        shutil.move(str(staged_file), str(quarantined))

        alert_log_path.parent.mkdir(parents=True, exist_ok=True)
        with open(alert_log_path, "a", encoding="utf-8", newline="\n") as logf:
            logf.write(
                f"[{ts_dt.isoformat(timespec='seconds')}] FENCING_VIOLATION {err} | "
                f"target={master_path} | quarantined={quarantined}\n"
            )

    try:
        verify_lease(state_root, task_id, my_lease_id)
    except LeaseFencingError as err:
        _quarantine_and_log(err)
        raise

    master_path.parent.mkdir(parents=True, exist_ok=True)
    same_dir_tmp = (
        master_path.parent
        / f".{master_path.name}.lease{my_lease_id}.{uuid.uuid4().hex[:6]}.tmp"
    )
    shutil.copy2(staged_file, same_dir_tmp)
    try:
        # Final check right before os.replace to minimize the race window.
        verify_lease(state_root, task_id, my_lease_id)
        os.replace(same_dir_tmp, master_path)
    except LeaseFencingError as err:
        try:
            if same_dir_tmp.exists():
                same_dir_tmp.unlink()
        except OSError:
            pass
        _quarantine_and_log(err)
        raise
    except Exception:
        try:
            if same_dir_tmp.exists():
                same_dir_tmp.unlink()
        except OSError:
            pass
        raise

    try:
        staged_file.unlink()
    except OSError:
        pass
    return master_path


def get_latest_mtime(path: Path | None) -> float | None:
    """Return latest mtime for a file or recursively for a directory (skip .tmp)."""
    if path is None or not path.exists():
        return None
    if path.is_file():
        return path.stat().st_mtime

    latest: float | None = None
    for root, _dirs, files in os.walk(path):
        for fname in files:
            if fname.endswith(".tmp"):
                continue
            fpath = Path(root) / fname
            try:
                mtime = fpath.stat().st_mtime
            except OSError:
                continue
            if latest is None or mtime > latest:
                latest = mtime
    return latest


def inspect_task(
    state_root: Path,
    task_id: str,
    *,
    stale_threshold_sec: float = DEFAULT_STALE_THRESHOLD_SEC,
    double_check_wait_sec: float = 0.0,
    max_auto_reassign: int = DEFAULT_MAX_AUTO_REASSIGN,
    now: datetime | None = None,
    pid_checker: Callable[[int | None, str | None], bool] = is_process_alive,
) -> InspectionResult:
    """Evaluate a task using the 4-quadrant stale-vs-dead state machine.

    Never mutates a live worker's heartbeat file; returns the verdict, board
    column/labels, and whether the conductor is permitted to bump `lease_id`.
    """
    validate_task_id(task_id)
    hb = read_json_safe(heartbeat_file_path(state_root, task_id))
    lease_doc = read_json_safe(lease_file_path(state_root, task_id))
    active_lease = int(lease_doc["active_lease_id"]) if lease_doc else None
    reassigned_count = int(lease_doc.get("reassigned_count", 0)) if lease_doc else 0

    if hb is None:
        return InspectionResult(
            task_id=task_id,
            verdict="missing_heartbeat",
            status=None,
            lease_id=None,
            active_lease_id=active_lease,
            stale_seconds=None,
            pid_alive=None,
            artifact_recent=False,
            reassigned_count=reassigned_count,
            should_reassign=False,
            board_column="To Do",
            labels=(),
            detail="No heartbeat file found yet.",
        )

    status = str(hb.get("status", "pending"))
    hb_lease = int(hb.get("lease_id", 0))

    if status == "done":
        board = map_status_to_board("done")
        return InspectionResult(
            task_id=task_id,
            verdict="terminal_done",
            status=status,
            lease_id=hb_lease,
            active_lease_id=active_lease,
            stale_seconds=0.0,
            pid_alive=None,
            artifact_recent=False,
            reassigned_count=reassigned_count,
            should_reassign=False,
            board_column=board.column,
            labels=board.labels,
            detail="Task completed and ready for review.",
        )

    if status == "failed":
        board = map_status_to_board("failed", needs_human=True)
        return InspectionResult(
            task_id=task_id,
            verdict="terminal_failed",
            status=status,
            lease_id=hb_lease,
            active_lease_id=active_lease,
            stale_seconds=0.0,
            pid_alive=None,
            artifact_recent=False,
            reassigned_count=reassigned_count,
            should_reassign=False,
            board_column=board.column,
            labels=board.labels,
            detail=f"Task reported terminal failure: {hb.get('note', '')}".strip(),
        )

    check_now = now or now_utc()
    last_hb_dt = parse_iso(str(hb["last_heartbeat"]))
    stale_seconds = max(0.0, (check_now - last_hb_dt).total_seconds())

    if stale_seconds <= stale_threshold_sec:
        board = map_status_to_board(status)
        return InspectionResult(
            task_id=task_id,
            verdict="healthy",
            status=status,
            lease_id=hb_lease,
            active_lease_id=active_lease,
            stale_seconds=stale_seconds,
            pid_alive=None,
            artifact_recent=True,
            reassigned_count=reassigned_count,
            should_reassign=False,
            board_column=board.column,
            labels=board.labels,
            detail=f"Heartbeat fresh ({stale_seconds:.0f}s <= {stale_threshold_sec:.0f}s).",
        )

    # Heartbeat exceeded threshold -> secondary dual-signal verification.
    pid = hb.get("pid")
    pid_start = hb.get("pid_start_time")
    pid_alive = pid_checker(int(pid) if pid is not None else None, pid_start)

    artifact_p = Path(hb["artifact_path"]) if hb.get("artifact_path") else None
    log_p = Path(hb["log_path"]) if hb.get("log_path") else None

    def _max_io_mtime() -> float | None:
        mtimes = [m for m in (get_latest_mtime(artifact_p), get_latest_mtime(log_p)) if m is not None]
        return max(mtimes) if mtimes else None

    first_mtime = _max_io_mtime()
    now_epoch = check_now.timestamp()
    artifact_recent = (
        first_mtime is not None and (now_epoch - first_mtime) <= stale_threshold_sec
    )

    if pid_alive:
        board = map_status_to_board("suspected_stale")
        if artifact_recent:
            return InspectionResult(
                task_id=task_id,
                verdict="active_heartbeat_missed",
                status=status,
                lease_id=hb_lease,
                active_lease_id=active_lease,
                stale_seconds=stale_seconds,
                pid_alive=True,
                artifact_recent=True,
                reassigned_count=reassigned_count,
                should_reassign=False,
                board_column=board.column,
                labels=board.labels,
                detail=(
                    "Heartbeat missed, but PID is alive and artifact/log mtime is recent; "
                    "do NOT reassign — inspect heartbeat wrapper."
                ),
            )
        return InspectionResult(
            task_id=task_id,
            verdict="suspected_stale_alive",
            status=status,
            lease_id=hb_lease,
            active_lease_id=active_lease,
            stale_seconds=stale_seconds,
            pid_alive=True,
            artifact_recent=False,
            reassigned_count=reassigned_count,
            should_reassign=False,
            board_column=board.column,
            labels=board.labels,
            detail=(
                "PID is still alive with no recent output (suspected stall). "
                "Tagged suspected-stale; auto-reassign forbidden — alert human."
            ),
        )

    # PID is not running; optional double-check wait to confirm no orphan writer.
    if double_check_wait_sec > 0:
        time.sleep(double_check_wait_sec)
        second_mtime = _max_io_mtime()
        if second_mtime is not None and (
            first_mtime is None or second_mtime > first_mtime
        ):
            board = map_status_to_board("suspected_stale")
            return InspectionResult(
                task_id=task_id,
                verdict="active_heartbeat_missed",
                status=status,
                lease_id=hb_lease,
                active_lease_id=active_lease,
                stale_seconds=stale_seconds,
                pid_alive=False,
                artifact_recent=True,
                reassigned_count=reassigned_count,
                should_reassign=False,
                board_column=board.column,
                labels=board.labels,
                detail=(
                    "Main PID exited but artifact/log mtime advanced during "
                    "double-check window; deferring reassignment."
                ),
            )

    if reassigned_count < max_auto_reassign:
        return InspectionResult(
            task_id=task_id,
            verdict="confirmed_dead_reassignable",
            status=status,
            lease_id=hb_lease,
            active_lease_id=active_lease,
            stale_seconds=stale_seconds,
            pid_alive=False,
            artifact_recent=False,
            reassigned_count=reassigned_count,
            should_reassign=True,
            board_column="In Progress",
            labels=("suspected-stale",),
            detail=(
                "Confirmed dead (PID absent, mtime quiet). "
                "Eligible for one-time lease bump and failover handoff."
            ),
        )

    board = map_status_to_board("blocked", needs_human=True)
    return InspectionResult(
        task_id=task_id,
        verdict="confirmed_dead_escalate",
        status=status,
        lease_id=hb_lease,
        active_lease_id=active_lease,
        stale_seconds=stale_seconds,
        pid_alive=False,
        artifact_recent=False,
        reassigned_count=reassigned_count,
        should_reassign=False,
        board_column=board.column,
        labels=board.labels,
        detail=(
            f"Confirmed dead after {reassigned_count} reassignment(s) "
            f"(cap={max_auto_reassign}). Escalate to human; do NOT auto-reassign."
        ),
    )


def run_demo() -> int:
    """Run a self-contained 3-scenario walkthrough in an isolated temp dir."""
    print("=== Conductor Lease Heartbeat & Fencing Demo (Protocol v1.1) ===")
    with tempfile.TemporaryDirectory(prefix="conductor-hb-demo-") as tmp:
        root = Path(tmp)
        state_root = root / "state"
        master_file = root / "workspace" / "deliverable.md"
        log_file = state_root / "logs" / "demo-task.log"
        alert_log = state_root / "logs" / "fencing-alerts.log"
        log_file.parent.mkdir(parents=True, exist_ok=True)
        log_file.write_text("worker started\n", encoding="utf-8")

        task_id = "20261221-demo-render"
        base_now = now_utc()

        # 1. Issue lease_id=1 and spawn a controlled dummy worker subprocess.
        lease = issue_lease(
            state_root,
            task_id,
            owner_worker="worker-coder-a",
            owner_model="provider-alpha/coder-pro",
            jira_key="BOARD-18",
            now=base_now,
        )
        print(f"\n[1] Issued lease_id={lease['active_lease_id']} -> {lease['owner_worker']}")

        proc = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            start_iso = get_process_start_time_iso(proc.pid)
            update_heartbeat_fenced(
                state_root,
                {
                    "task_id": task_id,
                    "jira_key": "BOARD-18",
                    "lease_id": 1,
                    "worker": "worker-coder-a",
                    "model": "provider-alpha/coder-pro",
                    "pid": proc.pid,
                    "pid_start_time": start_iso,
                    "artifact_path": str(master_file),
                    "master_path": str(master_file),
                    "log_path": str(log_file),
                    "status": "running",
                    "note": "Initial run active",
                },
                now=base_now,
            )

            # Scenario A: Silent stall (PID alive, heartbeat > 15m old)
            stale_time = base_now + timedelta(minutes=20)
            res_stall = inspect_task(state_root, task_id, now=stale_time)
            print(
                f"[2] Scenario 2 (Silent Stall, PID={proc.pid} alive): "
                f"verdict={res_stall.verdict} | should_reassign={res_stall.should_reassign} "
                f"| labels={list(res_stall.labels)}"
            )

            # Scenario B: Confirmed dead (terminate controlled dummy process)
            proc.terminate()
            proc.wait(timeout=5)
            res_dead = inspect_task(state_root, task_id, now=stale_time)
            print(
                f"[3] Scenario 1 (Confirmed Dead, PID={proc.pid} gone): "
                f"verdict={res_dead.verdict} | should_reassign={res_dead.should_reassign}"
            )
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)

        # Bump lease to 2 for failover worker
        lease2 = revoke_and_reassign_lease(
            state_root,
            task_id,
            new_worker="worker-coder-b",
            new_model="provider-beta/coder-fast",
            now=base_now + timedelta(minutes=21),
        )
        print(
            f"[4] Reassigned lease_id={lease2['active_lease_id']} -> {lease2['owner_worker']} "
            f"(reassigned_count={lease2['reassigned_count']})"
        )

        # Active worker (lease=2) commits valid master artifact
        staged_v2 = root / "staged_v2.md"
        staged_v2.write_text("# Master Deliverable v2 (lease=2)\n", encoding="utf-8")
        commit_artifact_with_fencing(
            state_root,
            task_id,
            my_lease_id=2,
            staged_file=staged_v2,
            master_path=master_file,
            alert_log_path=alert_log,
            now=base_now + timedelta(minutes=22),
        )
        print(f"[5] Active worker (lease=2) committed master: {master_file.read_text(encoding='utf-8').strip()!r}")

        # Scenario C: Zombie worker (lease=1) wakes up and tries to overwrite master
        staged_zombie = root / "staged_zombie_v1.md"
        staged_zombie.write_text("# CORRUPTED STALE WRITE (lease=1)\n", encoding="utf-8")
        try:
            commit_artifact_with_fencing(
                state_root,
                task_id,
                my_lease_id=1,
                staged_file=staged_zombie,
                master_path=master_file,
                alert_log_path=alert_log,
                now=base_now + timedelta(minutes=23),
            )
        except LeaseFencingError as err:
            print(f"[6] Scenario 3 (Fencing Block): Blocked stale lease=1 -> {err}")

        print(f"    Master untouched : {master_file.read_text(encoding='utf-8').strip()!r}")
        quarantined = list((state_root / "quarantine").rglob("*"))
        q_files = [p.name for p in quarantined if p.is_file()]
        print(f"    Quarantined file : {q_files}")
        print(f"    Alert log entry  : {alert_log.read_text(encoding='utf-8').strip()}")
    print("\nDemo completed cleanly.")
    return 0


def _build_cli() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Atomic per-task heartbeat & lease fencing CLI (Protocol v1.1)."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run a self-contained 3-scenario fencing demo.")

    p_issue = sub.add_parser("issue-lease", help="Issue initial lease_id=1.")
    p_issue.add_argument("--state-root", type=Path, required=True)
    p_issue.add_argument("--task-id", required=True)
    p_issue.add_argument("--worker", required=True)
    p_issue.add_argument("--model", required=True)
    p_issue.add_argument("--jira-key", default=None)

    p_hb = sub.add_parser("heartbeat", help="Write an atomic fenced heartbeat.")
    p_hb.add_argument("--state-root", type=Path, required=True)
    p_hb.add_argument("--task-id", required=True)
    p_hb.add_argument("--lease-id", type=int, required=True)
    p_hb.add_argument("--worker", required=True)
    p_hb.add_argument("--model", required=True)
    p_hb.add_argument("--status", default="running")
    p_hb.add_argument("--artifact-path", required=True)
    p_hb.add_argument("--log-path", required=True)
    p_hb.add_argument("--pid", type=int, default=os.getpid())
    p_hb.add_argument("--note", default="")

    p_inspect = sub.add_parser("inspect", help="Inspect task health and verdict.")
    p_inspect.add_argument("--state-root", type=Path, required=True)
    p_inspect.add_argument("--task-id", required=True)
    p_inspect.add_argument(
        "--stale-seconds", type=float, default=DEFAULT_STALE_THRESHOLD_SEC
    )

    p_reassign = sub.add_parser("reassign", help="Bump lease_id for failover.")
    p_reassign.add_argument("--state-root", type=Path, required=True)
    p_reassign.add_argument("--task-id", required=True)
    p_reassign.add_argument("--worker", required=True)
    p_reassign.add_argument("--model", required=True)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_cli()
    args = parser.parse_args(argv)

    if args.command == "demo":
        return run_demo()

    try:
        if args.command == "issue-lease":
            doc = issue_lease(
                args.state_root,
                args.task_id,
                args.worker,
                args.model,
                jira_key=args.jira_key,
            )
            print(json.dumps(doc, indent=2))
            return 0

        if args.command == "heartbeat":
            path = update_heartbeat_fenced(
                args.state_root,
                {
                    "task_id": args.task_id,
                    "lease_id": args.lease_id,
                    "worker": args.worker,
                    "model": args.model,
                    "pid": args.pid,
                    "pid_start_time": get_process_start_time_iso(args.pid),
                    "host_boot_time": get_host_boot_time_iso(),
                    "artifact_path": args.artifact_path,
                    "log_path": args.log_path,
                    "status": args.status,
                    "note": args.note,
                },
            )
            print(json.dumps({"heartbeat_path": str(path)}, indent=2))
            return 0

        if args.command == "inspect":
            result = inspect_task(
                args.state_root,
                args.task_id,
                stale_threshold_sec=args.stale_seconds,
            )
            print(json.dumps(asdict(result), indent=2))
            return 0

        if args.command == "reassign":
            doc = revoke_and_reassign_lease(
                args.state_root,
                args.task_id,
                args.worker,
                args.model,
            )
            print(json.dumps(doc, indent=2))
            return 0
    except LeaseFencingError as err:
        print(f"ERROR: {err}", file=sys.stderr)
        return LEASE_FENCED_EXIT_CODE
    except (ValueError, FileExistsError, MaxReassignExceededError) as err:
        print(f"ERROR: {err}", file=sys.stderr)
        return 2

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
