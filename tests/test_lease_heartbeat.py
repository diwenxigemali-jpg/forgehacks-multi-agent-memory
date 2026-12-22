"""Tests for src/lease_heartbeat.py (Protocol v1.1 atomic heartbeats & lease fencing)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src import lease_heartbeat as lh


class LeaseHeartbeatTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test-conductor-hb-")
        self.root = Path(self._tmp.name)
        self.state_root = self.root / "state"
        self.master_path = self.root / "deliverables" / "master_output.md"
        self.log_path = self.state_root / "logs" / "task.log"
        self.alert_log = self.state_root / "logs" / "alerts.log"
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self.log_path.write_text("boot\n", encoding="utf-8")
        self.base_now = datetime(2026, 12, 21, 10, 0, 0, tzinfo=timezone.utc)
        self._spawned: list[subprocess.Popen[bytes]] = []

    def tearDown(self) -> None:
        for proc in self._spawned:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)
        self._tmp.cleanup()

    def _spawn_sleeper(self) -> subprocess.Popen[bytes]:
        proc = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self._spawned.append(proc)
        return proc

    def test_atomic_write_and_task_id_validation(self) -> None:
        target = self.state_root / "heartbeats" / "sample.json"
        lh.atomic_write_json(target, {"ok": True, "seq": 1})
        self.assertEqual(json.loads(target.read_text(encoding="utf-8")), {"ok": True, "seq": 1})

        # No leftover .tmp files in directory
        tmp_files = [p for p in target.parent.iterdir() if p.name.endswith(".tmp")]
        self.assertEqual(tmp_files, [])

        # Path traversal and illegal task IDs must be rejected
        for bad_id in ("../escape", "a/b", "bad id", "", ".."):
            with self.assertRaises(ValueError):
                lh.validate_task_id(bad_id)

    def test_v11_reserved_fields_passthrough(self) -> None:
        task_id = "20261221-reserved-fields"
        lh.issue_lease(
            self.state_root,
            task_id,
            owner_worker="worker-coder-a",
            owner_model="provider-alpha/coder-pro",
            jira_key="BOARD-10",
            now=self.base_now,
        )
        hb_path = lh.update_heartbeat_fenced(
            self.state_root,
            {
                "task_id": task_id,
                "jira_key": "BOARD-10",
                "lease_id": 1,
                "worker": "worker-coder-a",
                "worker_tier": "strong",
                "model": "provider-alpha/coder-pro",
                "host": "workstation-1",
                "host_boot_time": "2026-12-21T08:00:00+00:00",
                "pid": 12345,
                "pid_start_time": "2026-12-21T09:59:59+00:00",
                "artifact_path": str(self.root / "work" / "stage2.tmp"),
                "master_path": str(self.master_path),
                "work_dir": str(self.root / "work"),
                "log_path": str(self.log_path),
                "status": "resuming",
                "stage": 2,
                "stage_name": "implement",
                "progress_pct": 45,
                "checkpoint_path": str(self.state_root / "checkpoints" / f"{task_id}.ckpt.json"),
                "checkpoint_seq": 7,
                "deadline": "2026-12-21T18:00:00+00:00",
                "note": "Resuming stage 2",
            },
            now=self.base_now,
        )

        # Second update omits reserved Phase-2 fields -> they MUST be preserved
        lh.update_heartbeat_fenced(
            self.state_root,
            {
                "task_id": task_id,
                "lease_id": 1,
                "worker": "worker-coder-a",
                "model": "provider-alpha/coder-pro",
                "status": "paused",
                "note": "Stagger pause",
            },
            now=self.base_now + timedelta(minutes=2),
        )

        saved = json.loads(hb_path.read_text(encoding="utf-8"))
        self.assertEqual(saved["status"], "paused")
        self.assertEqual(saved["stage"], 2)
        self.assertEqual(saved["stage_name"], "implement")
        self.assertEqual(saved["progress_pct"], 45)
        self.assertEqual(saved["checkpoint_seq"], 7)
        self.assertEqual(saved["master_path"], str(self.master_path))
        self.assertEqual(saved["work_dir"], str(self.root / "work"))
        self.assertEqual(saved["deadline"], "2026-12-21T18:00:00+00:00")
        self.assertEqual(saved["host_boot_time"], "2026-12-21T08:00:00+00:00")

    def test_scenario1_confirmed_dead_and_reassign_cap(self) -> None:
        task_id = "20261221-scenario-dead"
        lh.issue_lease(
            self.state_root,
            task_id,
            owner_worker="worker-coder-a",
            owner_model="provider-alpha/coder-pro",
            jira_key="BOARD-11",
            now=self.base_now,
        )
        proc = self._spawn_sleeper()
        start_iso = lh.get_process_start_time_iso(proc.pid)

        lh.update_heartbeat_fenced(
            self.state_root,
            {
                "task_id": task_id,
                "jira_key": "BOARD-11",
                "lease_id": 1,
                "worker": "worker-coder-a",
                "model": "provider-alpha/coder-pro",
                "pid": proc.pid,
                "pid_start_time": start_iso,
                "artifact_path": str(self.master_path),
                "log_path": str(self.log_path),
                "status": "running",
            },
            now=self.base_now,
        )

        # Terminate ONLY our controlled test child process
        proc.terminate()
        proc.wait(timeout=5)

        stale_now = self.base_now + timedelta(minutes=20)
        os.utime(self.log_path, (self.base_now.timestamp(), self.base_now.timestamp()))

        res = lh.inspect_task(self.state_root, task_id, now=stale_now)
        self.assertEqual(res.verdict, "confirmed_dead_reassignable")
        self.assertFalse(res.pid_alive)
        self.assertTrue(res.should_reassign)

        # Conductor performs one-time reassignment -> lease_id=2, reassigned_count=1
        lease2 = lh.revoke_and_reassign_lease(
            self.state_root,
            task_id,
            new_worker="worker-coder-b",
            new_model="provider-beta/coder-fast",
            now=stale_now,
        )
        self.assertEqual(lease2["active_lease_id"], 2)
        self.assertEqual(lease2["reassigned_count"], 1)
        self.assertEqual(len(lease2["previous_leases"]), 1)

        # Second worker also dies -> MUST NOT auto-reassign again (cap = 1)
        lh.update_heartbeat_fenced(
            self.state_root,
            {
                "task_id": task_id,
                "lease_id": 2,
                "worker": "worker-coder-b",
                "model": "provider-beta/coder-fast",
                "pid": proc.pid,  # already dead PID
                "pid_start_time": start_iso,
                "artifact_path": str(self.master_path),
                "log_path": str(self.log_path),
                "status": "running",
            },
            now=stale_now,
        )
        res2 = lh.inspect_task(
            self.state_root, task_id, now=stale_now + timedelta(minutes=20)
        )
        self.assertEqual(res2.verdict, "confirmed_dead_escalate")
        self.assertFalse(res2.should_reassign)
        self.assertIn("blocked", res2.labels)
        self.assertIn("needs-human", res2.labels)

        with self.assertRaises(lh.MaxReassignExceededError):
            lh.revoke_and_reassign_lease(
                self.state_root,
                task_id,
                new_worker="worker-free-c",
                new_model="provider-gamma/reasoner-preview",
                now=stale_now + timedelta(minutes=21),
            )

    def test_scenario2_silent_stall_never_auto_reassigned(self) -> None:
        task_id = "20261221-scenario-stall"
        lh.issue_lease(
            self.state_root,
            task_id,
            owner_worker="worker-coder-a",
            owner_model="provider-alpha/coder-pro",
            now=self.base_now,
        )
        proc = self._spawn_sleeper()
        start_iso = lh.get_process_start_time_iso(proc.pid)

        lh.update_heartbeat_fenced(
            self.state_root,
            {
                "task_id": task_id,
                "lease_id": 1,
                "worker": "worker-coder-a",
                "model": "provider-alpha/coder-pro",
                "pid": proc.pid,
                "pid_start_time": start_iso,
                "artifact_path": str(self.master_path),
                "log_path": str(self.log_path),
                "status": "running",
            },
            now=self.base_now,
        )

        # Age log mtime so both heartbeat and I/O appear stale while PID is alive
        old_ts = self.base_now.timestamp()
        os.utime(self.log_path, (old_ts, old_ts))
        stale_now = self.base_now + timedelta(minutes=20)

        res = lh.inspect_task(self.state_root, task_id, now=stale_now)
        self.assertEqual(res.verdict, "suspected_stale_alive")
        self.assertTrue(res.pid_alive)
        self.assertFalse(res.should_reassign)
        self.assertEqual(res.board_column, "In Progress")
        self.assertEqual(res.labels, ("suspected-stale",))
        self.assertIsNone(proc.poll())  # Process was NOT killed

        # Lease remains untouched at 1
        lease_doc = lh.read_json_safe(lh.lease_file_path(self.state_root, task_id))
        assert lease_doc is not None
        self.assertEqual(lease_doc["active_lease_id"], 1)

    def test_active_but_missed_heartbeat_quadrant(self) -> None:
        task_id = "20261221-missed-hb-active-io"
        lh.issue_lease(
            self.state_root,
            task_id,
            owner_worker="worker-coder-a",
            owner_model="provider-alpha/coder-pro",
            now=self.base_now,
        )
        proc = self._spawn_sleeper()
        lh.update_heartbeat_fenced(
            self.state_root,
            {
                "task_id": task_id,
                "lease_id": 1,
                "worker": "worker-coder-a",
                "model": "provider-alpha/coder-pro",
                "pid": proc.pid,
                "pid_start_time": lh.get_process_start_time_iso(proc.pid),
                "artifact_path": str(self.master_path),
                "log_path": str(self.log_path),
                "status": "running",
            },
            now=self.base_now,
        )
        stale_now = self.base_now + timedelta(minutes=20)
        # Touch log_path near stale_now to simulate active work with missed heartbeat
        recent_ts = (stale_now - timedelta(minutes=2)).timestamp()
        os.utime(self.log_path, (recent_ts, recent_ts))

        res = lh.inspect_task(self.state_root, task_id, now=stale_now)
        self.assertEqual(res.verdict, "active_heartbeat_missed")
        self.assertTrue(res.pid_alive)
        self.assertTrue(res.artifact_recent)
        self.assertFalse(res.should_reassign)

    def test_pid_reuse_protection_detects_mismatched_start_time(self) -> None:
        proc = self._spawn_sleeper()
        actual_start = lh.get_process_start_time_iso(proc.pid)
        if actual_start is None:
            self.skipTest("Platform does not expose process creation time without psutil.")

        # Exact start time -> alive
        self.assertTrue(lh.is_process_alive(proc.pid, expected_start_time=actual_start))
        # Mismatched start time (1 hour earlier) -> treated as reused PID (not original)
        wrong_start = (lh.parse_iso(actual_start) - timedelta(hours=1)).isoformat(
            timespec="seconds"
        )
        self.assertFalse(lh.is_process_alive(proc.pid, expected_start_time=wrong_start))

    def test_scenario3_stale_lease_fencing_blocks_heartbeat_and_master(self) -> None:
        task_id = "20261221-scenario-fencing"
        lh.issue_lease(
            self.state_root,
            task_id,
            owner_worker="worker-coder-a",
            owner_model="provider-alpha/coder-pro",
            now=self.base_now,
        )
        lh.revoke_and_reassign_lease(
            self.state_root,
            task_id,
            new_worker="worker-coder-b",
            new_model="provider-beta/coder-fast",
            now=self.base_now + timedelta(minutes=5),
        )

        # Active lease=2 commits master file cleanly
        staged_v2 = self.root / "staged_v2.md"
        staged_v2.write_text("trusted-v2-content\n", encoding="utf-8")
        lh.commit_artifact_with_fencing(
            self.state_root,
            task_id,
            my_lease_id=2,
            staged_file=staged_v2,
            master_path=self.master_path,
            alert_log_path=self.alert_log,
            now=self.base_now + timedelta(minutes=6),
        )
        master_bytes_before = self.master_path.read_bytes()

        # Stale worker (lease=1) tries to write heartbeat -> rejected
        with self.assertRaises(lh.LeaseFencingError) as ctx:
            lh.update_heartbeat_fenced(
                self.state_root,
                {
                    "task_id": task_id,
                    "lease_id": 1,
                    "worker": "worker-coder-a",
                    "model": "provider-alpha/coder-pro",
                    "pid": 99999,
                    "artifact_path": str(self.master_path),
                    "log_path": str(self.log_path),
                    "status": "running",
                },
                now=self.base_now + timedelta(minutes=7),
            )
        self.assertEqual(ctx.exception.exit_code, lh.LEASE_FENCED_EXIT_CODE)

        # Stale worker (lease=1) tries to overwrite master -> quarantined, master untouched
        staged_stale = self.root / "staged_stale_v1.md"
        staged_stale.write_text("CORRUPTED-STALE-WRITE\n", encoding="utf-8")
        with self.assertRaises(lh.LeaseFencingError):
            lh.commit_artifact_with_fencing(
                self.state_root,
                task_id,
                my_lease_id=1,
                staged_file=staged_stale,
                master_path=self.master_path,
                alert_log_path=self.alert_log,
                now=self.base_now + timedelta(minutes=8),
            )

        # Master file is byte-for-byte identical
        self.assertEqual(self.master_path.read_bytes(), master_bytes_before)
        # Stale file moved to quarantine
        self.assertFalse(staged_stale.exists())
        quarantined = [
            p for p in (self.state_root / "quarantine").rglob("*") if p.is_file()
        ]
        self.assertEqual(len(quarantined), 1)
        self.assertEqual(
            quarantined[0].read_text(encoding="utf-8"), "CORRUPTED-STALE-WRITE\n"
        )
        # Alert log contains FENCING_VIOLATION
        alert_text = self.alert_log.read_text(encoding="utf-8")
        self.assertIn("FENCING_VIOLATION", alert_text)
        self.assertIn("STALE_LEASE_REJECTED", alert_text)

    def test_cli_demo_exits_zero(self) -> None:
        proc = subprocess.run(
            [sys.executable, str(ROOT_DIR / "src" / "lease_heartbeat.py"), "demo"],
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stderr)
        self.assertIn("Scenario 3 (Fencing Block)", proc.stdout)
        self.assertIn("Demo completed cleanly.", proc.stdout)


if __name__ == "__main__":
    unittest.main()
