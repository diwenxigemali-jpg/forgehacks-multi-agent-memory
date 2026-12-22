"""Tests for src/memory_sync.py (L0-L3 graduation, delta sync) and templates."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src.memory_sync import GraduationError, SharedMemoryStore


class MemorySyncTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="test-conductor-mem-")
        self.store_dir = Path(self._tmp.name) / "shared-memory"
        self.store = SharedMemoryStore(self.store_dir)
        self.store.init_store()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_l0_to_l3_stepwise_graduation_and_anti_self_review(self) -> None:
        # Cannot create directly at L2 or L3
        with self.assertRaises(GraduationError):
            self.store.add_entry(
                "bad-start", "Bad", "docs/bad.md", rules=["x"], initial_level="L2"
            )

        # Create at L0
        entry = self.store.add_entry(
            "atomic-io",
            "Atomic JSON Writes",
            "docs/atomic-io.md",
            tags=["io", "reliability"],
            author_worker="worker-coder-a",
            author_model="provider-alpha/coder-pro",
            initial_level="L0",
        )
        self.assertEqual(entry["level"], "L0")

        # Cannot skip L0 -> L2 directly
        with self.assertRaises(GraduationError):
            self.store.promote(
                "atomic-io",
                "L2",
                evidence="skipped",
                reviewer_worker="worker-coder-b",
                reviewer_model="provider-beta/coder-fast",
            )

        # Cannot promote L0 -> L1 without distilled rules
        with self.assertRaises(GraduationError):
            self.store.promote("atomic-io", "L1", evidence="no rules supplied")

        # Valid L0 -> L1
        e1 = self.store.promote(
            "atomic-io",
            "L1",
            evidence="Distilled atomic write contract.",
            rules=["Write temp file -> flush -> fsync -> os.replace."],
            red_lines=["Never write shared JSON in place."],
        )
        self.assertEqual(e1["level"], "L1")

        # Anti-self-review: same worker rejected
        with self.assertRaises(GraduationError):
            self.store.promote(
                "atomic-io",
                "L2",
                evidence="Self-check",
                reviewer_worker="worker-coder-a",
                reviewer_model="provider-beta/coder-fast",
            )

        # Anti-self-review: same model rejected even with different worker name
        with self.assertRaises(GraduationError):
            self.store.promote(
                "atomic-io",
                "L2",
                evidence="Same model check",
                reviewer_worker="worker-coder-alt",
                reviewer_model="provider-alpha/coder-pro",
            )

        # Valid cross-model L1 -> L2
        e2 = self.store.promote(
            "atomic-io",
            "L2",
            evidence="Reproduced in lease_heartbeat.py and peer-verified.",
            reviewer_worker="worker-coder-b",
            reviewer_model="provider-beta/coder-fast",
        )
        self.assertEqual(e2["level"], "L2")

        # Valid L2 -> L3
        e3 = self.store.promote(
            "atomic-io",
            "L3",
            evidence="Verified in 7-day production run with zero torn files.",
            accepted_by="conductor-maintainer",
        )
        self.assertEqual(e3["level"], "L3")

        # Demotion records audit trail and lowers level
        demoted = self.store.demote(
            "atomic-io",
            "L1",
            reason="Edge case discovered on network drive; needs re-verification.",
        )
        self.assertEqual(demoted["level"], "L1")
        self.assertEqual(demoted["history"][-1]["action"], "demoted")

    def test_watermark_delta_sync_per_agent(self) -> None:
        self.store.add_entry(
            "rule-1",
            "Rule One",
            "docs/r1.md",
            rules=["Always check live quota before heavy dispatch."],
            tags=["quota"],
            author_worker="worker-coder-a",
            author_model="provider-alpha/coder-pro",
            initial_level="L1",
        )

        # First sync for agent-a -> baseline
        s1 = self.store.sync_for_agent("agent-a")
        self.assertEqual(s1.mode, "baseline")
        self.assertEqual(s1.previous_revision, 0)
        self.assertEqual(s1.current_revision, 1)
        self.assertEqual([e["entry_id"] for e in s1.entries], ["rule-1"])
        self.assertFalse(s1.up_to_date)

        # Second sync with no changes -> empty delta
        s2 = self.store.sync_for_agent("agent-a")
        self.assertEqual(s2.mode, "delta")
        self.assertTrue(s2.up_to_date)
        self.assertEqual(s2.entries, [])

        # Add second entry -> agent-a gets ONLY rule-2
        self.store.add_entry(
            "rule-2",
            "Rule Two",
            "docs/r2.md",
            rules=["Keep single master deliverable path."],
            tags=["workflow"],
            author_worker="worker-coder-b",
            author_model="provider-beta/coder-fast",
            initial_level="L1",
        )
        # Peek does not advance watermark
        peek_res = self.store.sync_for_agent("agent-a", peek=True)
        self.assertEqual([e["entry_id"] for e in peek_res.entries], ["rule-2"])
        wm_after_peek = self.store.get_watermark("agent-a")
        assert wm_after_peek is not None
        self.assertEqual(wm_after_peek["last_revision"], 1)

        s3 = self.store.sync_for_agent("agent-a")
        self.assertEqual(s3.mode, "delta")
        self.assertEqual([e["entry_id"] for e in s3.entries], ["rule-2"])
        self.assertEqual(s3.current_revision, 2)

        # Independent agent-b still gets full baseline (both entries)
        sb = self.store.sync_for_agent("agent-b")
        self.assertEqual(sb.mode, "baseline")
        self.assertEqual([e["entry_id"] for e in sb.entries], ["rule-1", "rule-2"])

        # force_full resets view for agent-a
        s_full = self.store.sync_for_agent("agent-a", force_full=True)
        self.assertEqual(s_full.mode, "baseline")
        self.assertEqual(len(s_full.entries), 2)

    def test_brief_excerpts_and_markdown_index(self) -> None:
        self.store.add_entry(
            "r-l1",
            "Draft Rule",
            "docs/draft.md",
            rules=["Only distilled so far."],
            tags=["draft"],
            author_worker="worker-a",
            author_model="model-a",
            initial_level="L1",
        )
        self.store.add_entry(
            "r-l2",
            "Verified Rule",
            "docs/verified.md",
            rules=["Inline key rules directly into every dispatch brief."],
            red_lines=["Never assume workers browse shared folders."],
            tags=["dispatch"],
            author_worker="worker-a",
            author_model="model-a",
            initial_level="L1",
        )
        self.store.promote(
            "r-l2",
            "L2",
            evidence="Peer reviewed in sprint test.",
            reviewer_worker="worker-b",
            reviewer_model="model-b",
        )

        brief_md = self.store.render_brief_excerpts(min_level="L2")
        self.assertIn("Verified Rule", brief_md)
        self.assertIn("Inline key rules directly into every dispatch brief.", brief_md)
        self.assertNotIn("Draft Rule", brief_md)

        index_md = self.store.export_markdown_index()
        self.assertIn("| `r-l2` |", index_md)
        self.assertIn("| `r-l1` |", index_md)

    def test_templates_are_valid_and_sanitized(self) -> None:
        ledger_path = ROOT_DIR / "templates" / "capability-quota-ledger.json"
        ledger = json.loads(ledger_path.read_text(encoding="utf-8"))
        self.assertEqual(ledger["schema_version"], "1.0")
        self.assertTrue(ledger["policy"]["require_reserved_failover_slot"])
        self.assertGreaterEqual(len(ledger["workers"]), 4)
        statuses = {w["status"] for w in ledger["workers"]}
        self.assertIn("available", statuses)
        self.assertIn("rate_limited", statuses)
        self.assertIn("gated", statuses)

        brief_path = ROOT_DIR / "templates" / "dispatch-brief.md"
        brief_text = brief_path.read_text(encoding="utf-8")
        for required_heading in (
            "5-Second Pre-Dispatch Gate",
            "Mandatory Inlined Knowledge Excerpts",
            "Pre-Dispatch Live Model & Endpoint Check",
            "Single-Master Path, Snapshot, Fencing & Archive Manifest",
            "Mandatory 3-Column Comparison Table",
            "Quota Pool Probe & Reserved Failover Slot",
        ):
            self.assertIn(required_heading, brief_text)

    def test_cli_demo_exits_zero(self) -> None:
        proc = subprocess.run(
            [sys.executable, str(ROOT_DIR / "src" / "memory_sync.py"), "demo"],
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stderr)
        self.assertIn("Anti-self-review gate blocked L2", proc.stdout)
        self.assertIn("Demo completed cleanly.", proc.stdout)


if __name__ == "__main__":
    unittest.main()
