"""Read-once, watermark-based shared memory sync with L0-L3 knowledge graduation.

Solves two chronic failure modes in multi-agent workflows:
1. Context repetition & token burn: Each agent reads the baseline memory once,
   records a revision watermark, and thereafter syncs only changed entries.
2. "Collected != learned": Entries cannot jump straight to trusted status.
   They graduate through four explicit maturity tiers:
     - L0 (raw)                 : Raw notes, references, or observations.
     - L1 (distilled)           : Concise actionable rules & red lines.
     - L2 (reproduced)          : Reproduced in a concrete task AND peer-reviewed
                                  by a *different* worker and model (no self-review).
     - L3 (production_verified) : Proven in real production work with acceptance.

Pure Python 3.10+ standard library, zero database, atomic JSON persistence.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import tempfile
import time
from typing import Any
import uuid

STORE_SCHEMA_VERSION = "1.0"
STORE_FILENAME = "memory_store.json"
WATERMARKS_DIRNAME = "watermarks"

LEVEL_ORDER: tuple[str, ...] = ("L0", "L1", "L2", "L3")
LEVEL_INDEX: dict[str, int] = {lvl: idx for idx, lvl in enumerate(LEVEL_ORDER)}
LEVEL_LABELS: dict[str, str] = {
    "L0": "Raw",
    "L1": "Distilled",
    "L2": "Reproduced & Peer-Reviewed",
    "L3": "Production-Verified",
}

ENTRY_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")
AGENT_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")


class GraduationError(ValueError):
    """Raised when a knowledge entry violates L0-L3 graduation rules."""


@dataclass(frozen=True)
class SyncResult:
    """Result of a baseline or watermark-based delta sync for one agent."""

    agent_id: str
    mode: str  # "baseline" | "delta"
    previous_revision: int
    current_revision: int
    up_to_date: bool
    entries: list[dict[str, Any]]
    total_store_entries: int


def _now_iso(now: datetime | None = None) -> str:
    dt = now or datetime.now(timezone.utc)
    return dt.isoformat(timespec="seconds")


def _validate_slug(value: str, label: str) -> None:
    if not value or not ENTRY_ID_RE.match(value) or value in {".", ".."}:
        raise ValueError(f"Illegal {label}: {value!r}")


def _validate_level(level: str) -> str:
    normalized = level.upper()
    if normalized not in LEVEL_INDEX:
        raise ValueError(f"Invalid knowledge level {level!r}; expected one of {LEVEL_ORDER}")
    return normalized


def _atomic_write_json(target_path: Path, payload: dict[str, Any], retries: int = 3) -> None:
    """Atomically persist JSON via same-directory temp file + fsync + os.replace."""
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = (
        target_path.parent
        / f".{target_path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    )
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


def _read_json(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    with open(path, "r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise ValueError(f"Expected JSON object in {path}")
    return data


class SharedMemoryStore:
    """File-backed shared memory store with L0-L3 graduation and delta sync."""

    def __init__(self, store_dir: Path) -> None:
        self.store_dir = Path(store_dir)
        self.store_path = self.store_dir / STORE_FILENAME
        self.watermarks_dir = self.store_dir / WATERMARKS_DIRNAME

    def init_store(self, *, now: datetime | None = None) -> dict[str, Any]:
        """Initialize an empty memory store if not already present."""
        existing = _read_json(self.store_path)
        if existing is not None:
            return existing
        doc: dict[str, Any] = {
            "schema_version": STORE_SCHEMA_VERSION,
            "revision": 0,
            "updated_at": _now_iso(now),
            "entries": {},
            "changelog": [],
        }
        _atomic_write_json(self.store_path, doc)
        self.watermarks_dir.mkdir(parents=True, exist_ok=True)
        return doc

    def load(self) -> dict[str, Any]:
        doc = _read_json(self.store_path)
        if doc is None:
            return self.init_store()
        return doc

    def _save(self, doc: dict[str, Any], *, now: datetime | None = None) -> None:
        doc["updated_at"] = _now_iso(now)
        _atomic_write_json(self.store_path, doc)

    def add_entry(
        self,
        entry_id: str,
        title: str,
        source_path: str,
        *,
        summary: str = "",
        rules: list[str] | None = None,
        red_lines: list[str] | None = None,
        tags: list[str] | None = None,
        author_worker: str = "conductor",
        author_model: str = "unspecified",
        initial_level: str = "L0",
        next_step: str = "",
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """Register a new knowledge entry (defaults to L0 Raw; L1 allowed if rules supplied)."""
        _validate_slug(entry_id, "entry_id")
        level = _validate_level(initial_level)
        if level in {"L2", "L3"}:
            raise GraduationError(
                f"New entries cannot start at {level}; start at L0 or L1 and graduate with evidence."
            )
        clean_rules = [r.strip() for r in (rules or []) if r.strip()]
        if level == "L1" and not clean_rules:
            raise GraduationError("L1 (Distilled) entries require at least one distilled rule.")

        doc = self.load()
        if entry_id in doc["entries"]:
            raise ValueError(f"Entry already exists: {entry_id!r}")

        ts = _now_iso(now)
        new_rev = int(doc["revision"]) + 1
        entry: dict[str, Any] = {
            "entry_id": entry_id,
            "title": title.strip(),
            "source_path": source_path.strip(),
            "level": level,
            "summary": summary.strip(),
            "rules": clean_rules,
            "red_lines": [r.strip() for r in (red_lines or []) if r.strip()],
            "tags": sorted({t.strip().lower() for t in (tags or []) if t.strip()}),
            "author_worker": author_worker.strip(),
            "author_model": author_model.strip(),
            "evidence": [],
            "next_step": next_step.strip() or self._default_next_step(level),
            "created_at": ts,
            "updated_at": ts,
            "created_rev": new_rev,
            "updated_rev": new_rev,
            "history": [
                {
                    "rev": new_rev,
                    "action": "created",
                    "to_level": level,
                    "by": author_worker.strip(),
                    "at": ts,
                }
            ],
        }
        doc["revision"] = new_rev
        doc["entries"][entry_id] = entry
        doc["changelog"].append(
            {"rev": new_rev, "entry_id": entry_id, "action": "created", "level": level, "at": ts}
        )
        self._save(doc, now=now)
        return entry

    def update_rules(
        self,
        entry_id: str,
        *,
        rules: list[str] | None = None,
        red_lines: list[str] | None = None,
        summary: str | None = None,
        tags: list[str] | None = None,
        updated_by: str = "conductor",
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """Update distilled rules/red-lines of an entry and bump store revision."""
        doc = self.load()
        entry = self._require_entry(doc, entry_id)

        if rules is not None:
            entry["rules"] = [r.strip() for r in rules if r.strip()]
        if red_lines is not None:
            entry["red_lines"] = [r.strip() for r in red_lines if r.strip()]
        if summary is not None:
            entry["summary"] = summary.strip()
        if tags is not None:
            entry["tags"] = sorted({t.strip().lower() for t in tags if t.strip()})

        ts = _now_iso(now)
        new_rev = int(doc["revision"]) + 1
        entry["updated_at"] = ts
        entry["updated_rev"] = new_rev
        entry["history"].append(
            {"rev": new_rev, "action": "updated", "by": updated_by, "at": ts}
        )
        doc["revision"] = new_rev
        doc["changelog"].append(
            {
                "rev": new_rev,
                "entry_id": entry_id,
                "action": "updated",
                "level": entry["level"],
                "at": ts,
            }
        )
        self._save(doc, now=now)
        return entry

    def promote(
        self,
        entry_id: str,
        target_level: str,
        *,
        evidence: str,
        rules: list[str] | None = None,
        red_lines: list[str] | None = None,
        actor_worker: str | None = None,
        actor_model: str | None = None,
        reviewer_worker: str | None = None,
        reviewer_model: str | None = None,
        accepted_by: str | None = None,
        next_step: str | None = None,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """Graduate an entry exactly one level upward with strict evidence gates.

        Rules enforced:
        - Stepwise graduation only: L0 -> L1 -> L2 -> L3 (no skipping).
        - L0 -> L1: requires distilled `rules` (either existing or provided).
        - L1 -> L2: requires `evidence`, `reviewer_worker`, and `reviewer_model`,
          AND rejects self-review (`reviewer_worker != author_worker` and
          `reviewer_model != author_model`).
        - L2 -> L3: requires `evidence` and `accepted_by` (production acceptance).
        """
        target = _validate_level(target_level)
        doc = self.load()
        entry = self._require_entry(doc, entry_id)
        current = entry["level"]

        if LEVEL_INDEX[target] != LEVEL_INDEX[current] + 1:
            raise GraduationError(
                f"Cannot promote {entry_id!r} directly from {current} to {target}; "
                f"stepwise progression ({' -> '.join(LEVEL_ORDER)}) is required."
            )

        clean_evidence = evidence.strip()
        if not clean_evidence:
            raise GraduationError(f"Promotion to {target} requires non-empty evidence.")

        if rules is not None:
            entry["rules"] = [r.strip() for r in rules if r.strip()]
        if red_lines is not None:
            entry["red_lines"] = [r.strip() for r in red_lines if r.strip()]

        ts = _now_iso(now)
        evidence_record: dict[str, Any] = {
            "target_level": target,
            "detail": clean_evidence,
            "recorded_at": ts,
        }

        if target == "L1":
            if not entry["rules"]:
                raise GraduationError(
                    "Promotion L0 -> L1 requires at least one distilled rule."
                )
            if actor_worker:
                entry["author_worker"] = actor_worker.strip()
            if actor_model:
                entry["author_model"] = actor_model.strip()
            evidence_record["by"] = entry["author_worker"]

        elif target == "L2":
            if not reviewer_worker or not reviewer_model:
                raise GraduationError(
                    "Promotion L1 -> L2 requires cross-model peer review "
                    "(both reviewer_worker and reviewer_model)."
                )
            author_w = (actor_worker or entry["author_worker"]).strip().lower()
            author_m = (actor_model or entry["author_model"]).strip().lower()
            rev_w = reviewer_worker.strip().lower()
            rev_m = reviewer_model.strip().lower()
            if rev_w == author_w:
                raise GraduationError(
                    f"Self-review forbidden for L2 graduation: reviewer_worker "
                    f"{reviewer_worker!r} matches author_worker."
                )
            if rev_m == author_m:
                raise GraduationError(
                    f"Cross-model review required for L2 graduation: reviewer_model "
                    f"{reviewer_model!r} matches author_model."
                )
            evidence_record["reproducer_worker"] = actor_worker or entry["author_worker"]
            evidence_record["reproducer_model"] = actor_model or entry["author_model"]
            evidence_record["reviewer_worker"] = reviewer_worker.strip()
            evidence_record["reviewer_model"] = reviewer_model.strip()

        elif target == "L3":
            if not accepted_by or not accepted_by.strip():
                raise GraduationError(
                    "Promotion L2 -> L3 requires production acceptance (`accepted_by`)."
                )
            evidence_record["accepted_by"] = accepted_by.strip()

        new_rev = int(doc["revision"]) + 1
        entry["level"] = target
        entry["evidence"].append(evidence_record)
        entry["next_step"] = (
            next_step.strip() if next_step is not None else self._default_next_step(target)
        )
        entry["updated_at"] = ts
        entry["updated_rev"] = new_rev
        entry["history"].append(
            {
                "rev": new_rev,
                "action": "promoted",
                "from_level": current,
                "to_level": target,
                "at": ts,
            }
        )

        doc["revision"] = new_rev
        doc["changelog"].append(
            {
                "rev": new_rev,
                "entry_id": entry_id,
                "action": "promoted",
                "level": target,
                "at": ts,
            }
        )
        self._save(doc, now=now)
        return entry

    def demote(
        self,
        entry_id: str,
        target_level: str,
        *,
        reason: str,
        by: str = "conductor",
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """Demote an entry (e.g., after a production regression) and bump revision."""
        target = _validate_level(target_level)
        if not reason.strip():
            raise GraduationError("Demotion requires a non-empty reason.")

        doc = self.load()
        entry = self._require_entry(doc, entry_id)
        current = entry["level"]
        if LEVEL_INDEX[target] >= LEVEL_INDEX[current]:
            raise GraduationError(
                f"Cannot demote {entry_id!r} from {current} to {target}; target must be lower."
            )

        ts = _now_iso(now)
        new_rev = int(doc["revision"]) + 1
        entry["level"] = target
        entry["next_step"] = f"Fix regression: {reason.strip()}"
        entry["updated_at"] = ts
        entry["updated_rev"] = new_rev
        entry["history"].append(
            {
                "rev": new_rev,
                "action": "demoted",
                "from_level": current,
                "to_level": target,
                "by": by,
                "reason": reason.strip(),
                "at": ts,
            }
        )
        doc["revision"] = new_rev
        doc["changelog"].append(
            {
                "rev": new_rev,
                "entry_id": entry_id,
                "action": "demoted",
                "level": target,
                "at": ts,
            }
        )
        self._save(doc, now=now)
        return entry

    def get_watermark(self, agent_id: str) -> dict[str, Any] | None:
        _validate_slug(agent_id, "agent_id")
        return _read_json(self.watermarks_dir / f"{agent_id}.json")

    def sync_for_agent(
        self,
        agent_id: str,
        *,
        min_level: str = "L0",
        tags: list[str] | None = None,
        force_full: bool = False,
        peek: bool = False,
        now: datetime | None = None,
    ) -> SyncResult:
        """Read baseline once per agent, then return only watermarked deltas."""
        _validate_slug(agent_id, "agent_id")
        min_lvl = _validate_level(min_level)
        min_idx = LEVEL_INDEX[min_lvl]
        tag_filter = {t.strip().lower() for t in (tags or []) if t.strip()}

        doc = self.load()
        current_rev = int(doc["revision"])
        wm_path = self.watermarks_dir / f"{agent_id}.json"
        wm = _read_json(wm_path)

        if wm is None or force_full:
            mode = "baseline"
            prev_rev = 0
        else:
            mode = "delta"
            prev_rev = int(wm.get("last_revision", 0))

        matched: list[dict[str, Any]] = []
        for entry in doc["entries"].values():
            if LEVEL_INDEX[entry["level"]] < min_idx:
                continue
            if tag_filter and not (set(entry.get("tags", [])) & tag_filter):
                continue
            if mode == "baseline" or int(entry["updated_rev"]) > prev_rev:
                matched.append(entry)

        matched.sort(key=lambda item: (int(item["updated_rev"]), item["entry_id"]))
        up_to_date = mode == "delta" and len(matched) == 0

        if not peek:
            new_wm = {
                "agent_id": agent_id,
                "last_revision": current_rev,
                "last_sync_mode": mode,
                "last_synced_at": _now_iso(now),
                "delivered_entry_ids": [e["entry_id"] for e in matched],
            }
            _atomic_write_json(wm_path, new_wm)

        return SyncResult(
            agent_id=agent_id,
            mode=mode,
            previous_revision=prev_rev,
            current_revision=current_rev,
            up_to_date=up_to_date,
            entries=matched,
            total_store_entries=len(doc["entries"]),
        )

    def render_brief_excerpts(
        self,
        *,
        min_level: str = "L2",
        tags: list[str] | None = None,
        entry_ids: list[str] | None = None,
    ) -> str:
        """Render verified rule excerpts ready to inline directly into a task brief."""
        min_lvl = _validate_level(min_level)
        min_idx = LEVEL_INDEX[min_lvl]
        tag_filter = {t.strip().lower() for t in (tags or []) if t.strip()}
        id_filter = set(entry_ids or [])

        doc = self.load()
        selected: list[dict[str, Any]] = []
        for entry in doc["entries"].values():
            if id_filter and entry["entry_id"] not in id_filter:
                continue
            if LEVEL_INDEX[entry["level"]] < min_idx:
                continue
            if tag_filter and not (set(entry.get("tags", [])) & tag_filter):
                continue
            selected.append(entry)

        selected.sort(key=lambda e: (-LEVEL_INDEX[e["level"]], e["entry_id"]))
        if not selected:
            return f"_No knowledge entries matched (min_level={min_lvl})._\n"

        lines: list[str] = []
        for idx, entry in enumerate(selected, start=1):
            lvl = entry["level"]
            label = LEVEL_LABELS[lvl]
            lines.append(
                f"### Excerpt {idx}: {entry['title']} "
                f"(Source: `{entry['source_path']}` | Level: `{lvl} - {label}`)"
            )
            for rule in entry.get("rules", []):
                lines.append(f"- Rule: {rule}")
            for red_line in entry.get("red_lines", []):
                lines.append(f"- Red Line: {red_line}")
            lines.append("")
        return "\n".join(lines).rstrip() + "\n"

    def export_markdown_index(self) -> str:
        """Render a human-readable Markdown graduation index table."""
        doc = self.load()
        entries = sorted(
            doc["entries"].values(),
            key=lambda e: (-LEVEL_INDEX[e["level"]], e["entry_id"]),
        )
        lines = [
            f"# Shared Knowledge Graduation Index (rev {doc['revision']})",
            "",
            "Levels: `L0` Raw | `L1` Distilled | `L2` Reproduced & Peer-Reviewed (no self-review) | `L3` Production-Verified",
            "",
            "| ID | Title | Source | Level | Latest Evidence | Next-Level Requirement |",
            "|---|---|---|---|---|---|",
        ]
        for entry in entries:
            ev_list = entry.get("evidence", [])
            latest_ev = ev_list[-1]["detail"] if ev_list else "—"
            lines.append(
                f"| `{entry['entry_id']}` | {entry['title']} | `{entry['source_path']}` "
                f"| `{entry['level']}` | {latest_ev} | {entry.get('next_step', '—')} |"
            )
        return "\n".join(lines) + "\n"

    @staticmethod
    def _require_entry(doc: dict[str, Any], entry_id: str) -> dict[str, Any]:
        if entry_id not in doc["entries"]:
            raise KeyError(f"Unknown entry_id: {entry_id!r}")
        return doc["entries"][entry_id]

    @staticmethod
    def _default_next_step(level: str) -> str:
        if level == "L0":
            return "Distill into concise actionable rules & red lines -> L1."
        if level == "L1":
            return "Reproduce in a concrete task + cross-model peer review -> L2."
        if level == "L2":
            return "Apply in a real production deliverable & pass acceptance -> L3."
        return "Verified in production (maintain on regression)."


def run_demo() -> int:
    """Run an end-to-end L0-L3 graduation + read-once delta sync demo."""
    print("=== Conductor L0-L3 Knowledge Graduation & Delta Sync Demo ===")
    with tempfile.TemporaryDirectory(prefix="conductor-mem-demo-") as tmp:
        store = SharedMemoryStore(Path(tmp) / "shared-memory")
        store.init_store()

        # 1. Create L0 raw note and distill to L1.
        store.add_entry(
            "atomic-writes",
            "Atomic JSON State Writes",
            "docs/protocols/atomic-io.md",
            summary="Notes on avoiding torn JSON files across concurrent readers.",
            tags=["reliability", "io"],
            author_worker="worker-coder-a",
            author_model="provider-alpha/coder-pro",
            initial_level="L0",
        )
        print("\n[1] Added 'atomic-writes' at L0 (Raw).")

        store.promote(
            "atomic-writes",
            "L1",
            evidence="Distilled atomic temp-file + fsync + os.replace contract.",
            rules=[
                "Write to a same-directory temp file, flush + os.fsync, then os.replace.",
                "Retry transient PermissionError with short exponential backoff.",
            ],
            red_lines=["Never open a shared heartbeat or lease file directly with mode 'w'."],
        )
        print("[2] Promoted 'atomic-writes' L0 -> L1 (Distilled).")

        # 2. Show anti-self-review gate blocking L2.
        try:
            store.promote(
                "atomic-writes",
                "L2",
                evidence="Self-tested locally.",
                reviewer_worker="worker-coder-a",
                reviewer_model="provider-alpha/coder-pro",
            )
        except GraduationError as err:
            print(f"[3] Anti-self-review gate blocked L2: {err}")

        # 3. Cross-model peer review succeeds -> L2, then production -> L3.
        store.promote(
            "atomic-writes",
            "L2",
            evidence="Reproduced in lease_heartbeat.py and verified by peer review.",
            reviewer_worker="worker-coder-b",
            reviewer_model="provider-beta/coder-fast",
        )
        store.promote(
            "atomic-writes",
            "L3",
            evidence="Zero torn-file errors across 7 days of automated task heartbeats.",
            accepted_by="conductor-maintainer",
        )
        print("[4] Graduated 'atomic-writes' L1 -> L2 (cross-model review) -> L3 (Production-Verified).")

        # 4. Agent baseline read -> watermark saved -> no-op delta -> new entry -> delta-only read.
        sync1 = store.sync_for_agent("worker-coder-b")
        print(
            f"[5] Agent 'worker-coder-b' sync #1: mode={sync1.mode} | "
            f"rev={sync1.previous_revision}->{sync1.current_revision} | "
            f"returned={len(sync1.entries)} entry"
        )

        sync2 = store.sync_for_agent("worker-coder-b")
        print(
            f"[6] Agent 'worker-coder-b' sync #2 (no changes): mode={sync2.mode} | "
            f"up_to_date={sync2.up_to_date} | returned={len(sync2.entries)} entries (0 tokens burned)"
        )

        store.add_entry(
            "three-column-proof",
            "Single-Master 3-Column Proof Review",
            "docs/workflows/proof-loop.md",
            rules=["Report every deliverable iteration with Baseline / After / Objective Evidence."],
            red_lines=["Never create parallel final_v2_new copies alongside master_path."],
            tags=["workflow", "review"],
            author_worker="worker-coder-b",
            author_model="provider-beta/coder-fast",
            initial_level="L1",
        )
        store.promote(
            "three-column-proof",
            "L2",
            evidence="Reproduced on sample build report and reviewed by independent model.",
            reviewer_worker="worker-coder-a",
            reviewer_model="provider-alpha/coder-pro",
        )
        sync3 = store.sync_for_agent("worker-coder-b")
        print(
            f"[7] Agent 'worker-coder-b' sync #3 (after new L2 rule): mode={sync3.mode} | "
            f"rev={sync3.previous_revision}->{sync3.current_revision} | "
            f"returned={[e['entry_id'] for e in sync3.entries]} (delta only)"
        )

        print("\n[8] Inline Brief Excerpts (min_level=L2):")
        print(store.render_brief_excerpts(min_level="L2").rstrip())

    print("\nDemo completed cleanly.")
    return 0


def _build_cli() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="L0-L3 knowledge graduation and read-once watermark delta sync CLI."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run a self-contained L0-L3 & delta sync demo.")

    p_init = sub.add_parser("init", help="Initialize a shared-memory directory.")
    p_init.add_argument("--store-dir", type=Path, required=True)

    p_add = sub.add_parser("add", help="Add a new L0 or L1 knowledge entry.")
    p_add.add_argument("--store-dir", type=Path, required=True)
    p_add.add_argument("--id", required=True)
    p_add.add_argument("--title", required=True)
    p_add.add_argument("--source", required=True)
    p_add.add_argument("--level", default="L0")
    p_add.add_argument("--rule", action="append", default=[])
    p_add.add_argument("--red-line", action="append", default=[])
    p_add.add_argument("--tag", action="append", default=[])
    p_add.add_argument("--author-worker", default="conductor")
    p_add.add_argument("--author-model", default="unspecified")

    p_prom = sub.add_parser("promote", help="Promote an entry by one level (L0->L1->L2->L3).")
    p_prom.add_argument("--store-dir", type=Path, required=True)
    p_prom.add_argument("--id", required=True)
    p_prom.add_argument("--to", required=True)
    p_prom.add_argument("--evidence", required=True)
    p_prom.add_argument("--rule", action="append", default=None)
    p_prom.add_argument("--reviewer-worker", default=None)
    p_prom.add_argument("--reviewer-model", default=None)
    p_prom.add_argument("--accepted-by", default=None)

    p_sync = sub.add_parser("sync", help="Run baseline or delta sync for an agent.")
    p_sync.add_argument("--store-dir", type=Path, required=True)
    p_sync.add_argument("--agent", required=True)
    p_sync.add_argument("--min-level", default="L0")
    p_sync.add_argument("--force-full", action="store_true")
    p_sync.add_argument("--peek", action="store_true")

    p_brief = sub.add_parser("export-brief", help="Render inline Markdown excerpts for a brief.")
    p_brief.add_argument("--store-dir", type=Path, required=True)
    p_brief.add_argument("--min-level", default="L2")
    p_brief.add_argument("--tag", action="append", default=[])

    p_md = sub.add_parser("export-md", help="Export Markdown graduation index table.")
    p_md.add_argument("--store-dir", type=Path, required=True)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_cli()
    args = parser.parse_args(argv)

    if args.command == "demo":
        return run_demo()

    store = SharedMemoryStore(args.store_dir)
    try:
        if args.command == "init":
            doc = store.init_store()
            print(json.dumps({"store_path": str(store.store_path), "revision": doc["revision"]}, indent=2))
            return 0
        if args.command == "add":
            entry = store.add_entry(
                args.id,
                args.title,
                args.source,
                rules=args.rule,
                red_lines=args.red_line,
                tags=args.tag,
                author_worker=args.author_worker,
                author_model=args.author_model,
                initial_level=args.level,
            )
            print(json.dumps(entry, indent=2))
            return 0
        if args.command == "promote":
            entry = store.promote(
                args.id,
                args.to,
                evidence=args.evidence,
                rules=args.rule,
                reviewer_worker=args.reviewer_worker,
                reviewer_model=args.reviewer_model,
                accepted_by=args.accepted_by,
            )
            print(json.dumps(entry, indent=2))
            return 0
        if args.command == "sync":
            res = store.sync_for_agent(
                args.agent,
                min_level=args.min_level,
                force_full=args.force_full,
                peek=args.peek,
            )
            print(json.dumps(asdict(res), indent=2))
            return 0
        if args.command == "export-brief":
            print(store.render_brief_excerpts(min_level=args.min_level, tags=args.tag), end="")
            return 0
        if args.command == "export-md":
            print(store.export_markdown_index(), end="")
            return 0
    except (ValueError, KeyError, GraduationError) as err:
        print(f"ERROR: {err}")
        return 2

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
