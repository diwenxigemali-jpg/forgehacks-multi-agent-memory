# Conductor — Shared-Memory Multi-Agent Kit

> One entry point, read-once delta memory (`L0–L3`), and lease-fenced atomic heartbeats for heterogeneous AI agent teams — built in pure Python 3.10+ stdlib with zero database dependencies.

---

## Why Conductor?

Running a heterogeneous team of AI agents daily on a single laptop plus free cloud tiers quickly exposes four real-world failure modes that toy demos hide:

1. **Context repetition & token burn** — Re-explaining project rules, style standards, and current state to every agent wastes quotas.
2. **Collected ≠ learned** — Dropping notes into a shared folder does not mean agents read or apply them; passive memory is skipped under deadline pressure.
3. **Cascading free-tier quota exhaustion** — Dispatching heavy work without probing live quotas and empirical model reliability causes mid-task `429` failures and blind retries.
4. **Silent crashes & split-brain overwrites** — Naive timeouts ("no output for 15 min → auto-replace") spawn duplicate workers that corrupt the same master deliverable.

**Conductor** packages the lightweight, local-first coordination primitives built to eliminate all four problems using only plain Markdown, atomic JSON files, and the Python standard library.

---

## Architecture (Text Diagram)

```text
                           +---------------------------+
                           |         Human User        |
                           | (Single Entry Point / DoD)|
                           +-------------+-------------+
                                         |
                                         v
                           +---------------------------+
                           |         Conductor         |
                           |  (Dispatcher & Inspector) |
                           +---+---------+---------+---+
                               |         |         |
         +---------------------+         |         +----------------------+
         |                               |                                |
         v                               v                                v
+------------------+          +---------------------+          +---------------------+
|  Shared Memory   |          |  Capability & Quota |          |   Lease Authority   |
| (memory_sync.py) |          |       Ledger        |          | (lease_heartbeat.py)|
|------------------|          |---------------------|          |---------------------|
| - L0 Raw         |          | - Empirical metrics |          | - leases/<id>.json  |
| - L1 Distilled   |          | - Live 200/429 pool |          | - Monotonic lease_id|
| - L2 Peer-Rev'd  |          | - Reserved failover |          | - Max 1 auto-handoff|
| - L3 Prod-Valid  |          | - Paid tier gate    |          |                     |
| - Agent watermk  |          +----------+----------+          +----------+----------+
+--------+---------+                     |                                |
         | inline L2/L3                  | select primary +               | grant lease_id
         | rule excerpts                 | reserve failover               | (read-only)
         +---------------+---------------+                                |
                         |                                                |
                         v                                                v
               +-------------------+                            +-------------------+
               |  Dispatch Brief   |--------------------------->|   Agent Workers   |
               | (dispatch-brief)  |                            | (CLI / IDE / API) |
               +-------------------+                            +----+---------+----+
                                                                     |         |
                                        atomic heartbeat             |         | fenced commit
                                        (temp->fsync->replace)       |         | (verify lease_id)
                                                                     v         v
                                                       +-----------------+ +------------------+
                                                       | state/heartbeats| |  Single Master   |
                                                       |  /<task>.json   | |  (master_path)   |
                                                       +--------+--------+ +------------------+
                                                                |                    ^
                                                 stale > 15m?   |                    | stale lease
                                                 PID + mtime    v                    | BLOCKED ->
                                                       +-----------------+ +---------+--------+
                                                       | 4-Quadrant Check| | state/quarantine/|
                                                       | Suspected Stale | | + alert log      |
                                                       | vs Confirm Dead | +------------------+
                                                       +-----------------+
```

### Core Design Principles

- **Zero-Database, Local-First Atomicity**: Every state mutation uses `same-directory temp file -> flush() -> os.fsync() -> os.replace()` with short backoff retries. No cross-host SQLite locks or external DB setup required.
- **L0–L3 Knowledge Graduation (`src/memory_sync.py`)**:
  - `L0 Raw` → `L1 Distilled` (requires concrete rules) → `L2 Reproduced & Peer-Reviewed` (enforces **cross-model peer review**: `reviewer_worker != author_worker` and `reviewer_model != author_model`) → `L3 Production-Verified`.
  - Each agent reads the baseline once, stores a revision watermark, and reads **only changed entries** on subsequent syncs.
  - Verified rules (`L2`/`L3`) are exported directly into task briefs via `export-brief` instead of relying on passive folder reads.
- **Stale ≠ Dead + Two-Gate Lease Fencing (`src/lease_heartbeat.py`)**:
  - Missed heartbeats (`> 15 min`) tag a task `suspected-stale` and trigger a dual-signal check: **OS PID liveness (with start-time PID-reuse defense)** + **recursive artifact/log `mtime`**.
  - Alive-but-silent workers are **never** auto-killed or replaced.
  - Only confirmed-dead tasks bump `active_lease_id` (`+1`, capped at 1 automatic reassignment).
  - If a zombie worker with a revoked `lease_id` wakes up, both its heartbeat update (exit code `78`) and its master write are rejected — the stale payload is moved to `state/quarantine/` and `master_path` remains untouched byte-for-byte.

---

## Repository Structure

```text
.
├── LICENSE
├── README.md
├── src/
│   ├── __init__.py
│   ├── lease_heartbeat.py               # Protocol v1.1 atomic heartbeats, 4-quadrant inspector & lease fencing
│   └── memory_sync.py                   # L0-L3 knowledge graduation, watermark delta sync & brief excerpt renderer
├── templates/
│   ├── capability-quota-ledger.json     # Sanitized empirical capability & live quota pool ledger
│   └── dispatch-brief.md                # Standard v2.1 dispatch brief with inline rules & 3-column review
└── tests/
    ├── __init__.py
    ├── test_lease_heartbeat.py          # Atomic I/O, real subprocess stale/dead scenarios, fencing quarantine
    └── test_memory_sync.py              # L0-L3 gates, anti-self-review, delta watermarks & template validation
```

---

## 2-Minute Quickstart

**Prerequisites**: Python 3.10+ (zero external packages required; `psutil` is automatically used if installed, with built-in stdlib fallbacks).

```bash
# 1. Run the full automated test suite
python3 -m unittest discover -s tests -v

# 2. Run the interactive L0-L3 graduation & delta-sync demo
python3 src/memory_sync.py demo

# 3. Run the interactive stale-vs-dead & lease-fencing demo
python3 src/lease_heartbeat.py demo
```

---

## Demo Walkthrough

### Demo 1: L0–L3 Knowledge Graduation & Read-Once Delta Sync

```bash
python3 src/memory_sync.py demo
```

What this demonstrates in an isolated temporary directory:
1. Registers a new `L0` raw entry (`atomic-writes`) and distills it to `L1`.
2. Attempts self-review promotion to `L2` — **blocked** by `GraduationError` (same worker/model).
3. Completes cross-model peer review (`worker-coder-b` / `provider-beta/coder-fast`) to `L2`, then production acceptance to `L3`.
4. Runs `sync_for_agent("worker-coder-b")`:
   - Sync #1 delivers the baseline and saves the agent's watermark revision.
   - Sync #2 (no store changes) returns **0 entries** (`up_to_date=True`, zero redundant context tokens).
   - After adding & graduating a second rule (`three-column-proof`), Sync #3 returns **only the new delta entry**.
5. Renders ready-to-paste Markdown excerpts (`min_level=L2`) for `templates/dispatch-brief.md`.

You can also drive the CLI step by step against any local directory:

```bash
python3 src/memory_sync.py init --store-dir /tmp/conductor-demo-mem
python3 src/memory_sync.py add --store-dir /tmp/conductor-demo-mem \
  --id atomic-io --title "Atomic JSON Writes" --source docs/io.md \
  --level L1 --rule "Always write temp -> fsync -> os.replace." \
  --red-line "Never open shared state files directly with mode 'w'." \
  --author-worker worker-coder-a --author-model provider-alpha/coder-pro
python3 src/memory_sync.py sync --store-dir /tmp/conductor-demo-mem --agent worker-coder-b
python3 src/memory_sync.py export-md --store-dir /tmp/conductor-demo-mem
```

### Demo 2: Stale-vs-Dead Detection & Lease Fencing Quarantine

```bash
python3 src/lease_heartbeat.py demo
```

What this demonstrates using a controlled child subprocess in an isolated temporary directory:
1. Issues `active_lease_id = 1` for `worker-coder-a` and writes an atomic heartbeat recording its real OS PID and process start time.
2. **Scenario 2 (Silent Stall / Suspected Stale)**: Fast-forwards the clock 20 minutes while the subprocess is still alive → `inspect_task()` returns `verdict=suspected_stale_alive`, `should_reassign=False`, and tags `suspected-stale` **without killing or replacing the worker**.
3. **Scenario 1 (Confirmed Dead)**: Terminates the controlled test child process → `inspect_task()` verifies the PID is gone and returns `verdict=confirmed_dead_reassignable`, `should_reassign=True`.
4. Conductor bumps `active_lease_id` to `2` (`reassigned_count=1`) for failover worker `worker-coder-b`, which commits a valid master deliverable.
5. **Scenario 3 (Fencing Block)**: Simulated zombie `worker-coder-a` (`lease_id=1`) wakes up and attempts to overwrite `master_path` → **blocked** with `LeaseFencingError`, stale payload moved into `state/quarantine/`, `FENCING_VIOLATION` appended to the alert log, and `master_path` remains untouched.

### Templates Included

- **[templates/dispatch-brief.md](templates/dispatch-brief.md)**: Standard v2.1 task brief featuring the 5-second pre-dispatch gate, inline knowledge excerpt section, live model verification table, single-master + fencing rules, mandatory 3-column comparison table, and 3-line post-task writeback.
- **[templates/capability-quota-ledger.json](templates/capability-quota-ledger.json)**: Sanitized empirical worker ledger tracking first-pass acceptance rate, rework rounds, live HTTP 200/429 quota state, reserved failover slots, tier restrictions (`strong` vs `light`), and human-gated paid escalation.

---

## Running Tests

```bash
python3 -m unittest discover -s tests -v
```

Covered scenarios:
- Atomic write integrity, temporary-file cleanup, and `task_id` path-traversal rejection.
- Full Protocol v1.1 field passthrough preservation (`resuming`, `paused`, `checkpoint_path`, `checkpoint_seq`, `stage`, `progress_pct`, `master_path`, `work_dir`, `exit_code`, `ended_at`, `deadline`).
- Real-subprocess destructive tests for all three acceptance scenarios (Confirmed Dead + 1-reassign cap, Silent Stall / Suspected Stale, Stale Lease Fencing Quarantine) plus PID-reuse protection.
- Strict `L0 → L1 → L2 → L3` graduation enforcement, cross-model anti-self-review checks, demotion audit trail, per-agent watermark delta sync, brief excerpt rendering, and template integrity checks.

---

## License

MIT License — see [LICENSE](LICENSE).
