# Standard Multi-Agent Dispatch Brief Template (v2.1)

> **Purpose**: Eliminate context drift, passive-memory skips, cascading quota failures, and split-brain overwrites by putting verified rules, live model checks, lease fencing, and objective acceptance criteria directly inside every task brief.

---

## 5-Second Pre-Dispatch Gate (All Boxes Required Before Dispatch)

- [ ] **Live Model & Endpoint Verified**: Section 4 contains fresh command output (never dispatch from memory).
- [ ] **Knowledge Excerpts Inlined**: Section 3 embeds verified rule bullets from `memory_sync.py export-brief` (never just a folder link).
- [ ] **Single Master & Lease Locked**: Section 5 specifies `master_path`, pre-edit snapshot, archive manifest, and `lease_id`.
- [ ] **Quota Pool Probed & Failover Reserved**: Section 7 logs live worker pool health with at least 1 strong failover slot reserved.
- [ ] **Objective DoD & 3-Column Review Defined**: Section 6 lists runnable verification commands and the mandatory 3-column comparison table.

---

## Brief Template (Copy & Fill)

```markdown
# Dispatch Brief: <Short Task Title>

| Metadata | Value |
|---|---|
| `task_id` | `<YYYYMMDD-domain-slug>` (matches `state/heartbeats/<task_id>.json`) |
| `issue_key` | `<BOARD-42 or null>` |
| `lease_id` | `1` (incremented monotonically by conductor on confirmed-dead handoff; max auto-reassign = 1) |
| Dispatcher / Reviewer | `conductor` (cross-model peer reviewer: `<peer-worker>`) |
| Deadline / Launch Window | `<YYYY-MM-DDTHH:MM:SSZ>` (single heavy local job; stagger launches >= 5 min) |
| Heartbeat & Log Paths | Heartbeat: `state/heartbeats/<task_id>.json` \| Log: `state/logs/<task_id>.log` |

---

## 1. Goal & Scope

- **One-Line Objective**: <Concrete problem to solve and observable end state>
- **Deliverables**:
  1. `<relative/or/workspace/path/1>` — <format & acceptance requirement>
  2. `<relative/or/workspace/path/2>` — <format & acceptance requirement>
- **Explicit Non-Goals (Out of Scope)**:
  - <Do NOT refactor unrelated modules, introduce external DBs, or auto-push remotes>

---

## 2. Red Lines

### Task-Specific Guardrails
1. **Allowed write scope**: Only create or modify `<explicit file/dir allowlist>`. Never edit files outside scope.
2. **Sanitization**: Zero real credentials, API keys, personal file paths, emails, or private chat logs in code, fixtures, or demo output.

### System-Wide Hard Guardrails
- **Resource governance**: On a 16GB workstation, run at most 1 heavy local task at a time and stagger launches by >= 5 minutes. Never terminate unrelated user processes.
- **Billing gate**: Never invoke paid API tiers or disabled endpoints without explicit per-task human approval.
- **Lease fencing (single-master protection)**: Verify `my_lease_id == active_lease_id` before every heartbeat write and before committing to `master_path`. On `LeaseFencingError` (exit code `78`), stop immediately without touching `master_path`.
- **Evidence-driven reporting**: Every completion report must include exact verification commands and raw key output (no verbal "done" claims).
- **Read-once delta memory**: Read only the inlined excerpts below plus task-specific files; do not re-scan the entire shared-memory archive.

---

## 3. Mandatory Inlined Knowledge Excerpts (Generated via `memory_sync.py export-brief`)

> **Rule**: Never write "see shared memory folder." Paste the verified rules inline with source path and L0–L3 maturity level.

### Excerpt 1: <Rule Title> (Source: `<path>` | Level: `L2 - Reproduced & Peer-Reviewed`)
- Rule: <Actionable requirement 1>
- Rule: <Actionable requirement 2>
- Red Line: <Explicit prohibition>

### Excerpt 2: <Rule Title> (Source: `<path>` | Level: `L3 - Production-Verified`)
- Rule: <Actionable requirement 1>
- Red Line: <Explicit prohibition>

---

## 4. Pre-Dispatch Live Model & Endpoint Check

| Check Item | Observed Result |
|---|---|
| Target Worker ID | `<e.g., worker-coder-a>` |
| Invocation Entrypoint | `<CLI / API / IDE bridge>` |
| Config Path | `<sanitized config path>` |
| Read-Only Probe Command | `<command verifying version/active model/health>` |
| Probe Output Summary | `<1-3 lines of real probe output with timestamp>` |
| Confirmed Effective Model | `<exact model identifier, e.g., provider-alpha/coder-pro>` |
| Environment Preconditions | `<Python 3.10+, free RAM > 6GB, no competing heavy job>` |
| Verified At | `<YYYY-MM-DDTHH:MM:SSZ>` |

---

## 5. Single-Master Path, Snapshot, Fencing & Archive Manifest

- **Master Deliverable (`master_path`)**: `<single canonical path>` (never create parallel `final_v2_new` copies)
- **Workspace Artifact (`artifact_path`)**: `<staged workspace file or dir checked for mtime>`
- **Pre-Edit Snapshot**: `<state/snapshots/<file>_YYYYMMDD-HHMMSS.bak or baseline git commit hash>` (for brand-new files: state `initial creation; tag baseline on acceptance`)
- **Fenced Commit Contract**: Stage writes to a temporary file, then commit via `commit_artifact_with_fencing()` (`verify_lease -> same-dir temp -> fsync -> os.replace`).
- **Archive Manifest (Verified on Completion)**:
  1. Source / script path: `<path>`
  2. Deliverable / test report path: `<path>`
  3. Execution & verification log path: `state/logs/<task_id>.log`
  4. Human task board comment: post summary + local paths only (never upload large binaries).

---

## 6. Acceptance Criteria (DoD) & Mandatory 3-Column Comparison

### Objective Verification Commands
1. `<e.g., python3 -m unittest discover -s tests -v>` -> 0 failures.
2. `<e.g., privacy grep check>` -> 0 matches for restricted strings.
3. All items in the Archive Manifest exist and pass lease-fencing verification.

### Mandatory 3-Column Comparison Table (Required in Completion Report)

| Item / Metric | Baseline (Before) | Result (After) | Objective Evidence (Command Output / Path) |
|---|---|---|---|
| `<deliverable 1>` | `<previous state or "did not exist">` | `<new state>` | `<command + excerpt>` |
| `<deliverable 2>` | `<previous state>` | `<new state>` | `<command + excerpt>` |

> *For visual or iterative media/3D proofs, include the same-camera 3-column review:*
> `Improved` | `Not Good Enough` | `Regressed`

---

## 7. Quota Pool Probe & Reserved Failover Slot

- **Probed At**: `<YYYY-MM-DDTHH:MM:SSZ>`
- **Pool Snapshot** (from `templates/capability-quota-ledger.json`):

| Worker | Effective Model | Status | Notes / Quota Headroom |
|---|---|---|---|
| `<primary-worker>` | `<model>` | `available` (**Primary**) | `<healthy headroom>` |
| `<failover-worker>` | `<model>` | `available` (**Reserved Failover**) | `<probed healthy; held in reserve>` |
| `<exhausted-worker>` | `<model>` | `rate_limited` (HTTP 429) | `<skip until reset_at>` |

- **Failover Trigger**: Only if heartbeat age > 15 min -> tagged `suspected-stale` -> PID absent (with start-time check) and artifact/log `mtime` quiet for 60s -> conductor increments `active_lease_id` and dispatches the reserved failover worker (max 1 auto-reassign).
- **Guardrail Confirmation**: `[ ]` Confirmed primary strong model was not spent on low-value pre-flight probing.

---

## 8. Post-Task Ledger Writeback (3 Lines, Filled by Conductor)

- **Empirical Metrics**: Duration `<X min>` | Rework rounds `<Y>` | Quota burn `<low/med/high>` | Failover triggered `<no / yes (lease=2)>`
- **Root Cause & Pitfalls**: `<entry/model/rule gap observed, or "none">`
- **Ledger & Memory Update**: Capability ledger updated `[ ] (YYYY-MM-DD)` | Knowledge graduation change `<none / promoted entry X to L2/L3>`
```

---

## Sanitized Worked Example

```markdown
# Dispatch Brief: Implement Atomic Heartbeat & Lease Fencing Core

| Metadata | Value |
|---|---|
| `task_id` | `20261221-core-lease-heartbeat` |
| `issue_key` | `BOARD-18` |
| `lease_id` | `1` |
| Dispatcher / Reviewer | `conductor` (cross-model peer reviewer: `worker-coder-b`) |
| Deadline / Launch Window | `2026-12-21T18:00:00Z` |
| Heartbeat & Log Paths | Heartbeat: `state/heartbeats/20261221-core-lease-heartbeat.json` \| Log: `state/logs/20261221-core-lease-heartbeat.log` |

- **Goal**: Implement `src/lease_heartbeat.py` and `tests/test_lease_heartbeat.py` using Python 3.10+ stdlib only, covering atomic writes, 4-quadrant stale-vs-dead detection, and stale-lease fencing quarantine.
- **Inlined Rule (`atomic-writes`, `L3`)**: Write to same-directory temp file -> `flush()` -> `os.fsync()` -> `os.replace()`. Never open heartbeat or lease files directly with `open(..., "w")`.
- **Pool Allocation**: Primary = `worker-coder-a` (`provider-alpha/coder-pro`); Reserved Failover = `worker-coder-b` (`provider-beta/coder-fast`); Skipped = `worker-free-c` (`429 rate_limited`).
- **Verification**: `python3 -m unittest discover -s tests -v` (all tests pass, exit code 0).
```
