# AttentionOrg

### A Temporal workflow for durable order release — with role-specialized LLM steps and closed-loop attention control

**AttentionOrg is a Temporal Python project.** It runs an 8-order release campaign inside a single durable `AttentionOrgWorkflow`: six role-specialized LLM steps process each order, a human approves or rejects the final release through Temporal Signals, and an unanswered approval expires through a durable Temporal timer. A deterministic attention controller runs inside the same Workflow, on top of Temporal's state and Event History.

Temporal is the execution backbone — not a side integration. Signals carry human decisions. Durable timers enforce approval deadlines. Event History is the source of truth. The Temporal Worker hosts the Workflow and Activities. Temporal's Replayer verifies that recovery is deterministic.

On top of that runtime, AttentionOrg adds three things Temporal does not prescribe: **role-scoped attention budgets**, a **closed-loop homeostasis controller** (compression, focus/rest, fairness, concurrency, quality and budget guards), and **evidence gates** for LLM output (grounding, deterministic order rules, allowed answers, confidence, approval context).

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Temporal](https://img.shields.io/badge/Temporal-1.38-1F6FEB)
![Tests](https://img.shields.io/badge/tests-93%20passing-brightgreen)
![License](https://img.shields.io/badge/license-Apache--2.0-blue)

> **v2 in one line:** peak attention load **0.536** (v1: 0.697; **−23.1%**), **0** calls above the 0.55 high-water mark, business outcomes held at **8/8** with **0** validation failures, extra tokens in the same range (+8.6k), and **34 control actions** executed by the controller.

---

## Scope of v2.0.0

v2.0.0 is a complete vertical slice around **one Temporal workflow** and **one business process**: order release with human approval. It keeps the v1 architecture and focuses the release on one product feature: **lower attention load**.

It ships:

- **One Temporal Workflow** — `AttentionOrgWorkflow` in [`attention_org/workflows.py`](attention_org/workflows.py), plus three Activities, a Worker, a CLI launcher, and a human-signal CLI.
- **One 6-role order-release plan** — `intake → payment_check / inventory_check / risk_check → supervisor → release → human approval` (v2 plan/policies in [`plans/`](plans); v1 plans retained for reproducing v1.0.0).
- **One attention controller** — deterministic functions in [`attention_org/controller.py`](attention_org/controller.py), called by the Workflow; all control state is durable Workflow state.
- **Tiered prompt contracts** — lean contracts for intake, the three checks, and release; full evidence contract for supervisor; plus wider compression coverage (15% upstream threshold) and a 0.55 high-water setpoint. Budgets are unchanged from v1.
- **One evaluation campaign** — 8 orders, two conditions (`temporal_only` vs `attention_org`), same plan, prompts, model, data, human script, and Temporal runtime.
- **Recovery demonstrations** — worker failure while an approval is pending, worker failure while inference is in flight, and deterministic Event History replay.
- **93 automated tests** covering the Workflow state machine, controller, quality gates, order rules, evaluation gates, and v2 design guardrails.

The extension points are deliberate: add a plan, a policy, domain postconditions in [`rules.py`](attention_org/rules.py), or a provider adapter. The Temporal execution model and controller stay the same.

## Temporal at the core

AttentionOrg is built directly on the **Temporal Python SDK** (`temporalio==1.38.0`), Temporal CLI/Server, and Temporal's durable execution primitives.

| Temporal primitive | How AttentionOrg uses it | Where |
|---|---|---|
| **Workflow** | `AttentionOrgWorkflow` owns all orchestration state: tasks, steps, leases, fencing epochs, approvals, cooldowns, calibration, quality/budget state, and the ledger. Time comes from `workflow.time()`. | `attention_org/workflows.py` |
| **Activities** | `run_agent_step` performs one model call; `compress_agent_context` performs one compression call; `write_run_artifacts` projects the final result. Activities do I/O; the Workflow makes decisions. | `attention_org/activities.py` |
| **Signals** | `human_approval`, `human_interrupt`, `human_resume`, `human_note` — human decisions and interventions arrive as Temporal Signals and enter the same ledger. | `attention_org/workflows.py`, `human_cli.py` |
| **Queries** | `get_pending_approvals` (approval context), `get_status` (workflow/controller state), `get_ledger`, `get_task_result`. | `attention_org/workflows.py`, `human_cli.py` |
| **Durable timers** | `approval_timeout_seconds` sets `expires_at`; the Workflow waits on a Temporal timer. Cooldowns also use `workflow.wait_condition(timeout=...)` / workflow time. | `_next_timer_delay`, `_expire_pending_approvals` |
| **Worker & Task Queue** | `python -m attention_org.worker` polls the task queue and hosts the Workflow and Activities; `start-temporal.ps1` runs a local Temporal dev server with SQLite and UI. | `attention_org/worker.py`, `scripts/start-temporal.ps1` |
| **Event History & Replay** | Event History is the recovery source. Recovery demos kill the Worker, restart it, and replay the recorded histories with Temporal's `Replayer`. | `scripts/approval_recovery_demo.py`, `scripts/crash_replay_demo.py` |
| **Retry & fencing** | Temporal-level Activity retry is capped at one attempt; the Workflow performs bounded retries and re-checks lease/fence before each attempt. Stale results are discarded, not applied. | `_run_lease`, `_stale_reason` |
| **Client / CLI** | `start_workflow.py` starts a Workflow through the Temporal client; `human_cli.py` sends Signals and Queries to a running Workflow; `evaluation.py` runs both conditions inside a local Temporal environment. | `attention_org/start_workflow.py`, `human_cli.py`, `evaluation.py` |

### Why this workflow needs Temporal

Order release is a **durable, human-gated process**, not a single prompt:

1. **It waits for a human.** The release recommendation must stop and wait for an approver. That wait may last seconds or hours and must survive process restarts. → Temporal **Signal** + Workflow state.
2. **It expires cleanly.** If nobody answers, the order must become `expired` at a deadline — never auto-approved. → Temporal **durable timer** + deterministic Workflow decision.
3. **It keeps per-order state.** Eight orders move through multiple steps concurrently, each with leases, budgets, and approvals. → one **Workflow** owning all state.
4. **Failures must be safe.** Worker crashes, model errors, and retries must not double-apply a decision. → **Event History**, **fencing**, bounded retries, and **Replay**.
5. **The process must be auditable.** We need to answer *why* an order was compressed, scheduled, paused, approved, or expired. → a single **ledger** whose events are produced by deterministic Workflow code and rebuilt on replay.

A prompt chain or a single chat completion has no durable timer, no Signal, no per-order state, no Worker boundary, and no replay. A custom script would have to rebuild a workflow engine around the problem. AttentionOrg uses Temporal for exactly these responsibilities, then layers attention control and quality gates on top.

## How an order moves through the Workflow

```mermaid
flowchart LR
    H["Human approver / operator"] -- "Temporal Signals" --> CLI["human_cli"]
    CLI -- "Signal / Query" --> W

    subgraph T["Temporal Worker + durable Workflow"]
        W["AttentionOrgWorkflow<br/>tasks · steps · leases · approvals · ledger"]
        W -- "Activity: run_agent_step" --> M["DeepSeek / pluggable LLM"]
        W -- "Activity: compress_agent_context" --> M
        W -- "Activity: write_run_artifacts" --> A[("runs/&lt;run-id&gt;")]
    end

    C["controller.py<br/>pure functions"] -.-> W
    V["validation.py · rules.py<br/>evidence + order rules"] -.-> W
```

The plan is a small DAG per order:

| Step | Role sees | Produces | Enforced by the Workflow |
|---|---|---|---|
| `intake` | Order record + stock record | Order facts | Six-field output contract |
| `payment_check` | Order + payment policy + intake handoff | `pass` / `fail` | `allowed_answers`, verbatim grounding, `order_payment` postcondition |
| `inventory_check` | Order + stock record + fulfillment policy + intake handoff | `sufficient` / `insufficient` | `allowed_answers`, grounding, `order_inventory` postcondition |
| `risk_check` | Order + risk policy + intake handoff | `standard` / `high_value` | `allowed_answers`, grounding, `order_risk` postcondition |
| `supervisor` | All six records + three reviewer handoffs | `approve` / `reject` | `allowed_answers`, grounding, `order_supervisor_consistency` postcondition |
| `release` | Supervisor handoff only | Final `approve` / `reject` | Answer must be supported upstream; evidence must be a subset of supervisor evidence |
| **Human approval** | Approval context: recommendation, confidence, evidence, open questions, low-confidence flag, `expires_at` | `approved` / `rejected` / timed out | Temporal **Signal** or **durable timer**; terminal `completed` / `rejected` / `expired` |

### The approval path is pure Temporal

1. `release` passes validation. The Workflow sets the task to `awaiting_approval`, creates an `ApprovalRequest` with `expires_at = now + approval_timeout_seconds`, and records `human_notification`.
2. The Workflow calls `workflow.wait_condition(...)` with a timeout derived from the approval deadline (or cooldown, whichever is earlier). No process sleeps; the Worker is free.
3. `python -m attention_org.human_cli approvals --workflow-id ...` sends a **Query** (`get_pending_approvals`) and prints the approval context.
4. `... approve` / `... reject` sends a **Signal** (`human_approval`) with an `approval_id`. The Workflow validates the approval, records `human_approval`, and finishes `completed` or `rejected`.
5. If no Signal arrives before `expires_at`, the **durable timer** fires. The Workflow records `approval_expired`, sets the task to `expired`, and keeps the release recommendation in the step output for audit. Late Signals are rejected and recorded with `late_signal_actor`.
6. Worker failure while the approval is pending does not lose the approval. The pending request and `expires_at` are Workflow state in Event History; after restart the Workflow still shows the same approval, and the approver can approve or let it expire.

The exact same human path exists for `human_interrupt` (pause + revoke lease), `human_resume` (requires the current `pause_epoch`), and `human_note` (audit-only ledger note).

### The failure path is also Temporal

- Each model call is a lease-bound **Activity** attempt. The Activity is retried by the Workflow loop, not silently by the SDK (`RetryPolicy(maximum_attempts=1)`); before every retry the Workflow re-checks lease state and fencing.
- A revoked or superseded lease produces a stale result. The Workflow discards it (`lease_result_discarded` / `lease_error_discarded`), never applies it, and requeues the step.
- Every failed attempt is recorded (`lease_attempt_failed` + call log) so retries are auditable.
- Crash recovery is demonstrated in two places:
  - **Approval pending:** kill the Worker → restart → the same pending approval survives → approve to `completed`, let it expire, or stay down past the deadline and still see `expired` on recovery; all Event Histories replay.
  - **Inference in flight:** kill the Worker during a model call → restart → the lease is recovered and the Workflow completes; Replayer succeeds.

## The attention controller: what AttentionOrg adds to Temporal

Temporal owns **durability**; AttentionOrg's controller owns **how much attention each role gets, and when**. The controller is deterministic: pure functions in [`controller.py`](attention_org/controller.py), driven by `workflow.time()` and durable Workflow fields. It runs inside the Workflow, so every control decision is replayable and written to the same ledger.

| Control loop | What it observes | What it does | Ledger event(s) |
|---|---|---|---|
| **Pressure + actual usage** | Estimated pressure; actual `prompt_tokens / attention_budget_tokens` from each inference | Asymmetric EWMA calibration; predicted pressure; drives compression, admission, scoring, concurrency | `lease_granted`, `pressure_overshoot` |
| **Context compression** | Predicted pressure > high threshold | Compression Activity; re-estimates target step; rejects if no gain | `context_compressed`, `context_compression_rejected`, `compression_failed` |
| **Context expansion** | Predicted pressure < low threshold and plan allows it | Adds permitted upstream fields within high threshold and minimum gain | `context_expanded`, `context_expansion_skipped` |
| **Focus / rest** | Rolling focus fraction and focus streak | Cooldown after sustained focus; rest scales with overshoot | `cooldown_started` |
| **Fairness** | Candidate wait time | Wait-aware boost after grace; next-available-slot priority after guarantee | `fairness_boost_applied`, `fairness_guaranteed` |
| **Adaptive concurrency** | Active predicted pressure, quality stress, budget stress | Downshift/restore the effective concurrency limit; never preempts in-flight calls | `concurrency_limit_changed` |
| **Quality guard** | Recent validation/execution failure rate | Tightens compression threshold and reduces concurrency | `quality_guard_engaged/released` |
| **Token budget guard** | Actual spent + in-flight reservation + next lease projection | `tight` / `exhausted` admission control; blocks new work when exhausted | `budget_guard_changed`, `budget_admission_denied` |
| **Human gate** | Approval Signals and durable timer | Approve, reject, expire, pause, resume | `human_approval`, `approval_expired`, `human_interrupt`, `human_resume` |

All controller state is part of the Workflow, so Temporal replay reconstructs the same control decisions. All controller actions are captured in `ledger.jsonl` and summarized in `metrics.loops`.

### What changed in v2

v2 keeps the same Temporal Workflow, model (`deepseek-flash`), data, human script, quality gates, and **attention budgets** as v1. Both conditions share the v2 plan and prompts; only `controller_mode` differs (`temporal_only` = no controller; `attention_org` = enabled).

| Change | v1.0.0 | v2.0.0 | Why |
|---|---|---|---|
| Prompt contracts | full contract on every step | **lean contract** for intake, the three checks, and release; **full contract** for supervisor | Cut fixed prompt overhead on short steps while keeping the strongest evidence contract on the decision step |
| Compression coverage | upstream ≥ 20% of budget | upstream **≥ 15%** of budget | Medium-sized supervisor handoffs are worth compressing too; all 8 orders compress |
| Attention high-water threshold | 0.70 | **0.55** | The controller intervenes earlier; no inference runs above the new high-water mark |
| Attention budgets | v1 values | **unchanged** | Load reduction comes from less context, not more quota |
| Data, human script, quality gates | v1 | **unchanged** | Results stay comparable and quality cannot be relaxed |

**Attention load** is actual context pressure: prompt tokens divided by the role's attention budget.

| Metric | v2 temporal_only | v2 attention_org | v1 attention_org |
|---|---:|---:|---:|
| Peak actual context pressure | 0.735 | **0.536** | 0.697 |
| Mean actual context pressure | 0.503 | **0.477** | 0.601 |
| Calls above high (v2: 0.55; v1: 0.70) | 8 | **0** | 0 |
| Calls above hard (0.80) | 0 | 0 | 0 |

- vs v1 `attention_org`: peak **−23.1%**, mean **−20.6%**.
- vs the same-workflow v2 baseline: peak **−27.1%**, mean **−5.0%**.
- Per-step peak actual pressure in v2: intake **0.406**, checks **0.536**, supervisor **0.531** (8/8 compressed), release **0.474**.

### Token envelope

v2 spends its extra tokens in the same range as v1 while using fewer tokens in total:

| Metric | v2 temporal_only | v2 attention_org | v1 attention_org |
|---|---:|---:|---:|
| Total tokens | 70,083 | **78,716** | 90,899 |
| Extra tokens vs baseline | — | **+8,633 (+12.3%)** | +7,048 (+8.4%) |

The extra spend stays in the same single-digit-thousand range as v1 (+8.6k vs +7.0k; inside the +10k guardrail), while total tokens fall **13.4%** versus v1. Attention load is the product feature; the token envelope is the constraint.

### Control actions executed in v2

The controller executed **34 control actions** in the v2 campaign:

| Action | Count | Notes |
|---|---:|---|
| Context compressions | **8** | Every supervisor step; predicted pressure moved below the 0.55 threshold |
| Concurrency-limit adjustments | **6** | Downshifts and recoveries driven by active predicted pressure |
| Focus cooldowns | **1** | Restores attention rhythm after sustained focus |
| Fairness boosts | **15** | Wait-aware weighting after grace |
| Fairness guarantee grants | **4** | Priority for the next available slot |
| Calibration samples | **48** | Actual-vs-estimated feedback (not counted in the 34 actions) |

**Quality is not traded away:** both conditions return **8/8 correct release recommendations** and **8/8 expected outcomes** — 4 `completed`, 3 `rejected`, 1 `expired`. Each condition records 7 human approve/reject Signals and one durable 10-second approval expiry (ORD-1003); validation failures are **0**; the campaign grounds **241** evidence items for `attention_org` vs 227 for the baseline. The activation gate passes.

This is the core claim of v2: **leaner context contracts plus earlier compression lower peak attention load by 23% versus v1, while quality stays at 8/8 with zero validation failures, extra token spend stays in the same range, and every control action remains auditable and replayable.**

## Quickstart

**Stack:** Windows, Python 3.12, PowerShell, Temporal Python SDK 1.38, Temporal CLI 1.11 / local dev server 1.33.

### 1. Install

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe scripts\bootstrap_temporal_cli.py
```

`bootstrap_temporal_cli.py` triggers the Python SDK's download of the Temporal CLI into `.temporal-cli/`.

### 2. Configure the model key

```powershell
$env:DEEPSEEK_API_KEY = '<your-deepseek-api-key>'

# Optional: persist for new processes
[Environment]::SetEnvironmentVariable('DEEPSEEK_API_KEY', '<your-deepseek-api-key>', 'User')
```

The key is read from the environment; it is never written to the repository.

### 3. Run the Temporal campaign

One command starts a local Temporal environment, a Worker, and the scripted human approver, then runs both conditions:

```powershell
.\scripts\run-eval.ps1 -Provider deepseek -RunId eval-local
```

Outputs under `runs/eval-local/`:

- `eval_report.md`, `eval_summary.json`
- `temporal_only/` and `attention_org/`: `result.json`, `ledger.jsonl`, `steps.jsonl`, `metadata.json`

The command prints the activation-gate result. Raw runs are excluded from git; event histories from the recovery demos are written under their run directories.

### 4. Run Temporal and drive approvals yourself

Start Temporal and the Worker in separate terminals:

```powershell
# Terminal 1: local Temporal dev server; UI at http://localhost:8233
.\scripts\start-temporal.ps1

# Terminal 2: Temporal Worker on the task queue
.\scripts\run-worker.ps1

# Terminal 3: start an order-release Workflow (long approval window for manual review)
.\.venv\Scripts\python.exe -m attention_org.start_workflow --run-id order-demo --approval-timeout-seconds 120
```

Now inspect the Workflow in two ways:

```powershell
# Temporal UI: open http://localhost:8233 and select workflow attention-org-order-demo
# Temporal CLI (optional): show Event History
.\.temporal-cli\temporal-sdk-python-1.38.0.exe workflow show --workflow-id attention-org-order-demo

# Query pending approvals through the human CLI
.\.venv\Scripts\python.exe -m attention_org.human_cli approvals --workflow-id attention-org-order-demo
```

Approve or reject:

```powershell
.\.venv\Scripts\python.exe -m attention_org.human_cli approve --workflow-id attention-org-order-demo --approval-id approval-0001 --note "approved" --actor local-user
.\.venv\Scripts\python.exe -m attention_org.human_cli reject  --workflow-id attention-org-order-demo --approval-id approval-0001 --note "not approved" --actor local-user
```

Other human Signals:

```powershell
.\.venv\Scripts\python.exe -m attention_org.human_cli interrupt --workflow-id attention-org-order-demo --work-id ORD-1001 --reason "needs review"
.\.venv\Scripts\python.exe -m attention_org.human_cli resume --workflow-id attention-org-order-demo --work-id ORD-1001 --pause-epoch 1
.\.venv\Scripts\python.exe -m attention_org.human_cli note --workflow-id attention-org-order-demo --work-id ORD-1001 --text "checking with finance"
```

`resume` requires the current `pause_epoch`; when omitted, the CLI queries it and sends it.

### 5. Tests and recovery demonstrations

```powershell
# 93 automated tests
.\.venv\Scripts\python.exe -m unittest discover -s tests -v

# Temporal recovery: worker killed while an approval is pending
# Cases: approve after restart, expire after restart, expire while worker is down past deadline
.\.venv\Scripts\python.exe scripts\approval_recovery_demo.py --run-id approval-recovery-local

# Temporal recovery: worker killed while inference is in flight
.\.venv\Scripts\python.exe scripts\crash_replay_demo.py --run-id crash-replay-local
```

Both demos write Event Histories and evidence JSON under their run directories; all recorded histories are replayed with Temporal's `Replayer`.

### 6. Pre-release hygiene

```powershell
.\.venv\Scripts\python.exe scripts\release_check.py
```

Checks personal paths, credential patterns, policy parity, and scenario provenance across publishable files.

## Verification

| Temporal / system behavior | Verification |
|---|---|
| Workflow state, signals, timers | Both conditions complete 8/8 recommendations and 8/8 expected outcomes; 7 human Signals + 1 durable 10s expiry per condition; `approval_expired` and `expired` terminal states correct |
| Manual approval path | `get_pending_approvals` exposes recommendation, confidence, evidence, open questions, low-confidence flag, and `expires_at`; approve/reject transitions to `completed`/`rejected` |
| Approval-pending worker failure | 3 scenarios, **6/6** checks passed: pending approval survives two worker restarts; approve-after-restart completes; expire-after-restart expires; worker down past deadline still expires; all 3 Event Histories replay |
| Inference-lease crash/replay | 4 checks passed: Workflow completed, lease survived worker crash, single lease, Replayer succeeded |
| Evidence and answer quality | 0 output/evidence validation failures in the campaign; grounding, upstream citations, final-evidence subset, allowed answers, and order postconditions enforced |
| Evaluation validity | Activation gate checks policy parity, zero baseline controller actions, positive controller actions, complete human Signals, and timeout expiry in both conditions |
| v2 attention load | Peak **0.536** vs baseline 0.735; mean **0.477** vs 0.503; **0** calls above the 0.55 high threshold (baseline: 8); 8/8 compressed supervisor steps |
| v2 token envelope | Extra tokens **+8,633** vs baseline (v1: +7,048); total **78,716** vs v1 90,899 (−13.4%); all budgets unchanged |
| v2 quality | 8/8 recommendations, 8/8 outcomes, **0** validation failures, 7 human Signals + 1 expiry per condition, 241 grounded evidence items vs 227 baseline; activation gate VALID |
| Automated tests | **93 passing** — controller, plan, validation, quality gates, order rules, Workflow, evaluation gates, input validation, v2 design guardrails |

## Repository layout

| Path | Contents |
|---|---|
| [`attention_org/workflows.py`](attention_org/workflows.py) | `AttentionOrgWorkflow`: durable state, Signals, Queries, timers, controller integration, ledger |
| [`attention_org/activities.py`](attention_org/activities.py) | Temporal Activities: model step, compression, artifact write |
| [`attention_org/worker.py`](attention_org/worker.py) · [`start_workflow.py`](attention_org/start_workflow.py) | Temporal Worker and Workflow launcher |
| [`attention_org/human_cli.py`](attention_org/human_cli.py) | Signal/Query CLI for human approval, interrupt, resume, note |
| [`attention_org/controller.py`](attention_org/controller.py) | Pure homeostatic control functions |
| [`attention_org/rules.py`](attention_org/rules.py) · [`validation.py`](attention_org/validation.py) | Deterministic order postconditions and evidence/output gates |
| [`attention_org/prompts.py`](attention_org/prompts.py) · [`providers.py`](attention_org/providers.py) | Tiered lean/full prompt contracts; DeepSeek and mock providers |
| [`attention_org/evaluation.py`](attention_org/evaluation.py) | Two-condition Temporal campaign, activation gate, report generation |
| [`plans/`](plans) | v2 order-release plan and matched policies (`temporal_only` / `attention_org`); v1 plans retained for reproducing v1.0.0 |
| [`scripts/`](scripts) | Temporal launcher, worker, evaluation, recovery demos, release check |
| [`tests/`](tests) | 93 automated tests |
| [`data/`](data) | 8-order campaign data and legacy QA regression fixture |
| `runs/` | Local run artifacts; excluded from version control |

## Inspiration and references

AttentionOrg starts from Temporal's [order-fulfill demo](https://github.com/temporal-sa/temporal-order-fulfill-demo), which shows a durable order workflow with `approveOrder` Signals, approval timeout, and invalid orders. It follows Temporal's [Human-in-the-loop cookbook](https://docs.temporal.io/ai/cookbook/human-in-the-loop-python), [Event History](https://docs.temporal.io/encyclopedia/event-history/event-history-python), [Python message passing](https://docs.temporal.io/develop/python/message-passing), and [Replay testing](https://docs.temporal.io/develop/python/best-practices/testing-suite#how-to-replay-a-workflow-execution) patterns.

The attention-control layer is motivated by *Cognitive Homeostatic Agents* ([arXiv:2103.03359](https://arxiv.org/abs/2103.03359)), AGAO ([arXiv:2607.23678](https://arxiv.org/abs/2607.23678)), DACS ([arXiv:2604.07911](https://arxiv.org/abs/2604.07911)), and CoThinker ([arXiv:2506.06843](https://arxiv.org/abs/2506.06843)); no code from these projects is included.

## License and notices

- Original source code and documentation are licensed under the **Apache License 2.0** — see [`LICENSE`](LICENSE).
- Third-party dependencies, scenario/data references, and design references are attributed in [`NOTICE`](NOTICE).
- Security reporting, data handling, and deployment guidance are in [`SECURITY.md`](SECURITY.md).
- Temporal, DeepSeek, OpenAI, and other names are trademarks of their respective owners.

---

**AttentionOrg** — a Temporal workflow for durable order release, with a controller that keeps attention within budget.
