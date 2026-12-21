# AttentionOrg

### A Temporal workflow for human-driven background checks — with role-specialized LLM steps and closed-loop attention control

[![Tests](https://img.shields.io/badge/tests-179%20passing-brightgreen)]()
[![Release](https://img.shields.io/badge/release-v3.0.0-blue)]()
[![License](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)

AttentionOrg is a **Temporal Python project**. v3 runs an 8-candidate **Background Check** campaign inside one durable `AttentionOrgWorkflow`, adapted from Temporal's official [Background Check reference application](https://github.com/temporalio/background-checks): candidate consent is a durable mid-workflow human gate; SSN validity and the package tier conditionally activate federal/state criminal, motor vehicle, and employment checks; an adjudicator applies the policy; a hiring manager approves or rejects the recommendation at a second durable human gate. Every wait is a Temporal Signal plus a durable timer.

On top of that runtime, AttentionOrg adds what Temporal does not prescribe: **role-scoped attention budgets**, a **closed-loop homeostasis controller** (compression, focus/rest, fair scheduling, adaptive concurrency, quality and budget guards), and **deterministic quality gates** (evidence grounding, allowed-answer tokens, policy postconditions, confidence thresholds, human gates).

> **v3 in one line:** peak attention load **0.471** (v2: 0.536; **−12.1%**), mean **0.375** (v2: 0.477; **−21.4%**), **8/8 outcomes** and **6/6 reached recommendations** with **0 validation failures**, **12 human Signals + 2 durable expiries**, and total tokens **48,511** (v2: 78,716; **−38.4%**).
>
> **Also tested on OMS:** v3 is additionally evaluated on Temporal's official **OMS — Order Management System** reference application (8 complex orders, 3 conditions: single agent / multi-role / multi-role + controller). See [OMS cross-task evaluation](#oms-cross-task-evaluation-v3--oms).

## Scope of v3.0.0

v3.0.0 is a complete vertical slice around **one Temporal workflow** and **one business process**: a human-driven background check with two durable human gates and conditional search branches.

It ships:

- **One Temporal Workflow** — `AttentionOrgWorkflow` in [`attention_org/workflows.py`](attention_org/workflows.py), plus three Activities, a Worker, a CLI launcher, and a human-signal CLI.
- **One 8-step Background Check plan** — `intake → consent_packet [human gate] → ssn_trace → federal_criminal / state_criminal / motor_vehicle / employment_verification (conditional) → adjudication [human gate]`.
- **Two Temporal-native human gates** — candidate consent and hiring-manager approval. Each is a Signal plus a durable timer; a declined consent rejects the case, an unanswered gate expires it, and nothing is auto-approved.
- **One attention controller** — deterministic functions in [`attention_org/controller.py`](attention_org/controller.py), called by the Workflow; all control state is durable Workflow state.
- **Role-scoped minimal context** — each check receives only its own record; the SSN step receives no upstream card; adjudication receives compact `summary / answer / confidence` cards and the policy; the compressor must preserve exact `<step_id> answer: <value>` references, and the Workflow appends any missing references deterministically.
- **One evaluation campaign** — 8 synthetic candidates, two conditions (`temporal_only` vs `attention_org`), same plan, prompts, model, data, human script, and Temporal runtime.
- **OMS cross-task evaluation** — the same v3 engine tested on an 8-order OMS campaign (`evaluation_oms.py`): split shipments, out-of-stock amendment + customer amend/cancel/timeout gate, per-shipment billing, cumulative spending limit, maintenance mode, delivery, and official order states `completed` / `failed` / `cancelled` / `timedOut`; compared against a single-agent baseline and v2/v3 references.
- **Recovery demonstrations** — worker failure while an approval is pending, worker failure while inference is in flight, and deterministic Event History replay.
- **179 automated tests** covering the Workflow state machine, step-level human gates, conditional activation, controller, quality gates, Background Check rules, OMS rules, order rules, evaluation gates, single-agent baselines, and v3 design guardrails.

The extension points are deliberate: add a plan, a policy, domain postconditions in [`rules.py`](attention_org/rules.py), or a provider adapter. The Temporal execution model and controller stay the same.

## Temporal at the core

AttentionOrg is built directly on the **Temporal Python SDK** (`temporalio==1.38.0`), Temporal CLI/Server, and Temporal's durable execution primitives.

| Temporal primitive | How AttentionOrg uses it | Where |
|---|---|---|
| **Workflow** | `AttentionOrgWorkflow` owns all orchestration state: tasks, steps, leases, fencing epochs, approvals, cooldowns, calibration, quality/budget state, and the ledger. Time comes from `workflow.time()`. | `attention_org/workflows.py` |
| **Activities** | `run_agent_step` performs one model call; `compress_agent_context` performs one compression call; `write_run_artifacts` projects the final result. Activities do I/O; the Workflow makes decisions. | `attention_org/activities.py` |
| **Signals** | `human_approval`, `human_interrupt`, `human_resume`, `human_note` — candidate consent, hiring-manager decisions, and interventions arrive as Temporal Signals and enter the same ledger. | `attention_org/workflows.py`, `human_cli.py` |
| **Queries** | `get_pending_approvals` (approval context, including the gate `step_id`), `get_status` (workflow/controller state), `get_ledger`, `get_task_result`. | `attention_org/workflows.py`, `human_cli.py` |
| **Durable timers** | Each human gate sets `expires_at`; the Workflow waits on a Temporal timer. Cooldowns also use `workflow.wait_condition(timeout=...)` / workflow time. | `_next_timer_delay`, `_expire_pending_approvals` |
| **Worker & Task Queue** | `python -m attention_org.worker` polls the task queue and hosts the Workflow and Activities; `start-temporal.ps1` runs a local Temporal dev server with SQLite and UI. | `attention_org/worker.py`, `scripts/start-temporal.ps1` |
| **Event History & Replay** | Event History is the recovery source. Recovery demos kill the Worker, restart it, and replay the recorded histories with Temporal's `Replayer`. | `scripts/approval_recovery_demo.py`, `scripts/crash_replay_demo.py` |
| **Retry & fencing** | Temporal-level Activity retry is capped at one attempt; the Workflow performs bounded retries and re-checks lease/fence before each attempt. Stale results are discarded, not applied. | `_run_lease`, `_stale_reason` |
| **Client / CLI** | `start_workflow.py` starts a Workflow through the Temporal client; `human_cli.py` sends Signals and Queries to a running Workflow; `evaluation_background.py` runs both conditions inside a local Temporal environment. | `attention_org/start_workflow.py`, `human_cli.py`, `evaluation_background.py` |

### Why this workflow needs Temporal

A background check is a **human-driven, long-running process**, not a single prompt:

1. **It waits for a candidate.** No search may run before consent. The Workflow must stop and wait for a person; that wait may last seconds or days and must survive process restarts. → Temporal **Signal** + Workflow state.
2. **It waits again for a hiring manager.** The adjudication is only a recommendation until a human approves or rejects it; an unanswered approval expires and is never auto-approved. → a second Temporal **Signal** + **durable timer**.
3. **It branches on durable facts.** SSN validity and package tier decide which searches run; invalid SSN short-circuits all searches; declined or unanswered consent stops the case before any search. → deterministic Workflow state + conditional step activation.
4. **It keeps per-candidate state.** Eight candidates move through a conditional DAG concurrently, each with leases, budgets, and two approval gates. → one **Workflow** owning all state.
5. **Failures must be safe.** Worker crashes, model errors, and retries must not double-apply a decision. → **Event History**, **fencing**, bounded retries, and **Replay**.
6. **The process must be auditable.** We need to answer *why* a candidate was skipped, compressed, scheduled, paused, approved, or expired. → a single **ledger** rebuilt on replay.

A prompt chain or a single chat completion has no durable mid-workflow gate, no two-stage human wait, no conditional Workflow state, no Worker boundary, and no replay. AttentionOrg uses Temporal for exactly these responsibilities, then layers attention control and quality gates on top.

## How a candidate moves through the Workflow

```mermaid
flowchart LR
    H["Candidate / Hiring manager"] -- "Temporal Signals" --> CLI["human_cli"]
    CLI -- "Signal / Query" --> W

    subgraph T["Temporal Worker + durable Workflow"]
        W["AttentionOrgWorkflow<br/>tasks · steps · leases · gates · ledger"]
        W -- "Activity: run_agent_step" --> M["DeepSeek / pluggable LLM"]
        W -- "Activity: compress_agent_context" --> M
        W -- "Activity: write_run_artifacts" --> A[("runs/&lt;run-id&gt;")]
    end

    C["controller.py<br/>pure functions"] -.-> W
    V["validation.py · rules.py<br/>evidence + background-check rules"] -.-> W
```

The plan is a conditional DAG per candidate:

```mermaid
flowchart TD
    I["intake<br/>tier: standard / full"] --> C["consent_packet<br/>HUMAN GATE: candidate consent"]
    C --> S["ssn_trace<br/>valid / invalid"]
    S -->|valid| F["federal_criminal"]
    S -->|valid + full| ST["state_criminal"]
    S -->|valid + full| MV["motor_vehicle"]
    S -->|valid + full| EV["employment_verification"]
    S -->|invalid: skip all searches| J["adjudication<br/>HUMAN GATE: hiring manager"]
    F --> J
    ST --> J
    MV --> J
    EV --> J
    C -->|declined / timeout| X["rejected / expired"]
    J -->|approved| DONE["completed"]
    J -->|rejected| REJ["rejected"]
    J -->|timeout| EXP["expired"]
```

| Step | Role sees | Produces | Enforced by the Workflow |
|---|---|---|---|
| `intake` | P1 candidate and HR request | `standard` / `full` | `allowed_answers`, grounding, `background_tier` postcondition |
| `consent_packet` | P1 + P7 policy + intake handoff | Consent disclosure (`answer: null`) | **Human gate 1**: candidate Signal, durable timer; decline → `rejected`, timeout → `expired` |
| `ssn_trace` | P2 SSN trace record (no upstream card) | `valid` / `invalid` | `allowed_answers`, grounding, `background_ssn` postcondition |
| `federal_criminal` | P3 federal criminal record | `clean` / `record` | Runs only when SSN is valid; grounding, `background_federal` postcondition |
| `state_criminal` | P4 state criminal record | `clean` / `record` | Runs only for full tier + valid SSN; grounding, `background_state` postcondition |
| `motor_vehicle` | P5 motor vehicle record | `clear` / `incident` | Runs only for full tier + valid SSN; grounding, `background_motor` postcondition |
| `employment_verification` | P6 employment verification record | `verified` / `unverified` | Runs only for full tier + valid SSN; grounding, `background_employment` postcondition |
| `adjudication` | P7 policy + compact upstream cards | `eligible` / `not_eligible` | Runs after skipped/complete searches; grounding, `background_adjudication` postcondition; **Human gate 2**: hiring-manager Signal, durable timer |
| **Human gates** | Approval context: candidate/tier, recommendation, confidence, evidence, open questions, `expires_at`, gate `step_id` | `approved` / `rejected` / timed out | Temporal **Signal** or **durable timer**; terminal `completed` / `rejected` / `expired` |

The policy encoded in P7: candidate consent is required before any search; invalid SSN → no searches and `not_eligible`; federal record → `not_eligible`; for full packages a state record, motor vehicle incident, or unverified employment → `not_eligible`; otherwise `eligible`. Every recommendation is routed to a hiring manager; an unanswered approval expires.

### The human-gate path is pure Temporal

1. When a gated step passes validation, the Workflow sets it to `awaiting_approval`, creates an `ApprovalRequest` with `expires_at = now + approval_timeout_seconds`, and records `human_notification` with the gate's `step_id`.
2. The Workflow calls `workflow.wait_condition(...)` with a timeout derived from the approval deadline (or cooldown, whichever is earlier). No process sleeps; the Worker is free.
3. `python -m attention_org.human_cli approvals --workflow-id ...` sends a **Query** (`get_pending_approvals`) and prints candidate/tier, recommendation, evidence, confidence, open questions, gate `step_id`, and `expires_at`.
4. `... approve` / `... reject` sends a **Signal** (`human_approval`) with an `approval_id`.
   - **Candidate consent:** approval marks the gate done and activates the search branch; rejection terminates the case as `rejected` before any search.
   - **Hiring manager:** approval completes the case as `completed`; rejection terminates it as `rejected`.
5. If no Signal arrives before `expires_at`, the **durable timer** fires. The Workflow records `approval_expired`, marks the gate and case `expired`, and keeps the step output for audit. Late Signals are rejected and recorded with `late_signal_actor`.
6. Worker failure while either gate is pending does not lose the gate. The pending request, its `step_id`, and `expires_at` are Workflow state in Event History; after restart the same gate is still pending, and the human can approve or let it expire.

The exact same human path exists for `human_interrupt` (pause + revoke lease), `human_resume` (requires the current `pause_epoch`), and `human_note` (audit-only ledger note).

### The failure path is also Temporal

- Each model call is a lease-bound **Activity** attempt. The Activity is retried by the Workflow loop, not silently by the SDK (`RetryPolicy(maximum_attempts=1)`); before every retry the Workflow re-checks lease state and fencing.
- A revoked or superseded lease produces a stale result. The Workflow discards it (`lease_result_discarded` / `lease_error_discarded`), never applies it, and requeues the step.
- Every failed attempt is recorded (`lease_attempt_failed` + call log) so retries are auditable.
- Crash recovery is demonstrated in two places:
  - **Approval pending:** kill the Worker → restart → the same pending approval survives → approve to `completed`, let it expire, or stay down past the deadline and still see `expired` on recovery; all Event Histories replay.
  - **Inference in flight:** kill the Worker during a model call → restart → the lease is recovered and the Workflow completes; Replayer succeeds.

## Built on Temporal's Background Check reference application

Temporal's [Learn: Example Applications](https://learn.temporal.io/examples/) lists the **Background Check Application in Go** as a **Reference Application** — a fully documented, end-to-end, human-driven long-running workflow ([overview](https://learn.temporal.io/examples/go/background-checks/), [source](https://github.com/temporalio/background-checks), Apache-2.0). The reference application models:

- candidate acceptance via a Signal with a 7-day timeout;
- an SSN trace that validates identity and discovers known addresses;
- federal criminal search, state criminal search, motor vehicle search, and employment verification (the last a human researcher step);
- a full-package vs standard-package scope; and
- a report to the hiring manager.

AttentionOrg v3 adapts that **workflow shape** into one Python Temporal Workflow for an 8-candidate evaluation campaign: the candidate-acceptance Signal becomes the mid-workflow consent gate; the searches become conditional LLM roles with deterministic policy postconditions; the manual researcher step becomes the employment-verification role; and the report becomes the adjudication plus hiring-manager approval gate. The official 7-day acceptance window is shortened to an 8-second durable timer for local evaluation.

All candidate records, paragraph text, policy wording, gold outcomes, human script, and evaluation code are **original synthetic material**; no Go source code, UI assets, or upstream data are copied. See [`NOTICE`](NOTICE) for attribution and the Apache-2.0 reference.

## The attention controller: what AttentionOrg adds to Temporal

Temporal owns **durability**; AttentionOrg's controller owns **how much attention each role gets, and when**. The controller is deterministic: pure functions in [`controller.py`](attention_org/controller.py), driven by `workflow.time()` and durable Workflow fields. It runs inside the Workflow, so every control decision is replayable and written to the same ledger.

| Control loop | What it observes | What it does | Ledger event(s) |
|---|---|---|---|
| **Pressure + actual usage** | Estimated pressure; actual `prompt_tokens / attention_budget_tokens` from each inference | Asymmetric EWMA calibration; predicted pressure; drives compression, admission, scoring, concurrency | `lease_granted`, `pressure_overshoot` |
| **Context compression** | Predicted pressure > high threshold and upstream tokens above the policy floor | Compression Activity; preserves exact answer references; re-estimates; rejects if the saving is too small | `context_compressed`, `context_compression_rejected`, `compression_failed` |
| **Context expansion** | Predicted pressure < low threshold and plan allows it | Adds permitted upstream fields within high threshold and minimum gain | `context_expanded`, `context_expansion_skipped` |
| **Focus / rest** | Rolling focus fraction and focus streak | Cooldown after sustained focus; rest scales with overshoot | `cooldown_started` |
| **Fairness** | Candidate wait time | Wait-aware boost after grace; next-available-slot priority after guarantee | `fairness_boost_applied`, `fairness_guaranteed` |
| **Adaptive concurrency** | Active predicted pressure, quality stress, budget stress | Downshift/restore the effective concurrency limit; never preempts in-flight calls | `concurrency_limit_changed` |
| **Quality guard** | Recent validation/execution failure rate | Tightens compression threshold and reduces concurrency | `quality_guard_engaged/released` |
| **Token budget guard** | Actual spent + in-flight reservation + next lease projection | `tight` / `exhausted` admission control; blocks new work when exhausted | `budget_guard_changed`, `budget_admission_denied` |
| **Human gates** | Consent and hiring-manager Signals and durable timers | Approve, reject, expire, pause, resume | `human_approval`, `approval_expired`, `human_interrupt`, `human_resume` |

All controller state is part of the Workflow, so Temporal replay reconstructs the same control decisions. All controller actions are captured in `ledger.jsonl` and summarized in `metrics.loops`.

### What changed in v3

v3 changes the evaluation task to the Background Check reference application and adds the Temporal capabilities that task requires. Both conditions share the same v3 plan, prompts, model, data, human script, and quality gates; only `controller_mode` differs (`temporal_only` = no controller; `attention_org` = enabled).

| Change | v2.0.0 | v3.0.0 | Why |
|---|---|---|---|
| Scenario | 8-order release campaign | **8-candidate Background Check campaign** | Use a more complex, official Temporal reference application |
| Human gates | 1 final approval | **2 durable gates**: candidate consent + hiring-manager approval | Match the official human-driven workflow; two Signal/timer paths |
| Step graph | Fixed 6-step DAG | **Conditional DAG**: standard vs full; invalid SSN short-circuits all searches; consent decline/timeout stops the case | Real Workflow state branching; fewer unnecessary calls |
| Role context | Full six-record packet per reviewer | **Role-scoped**: each check sees only its own record; SSN sees no upstream card; adjudication sees compact cards + P7 | Isolate / select: smallest high-signal context per role |
| Compression | 15% upstream floor, 250-token floor | Policy floor **120 tokens / 6%**; compressor must preserve `<step_id> answer: <value>` references; missing references appended deterministically | Let the controller compress the compact adjudication handoff without losing evidence provenance |
| Attention high-water threshold | 0.55 | **0.40** | Intervene earlier on the new, smaller context envelope |
| Attention budgets | 1750–3700 | **1900–2800** (all within the v2 range) | No budget increase; load reduction comes from context scoping and branches |
| Data, human script, quality gates | v2 | **v3 synthetic data, scripted human, unchanged quality gates** | Success rate and evidence standards stay fixed |

### Attention load: v3 campaign

**Attention load** is actual context pressure: prompt tokens divided by the role's attention budget.

| Metric | v3 temporal_only | v3 attention_org | v2 attention_org |
|---|---:|---:|---:|
| Peak actual context pressure | 0.466 | **0.471** | 0.536 |
| Mean actual context pressure | 0.378 | **0.375** | 0.477 |
| Calls above high (v3: 0.40; v2: 0.55) | 4 | **3** | 0 |
| Calls above hard (0.80) | 0 | 0 | 0 |

- vs v2 `attention_org`: peak **−12.1%**, mean **−21.4%**.
- Same-task baseline: mean **0.378 → 0.375** and calls above the 0.40 high-water mark **4 → 3**; peak was essentially flat (0.466 → 0.471) in the final run. The v2→v3 reduction comes from **role-scoped context and conditional branches** in the shared workflow; the controller then adds compression, concurrency, rest, and fairness on top (see control actions below).
- Per-step mean / max actual pressure in v3 `attention_org`: intake **0.371 / 0.372**, consent **0.356 / 0.357**, SSN **0.357 / 0.359**, federal **0.375 / 0.379**, state **0.376 / 0.379**, motor vehicle **0.381 / 0.384**, employment **0.382 / 0.388**, adjudication **0.417 / 0.471**.

### Token envelope

v3 uses **fewer tokens than v2** in total and in controller overhead:

| Metric | v3 temporal_only | v3 attention_org | v2 attention_org |
|---|---:|---:|---:|
| Total tokens | 45,466 | **48,511** | 78,716 |
| Extra tokens vs baseline | — | **+3,045 (+6.7%)** | +8,633 (+12.3%) |

Total tokens are **38.4% lower than v2**; extra controller overhead is **+3,045** versus v2's **+8,633**. The token envelope stays well inside v2's order of magnitude. Attention load is the product feature; token spend is the constraint, and v3 lowers both.

### Control actions executed in v3

The controller executed **18 control actions** in the final v3 campaign:

| Action | Count | Notes |
|---|---:|---|
| Context compressions accepted | **2** | Adjudication handoffs; predicted pressure moved below the 0.40 high threshold; answer references preserved for grounding |
| Compression attempts rejected by the savings guard | **2** | Correctly refused when the compressed prompt did not save enough budget |
| Concurrency-limit adjustments | **4** | Downshifts/recoveries driven by active predicted pressure |
| Focus cooldowns | **1** | Restores attention rhythm after sustained focus |
| Fairness boosts | **9** | Wait-aware weighting after grace |
| Calibration samples | **45** | Actual-vs-estimated feedback (not counted in the 18 actions) |

### Quality is not traded away

- **Business outcomes preserved:** both conditions produce **8/8 expected outcomes** — 2 `completed`, 4 `rejected`, 2 `expired`.
- **Recommendations:** **6/6 correct** among the 6 candidates that reach adjudication; the other 2 exit at the candidate-consent gate by design (one decline, one timeout), so no recommendation is requested. Overall campaign success rate: **100%** (8/8 candidates).
- **Human gates:** **12 Signals + 2 durable expiries** per condition; consent 7 Signals + 1 expiry (CAND-1007); hiring manager 5 Signals + 1 expiry (CAND-1005); **8/8 human-gate matches**; `approval_expired` and `expired` terminal states correct; late Signals rejected.
- **Validation:** **0** output/evidence validation failures; grounding, allowed answers, confidence threshold, and all seven Background Check postconditions enforced; **125** grounded evidence items for `attention_org` vs 127 for baseline.
- **Activation gate:** **VALID** — policy parity, zero baseline controller actions, positive controller actions, complete human Signals, both durable expiries, and the quality gate (outcomes, recommendations, human gates, zero validation failures) all pass.

## OMS cross-task evaluation (v3 × OMS)

v3 is also tested on Temporal's official **[OMS — Order Management System](https://github.com/temporalio/reference-app-orders-go)** reference application (MIT): an 8-order campaign with split shipments per warehouse, out-of-stock amendment + a durable **customer action gate** (`amend` / `cancel` / timeout), per-shipment billing (merchandise + 10% tax + $10 shipping), cumulative per-customer spending limit, maintenance mode, delivery, and the official order outcomes **`completed` / `failed` / `cancelled` / `timedOut`**. The campaign mirrors the official `Test_Order` complex-order scenario; records are synthetic, no Go source is copied. Go `go1.27.5` is installed locally and the official unit tests (`app/order`, `app/shipment`, `app/billing`, `app/fraud`, `app/temporalutil`) pass; the official Go integration test needs Docker + MongoDB, which are not available on this machine, so the campaign mirrors the official state semantics locally rather than executing that integration suite.

| Metric | single_agent | temporal_only | attention_org |
|---|---:|---:|---:|
| Order status correct (`completed` / `failed` / `cancelled` / `timedOut`) | 8/8 | 8/8 | **8/8** |
| Task outcome correct (`completed` / `rejected` / `expired`) | 8/8 | 8/8 | **8/8** |
| Final answers correct (6 orders reach resolution) | 6/6 | 6/6 | **6/6** |
| Customer gate + durable expiry | 3 Signals + 1 expiry | 3 Signals + 1 expiry | **3 Signals + 1 expiry** |
| Validation failures | 2 (recovered on retry) | 0 | **0** |
| Success rate | 100% | 100% | **100%** |
| Peak actual attention pressure | 0.529 | 0.508 | **0.495** |
| Mean actual attention pressure | 0.428 | 0.405 | **0.395** |
| Total tokens | **30,374** | 47,500 | 57,266 |
| Extra tokens vs temporal_only | −17,126 | — | +9,766 |
| Inference calls | 20 | 38 | 38 |

- **Quality:** all three conditions achieve **8/8 business outcomes** and **6/6 final answers**; the multi-role treatment conditions have **0 validation failures**; single agent had two recovered grounding failures. On this structured OMS process, a single agent also reaches 8/8.
- **Attention:** multi-role reduces mean attention **−7.7%** and peak **−6.4%** versus single agent; versus `temporal_only`, the controller reduces mean **−2.5%** and peak **−2.5%** and executes **47 control actions** (5 accepted compressions, 9 rejected by the savings guard, 14 concurrency changes, 1 cooldown, 17 fairness boosts, 1 guarantee; 38 calibration samples).
- **Tokens:** multi-role costs about **1.89×** single agent (57,266 vs 30,374) and +9,766 vs `temporal_only`; still **27.2% below v2** (78,716).
- **Reading:** OMS is a more complex process than Background Check, but still a structured policy-and-state task; the single agent matches quality with fewer tokens, while multi-role's benefit is a modest attention-distribution improvement. OMS adds split shipments, per-shipment billing, cumulative limits, maintenance, customer actions and four official terminal states, so attention/tokens sit between v2 and v3 Background Check.

The full local report, per-order table and v2/v3 references are in `runs/oms/REPORT.md` (local artifact, not in git).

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

One command starts a local Temporal environment, a Worker, and the scripted candidate + hiring-manager human, then runs both conditions:

```powershell
.\scripts\run-eval.ps1 -Provider deepseek -RunId eval-local
```

Outputs under `runs/eval-local/`:

- `eval_report.md`, `eval_summary.json`
- `temporal_only/` and `attention_org/`: `result.json`, `ledger.jsonl`, `steps.jsonl`, `metadata.json`

The command prints the activation-gate result. Raw runs are excluded from git; event histories from the recovery demos are written under their run directories.

The **OMS cross-task campaign** (single_agent / temporal_only / attention_org) has its own launcher:

```powershell
.\scripts\run-oms-eval.ps1 -Provider deepseek -RunId oms-local
```

### 4. Run Temporal and drive the two human gates yourself

Start Temporal and the Worker in separate terminals:

```powershell
# Terminal 1: local Temporal dev server; UI at http://localhost:8233
.\scripts\start-temporal.ps1

# Terminal 2: Temporal Worker on the task queue
.\scripts\run-worker.ps1

# Terminal 3: start a Background Check Workflow (long gate windows for manual review)
.\.venv\Scripts\python.exe -m attention_org.start_workflow --run-id background-demo --approval-timeout-seconds 120
```

Now inspect the Workflow in two ways:

```powershell
# Temporal UI: open http://localhost:8233 and select workflow attention-org-background-demo
# Temporal CLI (optional): show Event History
.\.temporal-cli\temporal-sdk-python-1.38.0.exe workflow show --workflow-id attention-org-background-demo

# Query pending gates through the human CLI (returns step_id: consent_packet or adjudication)
.\.venv\Scripts\python.exe -m attention_org.human_cli approvals --workflow-id attention-org-background-demo
```

The first pending gate for each candidate is `consent_packet`. Approve it to start the searches; later a second gate for `adjudication` appears for the hiring-manager decision:

```powershell
# Candidate consents (first gate); use the approval_id from the query
.\.venv\Scripts\python.exe -m attention_org.human_cli approve --workflow-id attention-org-background-demo --approval-id approval-0001 --note "candidate consents" --actor candidate

# Hiring manager decides after adjudication (second gate); use its approval_id
.\.venv\Scripts\python.exe -m attention_org.human_cli approve --workflow-id attention-org-background-demo --approval-id approval-0002 --note "recommendation accepted" --actor hiring-manager
.\.venv\Scripts\python.exe -m attention_org.human_cli reject  --workflow-id attention-org-background-demo --approval-id approval-0002 --note "not approved" --actor hiring-manager
```

Other human Signals (for a candidate such as `CAND-1001`):

```powershell
.\.venv\Scripts\python.exe -m attention_org.human_cli interrupt --workflow-id attention-org-background-demo --work-id CAND-1001 --reason "needs review"
.\.venv\Scripts\python.exe -m attention_org.human_cli resume --workflow-id attention-org-background-demo --work-id CAND-1001 --pause-epoch 1
.\.venv\Scripts\python.exe -m attention_org.human_cli note --workflow-id attention-org-background-demo --work-id CAND-1001 --text "checking consent record"
```

`resume` requires the current `pause_epoch`; when omitted, the CLI queries it and sends it. A gate that receives no Signal before `expires_at` is expired by the durable timer and the case ends `expired`.

### 5. Tests and recovery demonstrations

```powershell
# 179 automated tests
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

Checks personal paths, credential patterns, policy parity for both the Background Check and order scenarios, and scenario provenance across publishable files.

## Verification

| Temporal / system behavior | Verification |
|---|---|
| Workflow state, signals, timers | Both conditions produce 8/8 expected outcomes and 6/6 reached recommendations; **12 human Signals + 2 durable 8s expiries** per condition; `approval_expired`, `rejected`, and `expired` terminal states correct |
| Mid-workflow human gate | `consent_packet` enters `awaiting_approval`; no search is ready while consent is pending; approve activates searches, reject terminates before any search, timeout expires the case |
| Conditional activation | CAND-1001 (standard) skips state/motor/employment; CAND-1004 (invalid SSN) skips all four searches and adjudicates `not_eligible`; CAND-1006 (consent declined) and CAND-1007 (consent timeout) skip all downstream work; CAND-1002 (full, valid SSN) runs every step |
| Manual gate path | `get_pending_approvals` exposes candidate/tier, recommendation, confidence, evidence, open questions, low-confidence flag, gate `step_id`, and `expires_at`; approve/reject transitions to `completed`/`rejected`/`expired` |
| Approval-pending worker failure | 3 scenarios, **6/6** checks passed: pending approval survives two worker restarts; approve-after-restart completes; expire-after-restart expires; worker down past deadline still expires; all 3 Event Histories replay |
| Inference-lease crash/replay | 4 checks passed: Workflow completed, lease survived worker crash, single lease, Replayer succeeded |
| Evidence and answer quality | 0 output/evidence validation failures; grounding, upstream answer references, allowed answers, confidence threshold, and seven Background Check postconditions enforced; 125 grounded evidence items (attention) vs 127 (baseline) |
| Evaluation validity | Activation gate checks policy parity, zero baseline controller actions, positive controller actions, complete human Signals, both expected durable expiries, and the quality gate; **VALID** |
| v3 attention load | Peak **0.471** vs baseline 0.466; mean **0.375** vs 0.378; calls above the 0.40 high threshold **3** vs 4; hard-threshold calls 0; v2 reference: 0.536 / 0.477 |
| v3 token envelope | Total **48,511** vs baseline 45,466 (+3,045; +6.7%); **−38.4%** vs v2 78,716; extra **+3,045** vs v2 +8,633 |
| v3 quality | 8/8 outcomes, 6/6 reached recommendations, 0 validation failures, 12 Signals + 2 expiries, 8/8 human-gate matches, 100% success; activation gate **VALID** |
| OMS cross-task evaluation | 8/8 order states, 6/6 final answers, 3 Signals + 1 expiry, 0 validation failures (treatment), gate VALID; attention_org 0.495 / 0.395 vs single 0.529 / 0.428 and temporal_only 0.508 / 0.405; 57,266 tokens vs single 30,374 and temporal_only 47,500 |
| Automated tests | **179 passing** — controller, plan, conditional activation, mid-workflow gates, validation, quality gates, Background Check rules, OMS rules, order rules, Workflow E2E, evaluation gates, single-agent baselines, v3 design guardrails |

## Repository layout

| Path | Contents |
|---|---|
| [`attention_org/workflows.py`](attention_org/workflows.py) | `AttentionOrgWorkflow`: durable state, Signals, Queries, two human gates, conditional activation, controller integration, ledger |
| [`attention_org/activities.py`](attention_org/activities.py) | Temporal Activities: model step, compression, artifact write |
| [`attention_org/worker.py`](attention_org/worker.py) · [`start_workflow.py`](attention_org/start_workflow.py) | Temporal Worker and Workflow launcher |
| [`attention_org/human_cli.py`](attention_org/human_cli.py) | Signal/Query CLI for candidate consent, hiring-manager approval, interrupt, resume, note |
| [`attention_org/controller.py`](attention_org/controller.py) | Pure homeostatic control functions |
| [`attention_org/rules.py`](attention_org/rules.py) · [`validation.py`](attention_org/validation.py) | Background Check and order postconditions; evidence/output gates |
| [`attention_org/prompts.py`](attention_org/prompts.py) · [`providers.py`](attention_org/providers.py) | Lean/full prompt contracts; answer-reference-preserving compression; DeepSeek and mock providers |
| [`attention_org/evaluation_background.py`](attention_org/evaluation_background.py) | Two-condition Background Check campaign, dual-gate human script, activation + quality gate, report |
| [`attention_org/evaluation_oms.py`](attention_org/evaluation_oms.py) | OMS three-condition campaign (single_agent / temporal_only / attention_org), customer gate, official state semantics, report |
| [`plans/`](plans) | v3 Background Check plan/policies and OMS plans/policies (`oms_order_org_v3`, `oms_order_single_v3`); v2 order plans retained for reproducing v2.0.0 |
| [`scripts/`](scripts) | Temporal launcher, worker, evaluation, Background Check and OMS data builders, recovery demos, release check |
| [`tests/`](tests) | 179 automated tests |
| [`data/`](data) | 8-candidate Background Check campaign data, 8-order OMS campaign data, 8-order campaign data (v2), and legacy QA regression fixture |
| `runs/` | Local run artifacts; excluded from version control |

## Inspiration and references

AttentionOrg v3 starts from Temporal's official **Background Check reference application** ([`temporalio/background-checks`](https://github.com/temporalio/background-checks), Apache-2.0; [Learn overview](https://learn.temporal.io/examples/go/background-checks/)). It follows Temporal's [Human-in-the-loop cookbook](https://docs.temporal.io/ai/cookbook/human-in-the-loop-python), [Event History](https://docs.temporal.io/encyclopedia/event-history/event-history-python), [Python message passing](https://docs.temporal.io/develop/python/message-passing), and [Replay testing](https://docs.temporal.io/develop/python/best-practices/testing-suite#how-to-replay-a-workflow-execution) patterns.

The attention-control layer is motivated by *Cognitive Homeostatic Agents* ([arXiv:2103.03359](https://arxiv.org/abs/2103.03359)), AGAO ([arXiv:2607.23678](https://arxiv.org/abs/2607.23678)), DACS ([arXiv:2604.07911](https://arxiv.org/abs/2604.07911)), and CoThinker ([arXiv:2506.06843](https://arxiv.org/abs/2506.06843)). v3's context scoping is additionally informed by Anthropic's *Effective context engineering for AI agents* ([link](https://www.anthropic.com/engineering/effective-context-engineering-for-ai-agents)), LangChain's *Context Engineering for Agents* ([link](https://www.langchain.com/blog/context-engineering-for-agents)), and Chroma's *Context Rot* report ([link](https://www.trychroma.com/research/context-rot)). No code or datasets from these projects are included.

## License and notices

- Original source code and documentation are licensed under the **Apache License 2.0** — see [LICENSE](LICENSE).
- Third-party dependencies, the Background Check reference application, the OMS reference application, the order-fulfill demo, HotpotQA, and design references are attributed in [NOTICE](NOTICE).
- Security reporting, data handling, and deployment guidance are in [SECURITY.md](SECURITY.md).
- Temporal, DeepSeek, OpenAI, and other names are trademarks of their respective owners.
