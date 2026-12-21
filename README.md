# AttentionOrg

### A Temporal-native organization layer for durable, human-gated LLM workflows — lower attention load, higher signal

[![Tests](https://img.shields.io/badge/tests-179%20passing-brightgreen)]()
[![Release](https://img.shields.io/badge/release-v3.0.0-blue)]()
[![Temporal](https://img.shields.io/badge/Temporal-1.38-6D5DF6)](https://docs.temporal.io/)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)

AttentionOrg is a **Temporal Python project** for running multi-role LLM work as a durable, human-gated organization. Temporal owns the hard part of execution: state, Signals, Queries, durable timers, leasing, retries, Event History, and replay. AttentionOrg adds the organizational layer on top — **role-scoped attention budgets**, a **closed-loop homeostasis controller**, and **deterministic quality gates** — so every role works from the smallest useful context and every decision stays auditable and replayable.

v3 is validated on **two official Temporal Reference Applications**:

- **[OMS — Order Management System](https://github.com/temporalio/reference-app-orders-go)** (MIT): 8 complex orders with split shipments, out-of-stock amendments, customer amend/cancel/timeout gates, per-shipment billing, cumulative spending limits, maintenance mode, delivery, and the official `completed` / `failed` / `cancelled` / `timedOut` order semantics.
- **[Background Check](https://github.com/temporalio/background-checks)** (Apache-2.0): 8 candidates with candidate consent, SSN trace, conditional federal/state criminal, motor vehicle and employment checks, adjudication, and hiring-manager approval.

The result: **attention load down, total tokens down, human authority preserved, and 100% success** — with a complete temporal workflow, deterministic gates, and replayable evidence for every step.

## v3.0.0 at a glance

| | OMS Reference Application | Background Check Reference Application |
|---|---|---|
| Business outcomes | **8/8 orders**, **8/8 task states** | **8/8 outcomes** |
| Final answers | **6/6** reached orders correct | **6/6** reached recommendations correct |
| Validation failures | **0** (treatment conditions) | **0** |
| Human gates | 3 customer Signals + 1 durable expiry | 12 Signals + 2 durable expiries |
| Peak / mean attention load | **0.495 / 0.395** | **0.471 / 0.375** |
| Total tokens | **57,266** (−27.2% vs v2) | **48,511** (−38.4% vs v2) |
| Success rate | **100%** | **100%** |
| Controller actions | **47** | **18** |
| Automated tests | **179 passing** | **179 passing** |

## Performance showcase — OMS Reference Application

![OMS v3.0.0 performance card](assets/oms-results.svg)

The same numbers as a table (lower attention is better):

| Metric | single_agent | temporal_only | attention_org |
|---|---:|---:|---:|
| Order status correct (`completed` / `failed` / `cancelled` / `timedOut`) | 8/8 | 8/8 | **8/8** |
| Task outcome correct (`completed` / `rejected` / `expired`) | 8/8 | 8/8 | **8/8** |
| Final answers correct (6 orders reach resolution) | 6/6 | 6/6 | **6/6** |
| Decision checks passed (inventory / fraud / billing / delivery / resolution) | 14/14 | 26/26 | **26/26** |
| Customer gates matched (3 Signals + 1 durable expiry) | 8/8 | 8/8 | **8/8** |
| Validation failures | 2 (recovered) | 0 | **0** |
| Success rate | 100% | 100% | **100%** |
| Peak attention load | 0.529 | 0.508 | **0.495** |
| Mean attention load | 0.428 | 0.405 | **0.395** |

**Highlights**

- **Best attention load of the three conditions.** `attention_org` reduces peak attention by **6.4%** and mean attention by **7.7%** versus a single generalist agent, and by **2.5%** on both metrics versus the same multi-role workflow without the controller.
- **Quality holds at the top.** 8/8 order states, 8/8 task outcomes, 6/6 final answers, 26/26 decision checks, 8/8 customer gates, and **0 validation failures** in the treatment conditions; success rate **100%**; activation and quality gate **VALID**.
- **A real controller, not a label.** **47 control actions**: 5 accepted context compressions, 9 compression attempts rejected by the savings guard, 14 concurrency adjustments, 1 focus cooldown, 17 fairness boosts, 1 fairness guarantee, and 38 calibration samples.
- **Token envelope stays efficient.** 57,266 total tokens — **27.2% below v2** — while running a richer process with split shipments, customer actions, per-shipment billing, cumulative limits, maintenance mode, and four official terminal states.
- **Auditable end to end.** 3 customer Signals + 1 durable expiry; every skipped branch, compression, concurrency change, and approval is recorded in `ledger.jsonl` and reconstructed on replay.

### How the OMS workflow runs

```mermaid
flowchart TD
    I["intake<br/>order · warehouses · items"] --> N["inventory_plan<br/>one_shipment / multi_shipment / needs_amendment"]
    N -->|needs_amendment| CA["customer_amendment<br/>HUMAN GATE: customer amend / cancel / timeout"]
    N -->|in stock| F["fraud_check<br/>allow / block_limit / block_maintenance"]
    CA -->|accepted| F
    CA -->|cancel / timeout| X["cancelled / timedOut"]
    F -->|allow| B["billing<br/>per-shipment invoices"]
    B --> D["delivery<br/>all shipments delivered"]
    D --> R["resolution<br/>completed"]
    F -->|block| R2["resolution<br/>failed"]
    R --> O["order completed"]
    R2 --> O2["order failed"]
```

| Step | Role sees | Produces | Enforced by the Workflow |
|---|---|---|---|
| `intake` | Order and warehouse record (P1) | Order facts | Grounding; handoff cards |
| `inventory_plan` | P1 | `one_shipment` / `multi_shipment` / `needs_amendment` | `oms_inventory` postcondition |
| `customer_amendment` | P1 + OMS policy (P3) + inventory handoff | Amendment notice | **Human gate**: customer Signal, durable timer; amend → continue, cancel → `cancelled`, timeout → `timedOut` |
| `fraud_check` | P1 + customer/fraud profile (P2) | `allow` / `block_limit` / `block_maintenance` | `oms_fraud` postcondition: maintenance → limit → allow |
| `billing` | P1 + upstream handoffs | `invoices_1` / `_2` / `_3` | `oms_billing` postcondition: one invoice per shipment |
| `delivery` | Upstream handoffs | `delivered_1` / `_2` / `_3` | `oms_delivery` postcondition |
| `resolution` | Upstream handoffs | `completed` / `failed` | `oms_resolution` postcondition; final order state |

The policy is deterministic: split by warehouse; any out-of-stock item triggers an amendment and a customer decision; the customer can amend, cancel, or time out; per-shipment charge = merchandise + 10% tax + $10 shipping; maintenance mode blocks all charges; a cumulative spending limit (> $0) blocks when prior charges + this order exceed the limit; orders end `completed`, `failed`, `cancelled`, or `timedOut`.

## v3 on Background Check

Background Check remains the human-gated search workflow: intake → **candidate consent gate** → SSN trace → federal criminal (always) and state criminal / motor vehicle / employment verification (full tier) → adjudication → **hiring-manager approval gate**. Invalid SSN short-circuits all searches; a declined or unanswered consent ends the case before any search.

| Metric | v3 temporal_only | v3 attention_org | v2 attention_org |
|---|---:|---:|---:|
| Peak actual attention pressure | 0.466 | **0.471** | 0.536 |
| Mean actual attention pressure | 0.378 | **0.375** | 0.477 |
| Calls above the 0.40 high threshold | 4 | **3** | 0 (0.55 threshold) |
| Outcomes | 8/8 | **8/8** | 8/8 |
| Reached recommendations | 6/6 | **6/6** | 8/8 (different task) |
| Validation failures | 0 | **0** | 0 |
| Human Signals / durable expiries | 12 / 2 | **12 / 2** | 7 / 1 |
| Total tokens | 45,466 | **48,511** | 78,716 |
| Extra tokens vs baseline | — | **+3,045** | +8,633 |

- **Attention load:** peak **0.471** vs v2 0.536 (**−12.1%**), mean **0.375** vs v2 0.477 (**−21.4%**); **3** calls above the new 0.40 high-water mark (baseline: 4).
- **Quality:** 8/8 outcomes, 6/6 reached recommendations, **0 validation failures**, 12 Signals + 2 expiries, 8/8 human-gate matches, 125 grounded evidence items; activation and quality gate **VALID**.
- **Token efficiency:** 48,511 total tokens — **38.4% below v2**; controller overhead **+3,045**.
- **Controller:** 18 actions — 2 accepted compressions, 2 rejected by the savings guard, 4 concurrency adjustments, 1 focus cooldown, 9 fairness boosts; 45 calibration samples.

### How the Background Check workflow runs

```mermaid
flowchart TD
    I["intake<br/>tier: standard / full"] --> C["consent_packet<br/>HUMAN GATE: candidate consent"]
    C -->|approved| S["ssn_trace<br/>valid / invalid"]
    C -->|declined / timeout| X["rejected / expired"]
    S -->|valid| F["federal_criminal"]
    S -->|valid + full| ST["state_criminal"]
    S -->|valid + full| MV["motor_vehicle"]
    S -->|valid + full| EV["employment_verification"]
    S -->|invalid| J["adjudication<br/>HUMAN GATE: hiring manager"]
    F --> J
    ST --> J
    MV --> J
    EV --> J
    J -->|approved| DONE["completed"]
    J -->|rejected| REJ["rejected"]
    J -->|timeout| EXP["expired"]
```

- **Two durable human gates** — candidate consent and hiring-manager approval — each a Temporal Signal plus a durable 8-second timer in the campaign.
- **Conditional branches** — standard tier runs only federal; invalid SSN runs no searches; consent decline/timeout stops the case.
- **Role-scoped context** — every search role reads only its own record; SSN receives no upstream card; adjudication receives compact `summary / answer / confidence` cards and the policy.

## Inspiration & design thinking

### The idea: attention is the scarce resource

An LLM organization does not fail only because of token cost. It fails because **roles lose focus as context grows**: every extra paragraph, handoff, and duplicate claim spreads attention thinner, hides the key fact in the middle, and makes evidence harder to cite. We treat **attention as the resource to manage**:

- **Attention load** = actual prompt tokens ÷ the role's attention budget.
- **Quality** is a hard constraint, not a trade-off: allowed answers, evidence grounding, deterministic postconditions, confidence floors, and human gates stay fixed.
- **Token spend** is the practical envelope: v3 lowers total tokens while lowering attention load.

### The design moves

1. **Durable by construction (Temporal).** Human decisions are Signals; deadlines are durable timers; work is lease-bound and fenced; failures are retried with bounded attempts; the ledger is rebuilt from Event History and verified with Temporal's `Replayer`. A long-running human-gated process is a Workflow, not a prompt chain.
2. **Smallest high-signal context (select / isolate).** Each role gets only the records, policies, and compact cards it needs. In OMS, fraud sees the order and customer profile; billing sees the order and the upstream handoff; delivery and resolution work from answer cards. In Background Check, each search role sees only its own record, and the SSN step receives no upstream card at all. Conditional branches remove work entirely when it cannot change the outcome.
3. **Closed-loop homeostasis (control).** The controller calibrates estimated pressure against actual provider usage with an asymmetric EWMA, predicts pressure per role, compresses when pressure is high and the savings guard agrees, adjusts concurrency, inserts focus cooldowns, grants fairness boosts and guarantees, and engages quality/budget guards. All of it lives in deterministic Workflow state and pure functions in [`controller.py`](attention_org/controller.py).
4. **Compression that keeps provenance (write / compress).** A lossy summary is only safe if downstream evidence can still point at the exact answer. The compressor is required to preserve `<step_id> answer: <value>` references; the Workflow appends any missing references deterministically, so strict grounding still accepts `source=<step_id>, quote="<step_id> answer: <value>"`.
5. **Human authority (gates).** Candidate consent, customer amendment, and hiring-manager approval are explicit human decisions. A declined or unanswered gate ends the case; nothing is auto-approved; every decision carries context, expiry, actor, and audit events.
6. **Quality as a contract (gates).** Each step has a deterministic postcondition over its visible records and upstream handoffs; every evidence quote is checked against the cited source; every answer is constrained to an allowed token; low confidence must be explicit; the activation gate verifies policy parity, zero baseline controller actions, positive controller actions, complete human signals, durable expiries, and the quality gate.

### Where the inspiration comes from

- **Temporal's Reference Applications** — [OMS](https://github.com/temporalio/reference-app-orders-go) (split shipments, customer actions, billing, fraud, maintenance, order states) and [Background Check](https://github.com/temporalio/background-checks) (candidate acceptance, SSN trace, conditional searches, human-driven long-running workflow), plus Temporal's [Human-in-the-loop cookbook](https://docs.temporal.io/ai/cookbook/human-in-the-loop-python), [Event History](https://docs.temporal.io/encyclopedia/event-history/event-history-python), [message passing](https://docs.temporal.io/develop/python/message-passing), and [Replay testing](https://docs.temporal.io/develop/python/best-practices/testing-suite#how-to-replay-a-workflow-execution).
- **Context engineering** — Anthropic's [Effective context engineering for AI agents](https://www.anthropic.com/engineering/effective-context-engineering-for-ai-agents) (finite attention budget, context rot, smallest set of high-signal tokens, compaction, structured notes, sub-agent isolation); LangChain's [Context Engineering for Agents](https://www.langchain.com/blog/context-engineering-for-agents) (write / select / compress / isolate); Chroma's [Context Rot](https://www.trychroma.com/research/context-rot) (longer input degrades retrieval and reasoning).
- **Cognitive homeostasis & attention allocation** — [Cognitive Homeostatic Agents](https://arxiv.org/abs/2103.03359) (setpoints and feedback loops), [AGAO](https://arxiv.org/abs/2607.23678) (goal-aware attention orchestration), [DACS](https://arxiv.org/abs/2604.07911) (attention scoping and isolated focus), [CoThinker](https://arxiv.org/abs/2506.06843) (coordination under cognitive load), and [Lost in the Middle](https://arxiv.org/abs/2307.03172) (why unbounded context hurts).
- **The model layer** — DeepSeek (`deepseek-flash`) through an OpenAI-compatible client; the provider is pluggable and every campaign can also run deterministically with the mock provider.

### How the pieces came together

> Start from the Temporal Reference Application. Extract its states, branches, and human decisions. Make each human decision a durable Signal + timer. Give each role only the slice of context it needs. Put a deterministic postcondition behind every step. Put a controller around the whole thing that watches actual usage, compresses when it is worth it, keeps evidence references intact, and protects fairness and quality. Then measure: attention load, token spend, success, and auditability.

v3 applies this recipe to two very different official workflows: an **open-ended customer-action order process** (OMS) and a **two-gate human-driven background investigation** (Background Check). Both keep success at 100% while lowering attention load and total tokens relative to v2.

## Temporal at the core

AttentionOrg is built directly on the **Temporal Python SDK** (`temporalio==1.38.0`), Temporal CLI/Server, and Temporal's durable execution primitives.

| Temporal primitive | How AttentionOrg uses it | Where |
|---|---|---|
| **Workflow** | `AttentionOrgWorkflow` owns all orchestration state: tasks, steps, leases, fencing epochs, approvals, cooldowns, calibration, quality/budget state, and the ledger. Time comes from `workflow.time()`. | `attention_org/workflows.py` |
| **Activities** | `run_agent_step` performs one model call; `compress_agent_context` performs one compression call; `write_run_artifacts` projects the final result. Activities do I/O; the Workflow makes decisions. | `attention_org/activities.py` |
| **Signals** | `human_approval`, `human_interrupt`, `human_resume`, `human_note` — customer, candidate, hiring-manager, and operator decisions enter the same ledger. | `attention_org/workflows.py`, `human_cli.py` |
| **Queries** | `get_pending_approvals` (context + gate `step_id`), `get_status`, `get_ledger`, `get_task_result`. | `attention_org/workflows.py`, `human_cli.py` |
| **Durable timers** | Each human gate sets `expires_at`; the Workflow waits on a Temporal timer. Cooldowns use workflow time as well. | `_next_timer_delay`, `_expire_pending_approvals` |
| **Worker & Task Queue** | `python -m attention_org.worker` polls the task queue and hosts the Workflow and Activities; `start-temporal.ps1` runs a local Temporal dev server with SQLite and UI. | `attention_org/worker.py`, `scripts/start-temporal.ps1` |
| **Event History & Replay** | Event History is the recovery source. Recovery demos kill the Worker, restart it, and replay recorded histories with Temporal's `Replayer`. | `scripts/approval_recovery_demo.py`, `scripts/crash_replay_demo.py` |
| **Retry & fencing** | Temporal-level Activity retry is capped at one attempt; the Workflow performs bounded retries and re-checks lease/fence before each attempt. Stale results are discarded, not applied. | `_run_lease`, `_stale_reason` |
| **Client / CLI** | `start_workflow.py` starts a Workflow via the Temporal client; `human_cli.py` sends Signals and Queries; `evaluation_oms.py` / `evaluation_background.py` run the campaigns in a local Temporal environment. | `attention_org/start_workflow.py`, `human_cli.py`, `evaluation_oms.py`, `evaluation_background.py` |

### Why these workflows need Temporal

1. **They wait for humans.** A candidate consents; a customer amends an order; a hiring manager approves a recommendation. Those waits must survive process restarts. → Temporal **Signals** + Workflow state.
2. **They expire cleanly.** An unanswered gate ends as `timedOut` / `expired` / `cancelled` at a deadline — never auto-approved. → Temporal **durable timers** + deterministic Workflow decisions.
3. **They branch on durable facts.** SSN validity and package tier decide which searches run; stock availability and fraud checks decide whether shipments or billing happen at all. → deterministic Workflow state + conditional activation.
4. **They hold per-task state.** Eight orders/candidates move through conditional DAGs concurrently, each with leases, budgets, gates, and audit trails. → one **Workflow** owning all state.
5. **Failures must be safe.** Worker crashes, model errors, and retries must not double-apply a decision. → **Event History**, **fencing**, bounded retries, and **Replay**.
6. **Everything must be auditable.** Why was a step skipped, compressed, scheduled, approved, or expired? → one **ledger**, rebuilt on replay.

## The attention controller

Temporal owns **durability**; AttentionOrg's controller owns **how much attention each role gets, and when**. The controller is deterministic: pure functions in [`controller.py`](attention_org/controller.py), driven by `workflow.time()` and durable Workflow fields.

| Control loop | Observes | Acts | Ledger event(s) |
|---|---|---|---|
| **Pressure + actual usage** | Estimated pressure; actual `prompt_tokens / attention_budget_tokens` | Asymmetric EWMA calibration; predicted pressure; drives compression, admission, scoring, concurrency | `lease_granted`, `pressure_overshoot` |
| **Context compression** | Predicted pressure > high threshold; upstream mass above the policy floor | Compression Activity; preserves exact answer references; re-estimates; rejects weak savings | `context_compressed`, `context_compression_rejected`, `compression_failed` |
| **Context expansion** | Predicted pressure < low threshold and plan allows it | Adds permitted upstream fields within high threshold and minimum gain | `context_expanded`, `context_expansion_skipped` |
| **Focus / rest** | Rolling focus fraction and focus streak | Cooldown after sustained focus; rest scales with overshoot | `cooldown_started` |
| **Fairness** | Task wait time | Wait-aware boost after grace; next-available-slot guarantee after the guarantee window | `fairness_boost_applied`, `fairness_guaranteed` |
| **Adaptive concurrency** | Active predicted pressure, quality stress, budget stress | Downshift / restore the effective concurrency limit; never preempts in-flight calls | `concurrency_limit_changed` |
| **Quality guard** | Recent validation/execution failure rate | Tightens compression and reduces concurrency | `quality_guard_engaged/released` |
| **Token budget guard** | Actual spent + in-flight reservation + next projection | `tight` / `exhausted` admission control | `budget_guard_changed`, `budget_admission_denied` |
| **Human gates** | Approval Signals and durable timers | Approve, reject, expire, pause, resume | `human_approval`, `approval_expired`, `human_interrupt`, `human_resume` |

All controller state is Workflow state, so Temporal replay reconstructs the same decisions. Every action is recorded in `ledger.jsonl` and summarized in `metrics.loops`.

## Quality gates

- **Output contract** — exact six-field JSON; summary, evidence, confidence, open questions, answer, blocked reason; strict size limits; truncated model output rejected.
- **Allowed answers** — decision steps must emit the exact token requested in the instruction (`allow`, `block_limit`, `invoices_2`, `completed`, `eligible`, …).
- **Deterministic postconditions** — OMS: `oms_inventory`, `oms_fraud`, `oms_billing`, `oms_delivery`, `oms_resolution`, `oms_triage`, `oms_single_resolution`; Background Check: `background_tier`, `background_ssn`, `background_federal`, `background_state`, `background_motor`, `background_employment`, `background_adjudication`; order: `order_payment`, `order_inventory`, `order_risk`, `order_supervisor_consistency`.
- **Strict evidence grounding** — quotes must be verbatim in a visible paragraph or a preserved upstream handoff; upstream citations may reference the exact answer value (`<step_id> answer: <value>`); compressed context carries deterministic answer references.
- **Confidence** — low-confidence answers require explicit open questions or a block; final answers must meet `min_answer_confidence=0.6`.
- **Human gates** — every human decision is a Temporal Signal with an `approval_id`, gate `step_id`, context, and `expires_at`; late Signals are rejected and recorded with the late actor; unanswered gates expire.
- **Activation + quality gate** — policy parity outside `controller_mode`, zero baseline controller actions, positive controller actions, complete human Signals, expected durable expiries, all outcomes/task states/final answers/decision checks, human-gate matches, and zero validation failures in the treatment conditions.

## Verification

| Temporal / system behavior | Verification |
|---|---|
| Workflow state, Signals, timers | OMS: 8/8 order states, 8/8 task outcomes, 6/6 final answers, 3 Signals + 1 durable expiry per condition; Background Check: 8/8 outcomes, 6/6 reached recommendations, 12 Signals + 2 durable expiries per condition |
| Mid-workflow human gates | OMS customer gate blocks all downstream work while pending; amend → searches/billing continue, cancel → `cancelled`, timeout → `timedOut`; Background Check consent gate blocks all searches; decline → rejected, timeout → expired |
| Conditional activation | OMS: in-stock orders skip the customer gate, fraud blocks skip billing/delivery, customer cancel/timeout stops everything; Background Check: standard skips state/MV/employment, invalid SSN skips all searches |
| Manual gate path | `get_pending_approvals` exposes context, gate `step_id`, confidence, evidence, open questions, and `expires_at`; approve/reject/expire transitions are correct |
| Approval-pending worker failure | 3 scenarios, **6/6** checks: pending approval survives two worker restarts; approve-after-restart completes; expire-after-restart expires; worker down past deadline still expires; all 3 Event Histories replay |
| Inference-lease crash/replay | 4 checks: Workflow completed, lease survived worker crash, single lease, Replayer succeeded |
| Quality | OMS: treatment 0 validation failures, 26/26 decision checks, 8/8 customer gates, 117 grounded evidence items; Background Check: 0 validation failures, 125 grounded evidence items; activation + quality gate **VALID** in both campaigns |
| Automated tests | **179 passing** — controller, plan, conditional activation, mid-workflow gates, validation, quality gates, OMS rules, Background Check rules, order rules, Workflow E2E, evaluation gates, single-agent baselines, v3 design guardrails |
| OMS official tests | Go `go1.27.5` installed locally; upstream unit tests `app/order`, `app/shipment`, `app/billing`, `app/fraud`, `app/temporalutil` pass; campaign mirrors the official `Test_Order` state semantics |
| Hygiene | release scan 80 files / 0 findings; policy preflight clean; OMS/Background Check/order scenario provenance clean |

## Quickstart

**Stack:** Windows, Python 3.12, PowerShell, Temporal Python SDK 1.38, Temporal CLI 1.11 / local dev server 1.33, DeepSeek (`deepseek-flash`).

### 1. Install

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe scripts\bootstrap_temporal_cli.py
```

### 2. Configure the model key

```powershell
$env:DEEPSEEK_API_KEY = '<your-deepseek-api-key>'

# Optional: persist for new processes
[Environment]::SetEnvironmentVariable('DEEPSEEK_API_KEY', '<your-deepseek-api-key>', 'User')
```

The key is read from the environment; it is never written to the repository.

### 3. Run the campaigns

```powershell
# OMS Reference Application: single_agent / temporal_only / attention_org
.\scripts\run-oms-eval.ps1 -Provider deepseek -RunId oms-local

# Background Check Reference Application: temporal_only / attention_org
.\scripts\run-eval.ps1 -Provider deepseek -RunId eval-local
```

Each command starts a local Temporal environment, a Worker, and the scripted human, then runs all conditions. Outputs under `runs/<run-id>/`: `eval_report.md`, `eval_summary.json`, and per-condition `result.json`, `ledger.jsonl`, `steps.jsonl`, `metadata.json`. Raw runs are excluded from git.

### 4. Run Temporal and drive the human gates yourself

```powershell
# Terminal 1: local Temporal dev server; UI at http://localhost:8233
.\scripts\start-temporal.ps1

# Terminal 2: Temporal Worker
.\scripts\run-worker.ps1

# Terminal 3: start an OMS workflow with a long customer-gate window for manual review
.\.venv\Scripts\python.exe -m attention_org.start_workflow --run-id oms-demo --approval-timeout-seconds 120 --plan plans\oms_order_org_v3.json --policy plans\policy_oms_homeostatic_v3.json --data data\oms_order_campaign_8.json
```

Inspect the Workflow in the UI (`attention-org-oms-demo`) or query pending gates:

```powershell
.\.venv\Scripts\python.exe -m attention_org.human_cli approvals --workflow-id attention-org-oms-demo

# Customer amend / cancel at the customer_amendment gate (use the returned approval_id)
.\.venv\Scripts\python.exe -m attention_org.human_cli approve --workflow-id attention-org-oms-demo --approval-id approval-0001 --note "customer accepts amendment" --actor customer
.\.venv\Scripts\python.exe -m attention_org.human_cli reject  --workflow-id attention-org-oms-demo --approval-id approval-0001 --note "customer cancels" --actor customer
```

Other human Signals: `interrupt`, `resume`, `note` (with `--work-id`, e.g. `OMS-4001` or `CAND-1001`). `resume` requires the current `pause_epoch`; the CLI can query it. A gate with no Signal before `expires_at` expires by durable timer.

### 5. Tests and recovery demonstrations

```powershell
# 179 automated tests
.\.venv\Scripts\python.exe -m unittest discover -s tests -v

# Temporal recovery: worker killed while an approval is pending
.\.venv\Scripts\python.exe scripts\approval_recovery_demo.py --run-id approval-recovery-local

# Temporal recovery: worker killed while inference is in flight
.\.venv\Scripts\python.exe scripts\crash_replay_demo.py --run-id crash-replay-local
```

Both demos write Event Histories and evidence JSON under their run directories; all recorded histories are replayed with Temporal's `Replayer`.

### 6. Pre-release hygiene

```powershell
.\.venv\Scripts\python.exe scripts\release_check.py
```

Checks personal paths, credential patterns, policy parity (OMS and Background Check), and scenario provenance across publishable files.

## Repository layout

| Path | Contents |
|---|---|
| [`attention_org/workflows.py`](attention_org/workflows.py) | `AttentionOrgWorkflow`: durable state, Signals, Queries, human gates, conditional activation, controller integration, ledger |
| [`attention_org/activities.py`](attention_org/activities.py) | Temporal Activities: model step, compression, artifact write |
| [`attention_org/worker.py`](attention_org/worker.py) · [`start_workflow.py`](attention_org/start_workflow.py) | Temporal Worker and Workflow launcher |
| [`attention_org/human_cli.py`](attention_org/human_cli.py) | Signal/Query CLI for approvals, interrupts, resumes, notes |
| [`attention_org/controller.py`](attention_org/controller.py) | Pure homeostatic control functions |
| [`attention_org/rules.py`](attention_org/rules.py) · [`validation.py`](attention_org/validation.py) | OMS, Background Check, and order postconditions; evidence/output gates |
| [`attention_org/prompts.py`](attention_org/prompts.py) · [`providers.py`](attention_org/providers.py) | Lean prompt contracts, answer-reference-preserving compression, DeepSeek and mock providers |
| [`attention_org/evaluation_oms.py`](attention_org/evaluation_oms.py) · [`evaluation_background.py`](attention_org/evaluation_background.py) | OMS three-condition campaign and Background Check two-condition campaign; gates and reports |
| [`plans/`](plans) | OMS plans/policies and Background Check plans/policies; v2 order plans retained for reproducing v2.0.0 |
| [`assets/`](assets) | Performance cards (SVG) used in this README |
| [`scripts/`](scripts) | Temporal launcher, worker, evaluations, OMS/Background Check data builders, performance-card builder, recovery demos, release check |
| [`tests/`](tests) | 179 automated tests |
| [`data/`](data) | 8-order OMS campaign data, 8-candidate Background Check campaign data, 8-order campaign data (v2), and legacy QA regression fixture |
| `runs/` | Local run artifacts; excluded from version control |

## References and inspiration

- Temporal Learn: [Example Applications](https://learn.temporal.io/examples/), [Background Check reference application](https://learn.temporal.io/examples/go/background-checks/), [OMS reference application](https://github.com/temporalio/reference-app-orders-go), [Human-in-the-loop cookbook](https://docs.temporal.io/ai/cookbook/human-in-the-loop-python), [Event History](https://docs.temporal.io/encyclopedia/event-history/event-history-python), [Testing and Replay](https://docs.temporal.io/develop/python/best-practices/testing-suite#how-to-replay-a-workflow-execution).
- Anthropic: [Effective context engineering for AI agents](https://www.anthropic.com/engineering/effective-context-engineering-for-ai-agents).
- LangChain: [Context Engineering for Agents](https://www.langchain.com/blog/context-engineering-for-agents).
- Chroma: [Context Rot](https://www.trychroma.com/research/context-rot).
- Cognitive Homeostatic Agents ([arXiv:2103.03359](https://arxiv.org/abs/2103.03359)), AGAO ([arXiv:2607.23678](https://arxiv.org/abs/2607.23678)), DACS ([arXiv:2604.07911](https://arxiv.org/abs/2604.07911)), CoThinker ([arXiv:2506.06843](https://arxiv.org/abs/2506.06843)), Lost in the Middle ([arXiv:2307.03172](https://arxiv.org/abs/2307.03172)).
- Third-party attributions, licenses, and synthetic-data notes: [`NOTICE`](NOTICE).

## License and notices

- Original source code and documentation are licensed under the **Apache License 2.0** — see [`LICENSE`](LICENSE).
- Third-party dependencies, the OMS and Background Check reference applications, the order-fulfill demo, HotpotQA, and design references are attributed in [`NOTICE`](NOTICE).
- Security reporting, data handling, and deployment guidance are in [`SECURITY.md`](SECURITY.md).
- Temporal, DeepSeek, OpenAI, and other names are trademarks of their respective owners.
