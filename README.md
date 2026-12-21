# AttentionOrg

### A Temporal-native organization layer for durable, human-gated LLM workflows — lower attention load, higher signal

[![Tests](https://img.shields.io/badge/tests-179%20passing-brightgreen)]()
[![Release](https://img.shields.io/badge/release-v3.0.0-blue)]()
[![Temporal](https://img.shields.io/badge/Temporal-1.38-6D5DF6)](https://docs.temporal.io/)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)

AttentionOrg is a **Temporal Python project** for running multi-role LLM work as a durable, human-gated organization. Temporal owns state, Signals, Queries, durable timers, leasing, retries, Event History, and replay. AttentionOrg adds **role-scoped attention budgets**, a **closed-loop homeostasis controller**, and **deterministic quality gates**, so every role works from the smallest useful context and every decision stays auditable and replayable.

v3 is validated on two official Temporal Reference Applications: **[OMS — Order Management System](https://github.com/temporalio/reference-app-orders-go)** (8 complex orders) and **[Background Check](https://github.com/temporalio/background-checks)** (8 candidates). Both keep **100% success** while lowering attention load and total tokens relative to v2.

## Performance

**OMS Reference Application** — 8 complex orders · DeepSeek (`deepseek-flash`) · same workflow, records, policy, customer script, and quality gates across all three conditions; `single_agent` is one generalist handling the whole order. Lower attention is better.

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

- **Lowest attention load:** `attention_org` reduces peak attention by **6.4%** and mean by **7.7%** versus the single generalist agent, and by **2.5%** on both metrics versus `temporal_only`.
- **Quality holds:** 8/8 order states, 8/8 task outcomes, 6/6 final answers, 26/26 decision checks, 8/8 customer gates, **0 treatment validation failures**, 100% success, activation + quality gate **VALID**.
- **Controller at work:** **47 control actions** — 5 accepted compressions, 9 rejected by the savings guard, 14 concurrency adjustments, 1 focus cooldown, 17 fairness boosts, 1 guarantee; 38 calibration samples.
- **Token efficiency:** 57,266 total tokens — **27.2% below v2** — while running split shipments, customer amend/cancel/timeout, per-shipment billing, cumulative limits, maintenance mode, delivery, and four official terminal order states.

**Background Check Reference Application** — 8 candidates, two durable human gates (candidate consent and hiring-manager approval), conditional federal/state criminal, motor vehicle, and employment checks. `attention_org` reaches peak **0.471** / mean **0.375** (v2: 0.536 / 0.477), 8/8 outcomes, 6/6 reached recommendations, 0 validation failures, 12 Signals + 2 durable expiries, and 48,511 tokens (**38.4% below v2**); 18 control actions, gate **VALID**.

**Against v2** (order release: 0.536 peak / 0.477 mean / 78,716 tokens): v3 OMS and Background Check lower peak attention by **7.6% / 12.1%**, mean attention by **17.3% / 21.4%**, and total tokens by **27.2% / 38.4%**.

## Inspiration & design

**The idea: attention is the scarce resource.** An LLM organization does not fail only because of token cost; roles lose focus as context grows. AttentionOrg treats **attention load** — actual prompt tokens ÷ the role's attention budget — as the resource to manage. Quality is a hard contract; token spend is the practical envelope.

1. **Durable by construction.** Human waits are Temporal Signals; deadlines are durable timers; work is lease-bound and fenced; failures are retried with bounded attempts; the ledger is rebuilt from Event History and verified with `Replayer`.
2. **Smallest high-signal context.** Each role gets only the records, policies, and compact cards it needs. In OMS, fraud sees the order and customer profile; billing sees the order and upstream handoff; delivery/resolution work from answer cards. In Background Check, each check sees only its own record; SSN receives no upstream card. Conditional branches remove work that cannot change the outcome.
3. **Closed-loop homeostasis.** The controller calibrates estimated pressure against actual provider usage with an asymmetric EWMA, predicts pressure per role, compresses when pressure is high and the savings guard agrees, adjusts concurrency, inserts focus cooldowns, grants fairness boosts and guarantees, and engages quality/budget guards.
4. **Compression that keeps provenance.** The compressor preserves `<step_id> answer: <value>` references; the Workflow appends any missing references deterministically, so strict grounding remains valid after lossy compression.
5. **Human authority and quality as contracts.** Candidates consent, customers amend/cancel, and hiring managers approve through explicit gates; unanswered gates expire. Every step has a deterministic postcondition, verbatim evidence grounding, an allowed-answer token, and a confidence floor.

**Where it comes from:** Temporal's [OMS](https://github.com/temporalio/reference-app-orders-go) and [Background Check](https://github.com/temporalio/background-checks) reference applications and its [Human-in-the-loop](https://docs.temporal.io/ai/cookbook/human-in-the-loop-python), [Event History](https://docs.temporal.io/encyclopedia/event-history/event-history-python), [message passing](https://docs.temporal.io/develop/python/message-passing), and [Replay](https://docs.temporal.io/develop/python/best-practices/testing-suite#how-to-replay-a-workflow-execution) docs; Anthropic's [Effective context engineering for AI agents](https://www.anthropic.com/engineering/effective-context-engineering-for-ai-agents), LangChain's [Context Engineering for Agents](https://www.langchain.com/blog/context-engineering-for-agents), and Chroma's [Context Rot](https://www.trychroma.com/research/context-rot); cognitive-homeostasis and attention-allocation work ([Cognitive Homeostatic Agents](https://arxiv.org/abs/2103.03359), [AGAO](https://arxiv.org/abs/2607.23678), [DACS](https://arxiv.org/abs/2604.07911), [CoThinker](https://arxiv.org/abs/2506.06843), [Lost in the Middle](https://arxiv.org/abs/2307.03172)).

## Temporal at the core

| Temporal primitive | How AttentionOrg uses it |
|---|---|
| **Workflow** | `AttentionOrgWorkflow` owns tasks, steps, leases, fencing, approvals, cooldowns, calibration, quality/budget state, and the ledger; time comes from `workflow.time()`. |
| **Activities** | `run_agent_step` (model call), `compress_agent_context` (compression), `write_run_artifacts` (projection); Activities do I/O, the Workflow decides. |
| **Signals** | `human_approval`, `human_interrupt`, `human_resume`, `human_note` — customer, candidate, hiring-manager, and operator decisions enter the same ledger. |
| **Queries** | `get_pending_approvals` (context + gate `step_id`), `get_status`, `get_ledger`, `get_task_result`. |
| **Durable timers** | Each human gate sets `expires_at`; the Workflow waits on a Temporal timer; cooldowns use workflow time. |
| **Worker & task queue** | `python -m attention_org.worker` polls the queue; `start-temporal.ps1` runs a local Temporal dev server with SQLite and UI. |
| **Event History & Replay** | Recovery demos kill the Worker, restart it, and replay recorded histories with Temporal's `Replayer`. |
| **Retry & fencing** | SDK Activity retry is capped at one attempt; the Workflow performs bounded retries and re-checks lease/fence before each attempt; stale results are discarded. |

**Why these workflows need Temporal:** a candidate consents, a customer amends an order, a hiring manager approves or lets a deadline pass; those waits must survive process restarts and expire cleanly. SSN validity and tier, stock availability, and fraud checks branch durably; eight tasks move through conditional DAGs concurrently with leases, budgets, gates, and audit trails; crashes must never double-apply a decision. Those are Workflow, Signal, timer, Event History, and Replay responsibilities.

## Workflows

**OMS** — `intake → inventory_plan → [needs amendment: customer_amendment · HUMAN GATE] → fraud_check → [allow: billing → delivery] → resolution`. The policy is deterministic: split shipments per warehouse; any out-of-stock item triggers an amendment and a customer decision (`amend` / `cancel` / timeout); per-shipment charge = merchandise + 10% tax + $10 shipping; maintenance mode blocks all charges; cumulative spending limit (> $0) blocks when prior charges + this order exceed the limit; orders end `completed`, `failed`, `cancelled`, or `timedOut`.

**Background Check** — `intake → consent_packet · HUMAN GATE → ssn_trace → federal_criminal / state_criminal / motor_vehicle / employment_verification → adjudication · HUMAN GATE`. Invalid SSN short-circuits all searches; standard tier runs only federal; a declined or unanswered consent ends the case before any search.

**Human gates** — every decision is a Temporal Signal with `approval_id`, gate `step_id`, context, and `expires_at`; approve/reject/expire transitions are deterministic; late Signals are rejected and recorded; nothing is auto-approved. `python -m attention_org.human_cli approvals|approve|reject|interrupt|resume|note` drives them.

**Controller** — pressure + actual usage (asymmetric EWMA calibration), compression (answer-reference-preserving), expansion, focus/rest cooldowns, fairness boosts/guarantees, adaptive concurrency, quality guard, token budget guard. All state is Workflow state; all actions are in `ledger.jsonl` and `metrics.loops`.

**Quality gates** — exact six-field JSON, allowed answer tokens, deterministic postconditions (`oms_inventory`, `oms_fraud`, `oms_billing`, `oms_delivery`, `oms_resolution`, `oms_triage`, `oms_single_resolution`; `background_*`; `order_*`), strict verbatim evidence grounding, confidence floors, human gates, and an activation + quality gate (policy parity, zero baseline controller actions, positive controller actions, complete human Signals, expected durable expiries, all outcomes/task states/final answers/decision checks, 0 treatment validation failures).

## Verification

- **179 automated tests passing** — controller, plan, conditional activation, mid-workflow gates, validation, quality gates, OMS/Background Check/order rules, Workflow E2E, evaluation gates, single-agent baseline, v3 design guardrails.
- **Recovery:** approval-pending worker failure 3 scenarios / **6/6** checks + 3 Event Histories replayed; inference-lease crash/replay **4/4** checks; `Replayer` succeeds.
- **Evidence:** OMS treatment 0 validation failures and 117 grounded evidence items; Background Check 0 validation failures and 125 grounded evidence items; activation + quality gate **VALID** in both campaigns.
- **OMS official tests:** Go `go1.27.5` installed locally; upstream unit tests `app/order`, `app/shipment`, `app/billing`, `app/fraud`, `app/temporalutil` pass; the campaign mirrors the official `Test_Order` state semantics.
- **Hygiene:** release scan **80 files / 0 findings**; policy preflight clean; scenario provenance clean.

## Quickstart

**Stack:** Windows, Python 3.12, PowerShell, Temporal Python SDK 1.38, Temporal CLI 1.11 / local dev server 1.33, DeepSeek (`deepseek-flash`).

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe scripts\bootstrap_temporal_cli.py
$env:DEEPSEEK_API_KEY = '<your-deepseek-api-key>'
```

```powershell
# OMS Reference Application: single_agent / temporal_only / attention_org
.\scripts\run-oms-eval.ps1 -Provider deepseek -RunId oms-local

# Background Check Reference Application: temporal_only / attention_org
.\scripts\run-eval.ps1 -Provider deepseek -RunId eval-local

# 179 automated tests
.\.venv\Scripts\python.exe -m unittest discover -s tests -v

# Temporal recovery: approval pending / inference in flight
.\.venv\Scripts\python.exe scripts\approval_recovery_demo.py --run-id approval-recovery-local
.\.venv\Scripts\python.exe scripts\crash_replay_demo.py --run-id crash-replay-local

# Pre-release hygiene
.\.venv\Scripts\python.exe scripts\release_check.py
```

Outputs under `runs/<run-id>/`: `eval_report.md`, `eval_summary.json`, and per-condition `result.json`, `ledger.jsonl`, `steps.jsonl`, `metadata.json`; raw runs are excluded from git.

To drive gates manually: start `.\scripts\start-temporal.ps1` and `.\scripts\run-worker.ps1`, launch an OMS workflow with `python -m attention_org.start_workflow --run-id oms-demo --approval-timeout-seconds 120 --plan plans\oms_order_org_v3.json --policy plans\policy_oms_homeostatic_v3.json --data data\oms_order_campaign_8.json`, then use `human_cli approvals --workflow-id attention-org-oms-demo` and `approve` / `reject` with the returned `approval_id`. An unanswered gate expires by durable timer.

## Repository layout

| Path | Contents |
|---|---|
| [`attention_org/workflows.py`](attention_org/workflows.py) · [`activities.py`](attention_org/activities.py) | `AttentionOrgWorkflow` and the three Temporal Activities |
| [`attention_org/worker.py`](attention_org/worker.py) · [`start_workflow.py`](attention_org/start_workflow.py) · [`human_cli.py`](attention_org/human_cli.py) | Worker, launcher, and human Signal/Query CLI |
| [`attention_org/controller.py`](attention_org/controller.py) · [`prompts.py`](attention_org/prompts.py) · [`providers.py`](attention_org/providers.py) | Homeostatic control, lean prompt contracts, answer-reference-preserving compression, DeepSeek/mock providers |
| [`attention_org/rules.py`](attention_org/rules.py) · [`validation.py`](attention_org/validation.py) | OMS, Background Check, and order postconditions; evidence/output gates |
| [`attention_org/evaluation_oms.py`](attention_org/evaluation_oms.py) · [`evaluation_background.py`](attention_org/evaluation_background.py) | OMS three-condition campaign; Background Check two-condition campaign |
| [`plans/`](plans) · [`data/`](data) · [`scripts/`](scripts) · [`tests/`](tests) | Campaign plans/policies, synthetic records, launchers/data builders/recovery demos, 179 tests |
| `runs/` | Local run artifacts; excluded from version control |

## References and license

- Temporal: [Example Applications](https://learn.temporal.io/examples/), [Background Check](https://learn.temporal.io/examples/go/background-checks/), [OMS](https://github.com/temporalio/reference-app-orders-go), [Human-in-the-loop](https://docs.temporal.io/ai/cookbook/human-in-the-loop-python), [Event History](https://docs.temporal.io/encyclopedia/event-history/event-history-python), [Testing and Replay](https://docs.temporal.io/develop/python/best-practices/testing-suite#how-to-replay-a-workflow-execution).
- Context engineering: Anthropic [Effective context engineering for AI agents](https://www.anthropic.com/engineering/effective-context-engineering-for-ai-agents); LangChain [Context Engineering for Agents](https://www.langchain.com/blog/context-engineering-for-agents); Chroma [Context Rot](https://www.trychroma.com/research/context-rot).
- Attention/cognition: [Cognitive Homeostatic Agents](https://arxiv.org/abs/2103.03359); [AGAO](https://arxiv.org/abs/2607.23678); [DACS](https://arxiv.org/abs/2604.07911); [CoThinker](https://arxiv.org/abs/2506.06843); [Lost in the Middle](https://arxiv.org/abs/2307.03172).

Original source code and documentation are licensed under **Apache License 2.0** (see [`LICENSE`](LICENSE)). Third-party dependencies, reference applications, the order-fulfill demo, HotpotQA, and design references are attributed in [`NOTICE`](NOTICE); security and data guidance is in [`SECURITY.md`](SECURITY.md). Temporal, DeepSeek, OpenAI, and other names are trademarks of their respective owners.
