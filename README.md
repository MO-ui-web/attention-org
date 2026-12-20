# AttentionOrg

### Homeostatic attention control for durable multi-agent workflows

**Keep multi-agent LLM teams within budget, in rhythm, and auditable — even when the work spans human approvals, durable waits, and long-running state.**

AttentionOrg is a Windows-local orchestration system that treats **organizational attention as a first-class, controllable resource**. It combines deterministic closed-loop control — context budgets, compression and expansion, focus/rest, wait-aware fairness, adaptive concurrency, quality and budget guards — with **Temporal's durable execution**. The result is a multi-role agent workflow that can pause for a human, expire cleanly, survive worker failures, and explain every action from a single ledger.

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Temporal](https://img.shields.io/badge/Temporal-1.38-1F6FEB)
![Tests](https://img.shields.io/badge/tests-86%20passing-brightgreen)
![License](https://img.shields.io/badge/license-Apache--2.0-blue)

> **In an 8-order release campaign:** peak attention load **−5.1%**, high-pressure calls **3 → 0**, and business outcomes held at **8/8** — while the controller executed **64 control actions**.

---

## Why AttentionOrg

Agent teams rarely fail because a single model call is too weak. They fail because **attention is allocated badly**:

- Upstream handoffs keep growing; context pressure climbs; critical steps decide at the edge of their budget.
- One agent stays focused for too long without recovery, and judgment starts to drift.
- High-priority work keeps cutting the queue; low-priority work waits indefinitely.
- Human approvals, timeouts, and external waits span minutes or days — a single chat completion cannot hold that state.
- When something goes wrong, there is a transcript, but no auditable record of **why** the system acted, what was waiting, or how to resume.

AttentionOrg treats these as **control problems**, not prompt problems. It gives every role a budget, observes actual usage, and closes the loop across the workflow. Temporal supplies the durable substrate: signals, timers, state, retries, and replay.

## Inspiration

AttentionOrg brings together three lines of work:

1. **Durable execution and human-in-the-loop workflows.** Temporal's official [order-fulfill demo](https://github.com/temporal-sa/temporal-order-fulfill-demo) shows approval signals, expiry timeouts, and invalid-order handling in a durable workflow. The [Human-in-the-loop cookbook](https://docs.temporal.io/ai/cookbook/human-in-the-loop-python) and [Event History](https://docs.temporal.io/encyclopedia/event-history/event-history-python) provide the underlying message, timer, state, and replay primitives.
2. **Homeostatic control.** *Cognitive Homeostatic Agents* ([arXiv:2103.03359](https://arxiv.org/abs/2103.03359)) frames attention and resource regulation as setpoint-driven feedback loops. AttentionOrg turns that idea into engineering: explicit thresholds and actuators for pressure, focus, fairness, concurrency, quality, and budget.
3. **Multi-agent attention orchestration.** AGAO ([arXiv:2607.23678](https://arxiv.org/abs/2607.23678)) treats attention allocation as a runtime orchestration variable; DACS ([arXiv:2604.07911](https://arxiv.org/abs/2604.07911)) emphasizes role isolation and focused context; CoThinker ([arXiv:2506.06843](https://arxiv.org/abs/2506.06843)) motivates explicit budgets and communication restraint.

AttentionOrg's position is simple: **the orchestration layer should decide who gets how much attention, when.** The controller observes actual pressure, focus, and waiting; it compresses, expands, rests, schedules, and throttles. Temporal makes those decisions durable.

## What it does

| Conventional agent orchestration | AttentionOrg |
|---|---|
| One long prompt carries everything | Per-role budgets; minimal direct-dependency handoffs; compression/expansion on demand |
| Fixed concurrency and fixed order | Adaptive concurrency and admission driven by predicted pressure and quality/budget stress |
| Compression and rest by guesswork | Actual-usage calibration, pressure thresholds, and focus cooldowns — every action recorded |
| Approval by polling or in-process sleep | Temporal Signal wake-up, durable timeout, and an explicit `expired` terminal state |
| Hard to reconstruct why the system acted | Unified ledger for agent, controller, human, and system events, ordered by `seq` |
| Retries and crashes duplicate work or lose state | Leases, fencing, bounded retries, and Event History replay |

## Core capabilities

### 1. Homeostatic attention control

A deterministic controller in [`attention_org/controller.py`](attention_org/controller.py) — pure functions with no I/O, randomness, or wall-clock reads — closes the loop around every role:

- **Organizational attention budget.** Each role/step declares `attention_budget_tokens`; context pressure is prompt tokens divided by that budget.
- **Actual-usage calibration.** Every inference returns real prompt usage. Asymmetric EWMA calibration lifts estimates immediately on overshoot and smooths them downward; predicted pressure drives compression, admission, scoring, and concurrency.
- **Compression and expansion.** When predicted pressure exceeds the high threshold, a compression lease pulls the target step back into the safe band. When load is low and the plan allows it, expansion can supply additional upstream fields.
- **Focus and recovery.** A rolling focus window and streak trigger cooldowns; the rest duration scales with the severity of overshoot.
- **Wait-aware fairness.** Capable candidates receive fairness weight after a grace period; candidates waiting past the guarantee threshold enter the next-available-slot priority set.
- **Adaptive concurrency.** Active pressure, quality stress, and budget stress can reduce the effective concurrency limit and restore it when conditions clear. In-flight calls are never preempted.
- **Quality guard.** A rise in recent validation/execution failure rate tightens the compression threshold early and reduces concurrency.
- **Token budget guard.** Optional run-level token budgets support tiered admission control (`tight` / `exhausted`) to keep total consumption under control.

Every control action is derived from explicit state and written to the workflow ledger. Nothing is hidden in a prompt.

### 2. Temporal durable execution

A single `AttentionOrgWorkflow` owns all orchestration state: tasks, steps, leases, fencing epochs, cooldowns, approvals, calibration, quality and budget state, and the ledger.

- **Activities stay thin.** Model calls and artifact writes run as Activities; Temporal-level retry is fixed at one attempt, while the workflow performs its own bounded retry loop and re-checks lease and fence before every attempt.
- **Human input is first-class.** Four signals share one validated dispatch path:
  - `human_approval` — approve or reject a pending final output;
  - `human_interrupt` — pause a task, revoke its lease, fence stale results;
  - `human_resume` — requires the current `pause_epoch`; stale or missing epochs are ignored;
  - `human_note` — an audit-only note stored in the ledger.
- **Approval expiry is durable.** `approval_timeout_seconds` sets an `expires_at`; the workflow waits on a Temporal timer. If no decision arrives, the approval expires and the task enters `expired` — never auto-approved. Approvals carry confidence, evidence, open questions, low-confidence flag, and expiry context for the reviewer.
- **Approval deadline is enforced at the handler.** A signal arriving at or after `expires_at` does not become a human decision; it is recorded as a late signal and the approval expires.
- **Crash recovery is tested.** Fault-injection demos kill the worker while an approval is pending, while inference is in flight, and while the worker is down past an approval deadline; restarted workers recover pending state, complete or expire correctly, and replay Event History deterministically.

### 3. Evidence-oriented quality gates

Model output is treated as untrusted until it passes the workflow's checks:

- **Output contract.** Exactly six fields with strict size caps; unexpected keys are rejected; a `finish_reason` other than `stop`/`end_turn` is treated as truncation and routed to repair.
- **Exact decision tokens.** `allowed_answers` enforces values such as `approve`/`reject` or `pass`/`fail`.
- **Deterministic postconditions.** [`rules.py`](attention_org/rules.py) recomputes order payment, inventory, risk, and supervisor consistency from visible records and policy. A model answer that conflicts with the rules is rejected.
- **Evidence grounding.**
  - Raw paragraph quotations must appear verbatim in a visible paragraph.
  - Upstream citations must come from a direct dependency's rendered handoff, or be a reference containing that step's answer token.
  - The final step's evidence must be a subset of its direct upstream evidence, and its answer must be supported by upstream answer/evidence.
- **Confidence and approval context.** Low-confidence answers must state open questions or a blocker; answers below `min_answer_confidence` are rejected; approvals expose `confidence`, `evidence`, `open_questions`, `low_confidence`, and `expires_at`.
- **Activation gate.** Evaluation verifies policy parity between conditions, zero controller actions in the baseline, positive controller actions in the homeostatic condition, complete human decisions, and expired timeout orders in both conditions. An invalid real-provider run exits non-zero.

### 4. Unified human–agent ledger and observability

- Every lease grant, compression, expansion, cooldown, concurrency change, fairness boost, quality/budget guard, approval, expiry, retry, discard, completion, and failure is written to one `ledger.jsonl`.
- `steps.jsonl` retains prompts, call logs, usage, estimated/predicted/actual pressure, compression/expansion state, and approval context; `metrics` summarizes control-loop activity and quality signals.
- Humans, agents, the controller, and the system share one event model, so the record can answer: *Why was this step compressed? Which lease was revoked? When did this approval expire? Why did this retry happen?*

## Attention control in action

The evaluation is an **8-order release campaign** built on the order-approval, timeout, and invalid-order mechanics of Temporal's official order-fulfill demo. Each order carries six inputs: order record, stock record, payment policy, fulfillment policy, risk policy, and approval policy. Both conditions share the same plan, prompts, model (`deepseek-flash`), data, human script, and Temporal runtime:

- `temporal_only` — the same durable workflow without the attention controller.
- `attention_org` — the same workflow with the homeostatic controller enabled.

### Attention load

Organizational attention load is measured as **actual context pressure**: prompt tokens divided by the role's attention budget.

| Metric | temporal_only | attention_org | Change |
|---|---:|---:|---:|
| Peak actual context pressure | 0.734 | **0.697** | **−5.1%** |
| Mean actual context pressure | 0.631 | **0.601** | **−4.7%** |
| Calls above high threshold (0.70) | 3 | **0** | **Eliminated** |
| Calls above hard threshold (0.80) | 0 | 0 | Held at zero |

Compression brought predicted pressure for the target step from roughly 0.70–0.79 to 0.54–0.57; actual pressure after compression was roughly 0.47–0.52.

### Control actions executed

In this campaign, `attention_org` executed **64 control actions**:

| Control action | Count | Notes |
|---|---:|---|
| Context compressions | **8** | All on the supervisor step; predicted pressure moved below the high threshold |
| Concurrency-limit adjustments | **8** | 4 downshifts and 4 recoveries |
| Focus cooldowns | **5** | Release pressure and restore attention rhythm |
| Fairness boosts | **35** | Wait-aware weighting after grace |
| Fairness guarantee grants | **8** | Priority for the next available slot after reaching the guarantee |
| Calibration samples (feedback) | **48** | Actual-vs-estimated feedback driving subsequent predictions; not counted in the 64 actions |

Business outcomes were preserved: both conditions produced **8/8 correct recommendations and 8/8 expected outcomes** — 4 completed, 3 rejected, 1 expired. Seven human approve/reject signals and one 10-second durable approval expiry (ORD-1003) occurred in each condition.

> Raw run artifacts live under `runs/` and are excluded from version control by default.

## Architecture

```mermaid
flowchart TB
    H["Human operator / approver"] -- "approve · reject · interrupt · resume · note" --> CLI["human_cli / scripted human"]
    CLI -- "Temporal Signal / Query" --> W

    subgraph T["Temporal durable execution"]
        W["AttentionOrgWorkflow<br/>state · controller · approvals · ledger"]
        W -- "run_agent_step" --> P["Provider<br/>DeepSeek / pluggable"]
        W -- "compress_agent_context" --> P
        W -- "write_run_artifacts" --> A[("runs/&lt;run-id&gt;<br/>result · ledger · steps · metadata")]
    end

    P --> M["LLM API"]
    C["controller.py<br/>pure functions"] -.-> W
    R["rules.py · validation.py"] -.-> W
```

### The release workflow

```text
intake
  └─ payment_check ─┐
     inventory_check ├─ supervisor ─ release ─ human approval ─ completed / rejected
     risk_check ─────┘                         └─ durable timeout ─ expired
```

- `intake` reads the order and stock records.
- `payment_check`, `inventory_check`, and `risk_check` each receive the minimal records and policies they need, emit exact decision tokens, and satisfy deterministic postconditions.
- `supervisor` sees all six records plus the three checks, and recommends `approve` or `reject`.
- `release` depends solely on the supervisor handoff; its answer and evidence must be supported upstream.
- Human approval, rejection, or durable expiry determines the terminal state. Every step writes to the same ledger.

## Quickstart

**Requirements:** Windows, Python 3.12, PowerShell. The Temporal CLI is downloaded automatically into `.temporal-cli/` by the Python SDK.

### 1. Install

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe scripts\bootstrap_temporal_cli.py
```

### 2. Configure the model key

The DeepSeek key is read from the environment and never stored in the repository.

```powershell
$env:DEEPSEEK_API_KEY = '<your-deepseek-api-key>'

# Optional: persist for new processes via the Windows user environment
[Environment]::SetEnvironmentVariable('DEEPSEEK_API_KEY', '<your-deepseek-api-key>', 'User')
```

### 3. Run the release campaign

One command starts a local Temporal environment, the worker, and the scripted human reviewer, then writes the full evidence directory:

```powershell
.\scripts\run-eval.ps1 -Provider deepseek -RunId eval-local
```

Output lands in `runs/eval-local/`: `eval_report.md`, `eval_summary.json`, and per-condition `result.json`, `ledger.jsonl`, `steps.jsonl`, and `metadata.json`. The command prints the activation-gate result; an invalid real-provider run exits non-zero.

### 4. Drive human approvals interactively

To act as the approver yourself, start Temporal and the worker in separate terminals:

```powershell
# Terminal 1 — local Temporal (UI at http://localhost:8233)
.\scripts\start-temporal.ps1

# Terminal 2 — worker
.\scripts\run-worker.ps1

# Terminal 3 — start a campaign with a longer approval window
.\.venv\Scripts\python.exe -m attention_org.start_workflow --run-id order-demo --approval-timeout-seconds 120

# Inspect pending approvals (confidence, evidence, open questions, expires_at)
.\.venv\Scripts\python.exe -m attention_org.human_cli approvals --workflow-id attention-org-order-demo

# Approve or reject
.\.venv\Scripts\python.exe -m attention_org.human_cli approve --workflow-id attention-org-order-demo --approval-id approval-0001 --note "approved" --actor local-user
.\.venv\Scripts\python.exe -m attention_org.human_cli reject  --workflow-id attention-org-order-demo --approval-id approval-0001 --note "not approved" --actor local-user
```

Other human actions:

```powershell
.\.venv\Scripts\python.exe -m attention_org.human_cli interrupt --workflow-id attention-org-order-demo --work-id ORD-1001 --reason "needs review"
.\.venv\Scripts\python.exe -m attention_org.human_cli resume --workflow-id attention-org-order-demo --work-id ORD-1001 --pause-epoch 1
.\.venv\Scripts\python.exe -m attention_org.human_cli note --workflow-id attention-org-order-demo --work-id ORD-1001 --text "checking with finance"
```

`resume` requires the current `pause_epoch`; when omitted, the CLI queries the current value and sends it.

### 5. Tests and recovery demos

```powershell
# 86 automated tests
.\.venv\Scripts\python.exe -m unittest discover -s tests -v

# Worker failure while an approval is pending: kill, restart, approve/expire, replay
.\.venv\Scripts\python.exe scripts\approval_recovery_demo.py --run-id approval-recovery-local

# Worker failure while inference is in flight: crash, recover, replay
.\.venv\Scripts\python.exe scripts\crash_replay_demo.py --run-id crash-replay-local
```

### 6. Pre-release check

```powershell
# Hygiene scan: personal paths, credential patterns, policy parity, scenario provenance
.\.venv\Scripts\python.exe scripts\release_check.py
```

Raw run artifacts contain prompts, model outputs, and local paths. They are excluded by `.gitignore`; see [`SECURITY.md`](SECURITY.md) before sharing any artifact.

## Verification

| Verification | Result |
|---|---|
| Automated tests | **86 passing** — controller, plan, validation, quality gates, rules, workflow, evaluation gates, input validation |
| Release campaign | Activation gate **VALID**; both conditions **8/8** recommendations and **8/8** expected outcomes; peak attention load **−5.1%**; high-pressure calls **3 → 0** |
| Approval-pending worker failure | 3 scenarios, **6/6** checks passed; all 3 Event Histories replayed successfully |
| Inference-lease crash/replay | 4 checks passed: workflow completed, lease survived, single lease, Replayer succeeded |
| Human approval and expiry | 7 human signals + 1 durable 10s expiry per condition; `approval_expired` and `expired` terminal states correct |
| Evidence and answer quality | Verbatim grounding, upstream citation checks, final-evidence subset, deterministic order postconditions; 0 validation failures in the campaign |

## Repository layout

| Path | Contents |
|---|---|
| [`attention_org/`](attention_org) | Workflow, controller, validation, rules, prompts, providers, evaluation, CLIs, and worker |
| [`plans/`](plans) | Order-release plan and the two matched policies (`temporal_only` / `attention_org`) |
| [`scripts/`](scripts) | One-command evaluation, Temporal launcher, recovery demos, release check |
| [`tests/`](tests) | 86 automated tests covering controller, validation, quality gates, workflow, and evaluation gates |
| [`data/`](data) | 8-order campaign data and the legacy QA regression fixture |
| [`runs/`](runs) | Local evaluation artifacts; excluded from version control |

## License and notices

- Original source code and documentation are released under the **Apache License 2.0** — see [`LICENSE`](LICENSE).
- Third-party dependencies, scenario/data references, and design references are attributed in [`NOTICE`](NOTICE). Third-party materials retain their own terms.
- Security reporting, data handling, and deployment guidance are in [`SECURITY.md`](SECURITY.md).
- Temporal, DeepSeek, OpenAI, and other names are trademarks of their respective owners.

---

**AttentionOrg** — give your agent organization a budget, a rhythm, a human approval path, and a way back from failure.
