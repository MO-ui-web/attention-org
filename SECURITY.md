# Security Policy

AttentionOrg is a local orchestration and research system that combines Temporal workflows, LLM calls, human approval signals, and evaluation artifacts. This document explains how to report security issues and how to deploy the project safely.

## Supported versions

| Version | Status |
|---|---|
| `v3.x` (current `main`) | Supported with security fixes |
| `v2.x`, `v1.x` | Historical releases; upgrade to the current line |
| Older snapshots or unversioned local copies | Not supported |

Please include the version or commit SHA, the affected component, and whether the issue also affects a released package.

## Reporting a vulnerability

**Please do not open a public issue for security vulnerabilities or include real API keys, customer data, or unredacted run artifacts in a report.**

Use the repository's **GitHub Security Advisories** page ("Report a vulnerability") to start a private report. If private advisories are not enabled for the repository, open a minimal public issue asking the maintainers to establish a private channel; do not include exploit details in that issue.

A useful report includes:

- affected version/commit and component (`workflows.py`, `controller.py`, `validation.py`, `evaluation.py`, provider adapter, scripts, or deployment configuration);
- a clear description of the impact and the preconditions (for example: local-only, requires a malicious document, or requires access to the Temporal server);
- minimal reproduction steps or a synthetic proof of concept;
- whether any credentials or personal data were exposed, and the redacted logs needed to investigate;
- any suggested mitigation or patch.

**What to expect**

- Initial acknowledgment within 3 business days.
- Triage and severity assessment, with follow-up questions if needed.
- A fix or mitigation plan and coordinated disclosure timeline, normally 90 days after triage or as agreed for complex issues.
- Credit in the advisory/release notes if you wish.

Third-party vulnerabilities should be reported to the relevant upstream project (Temporal, OpenAI, DeepSeek, Python, or a dependency maintainer) as well as to AttentionOrg if the issue affects this project's usage or defaults.

## Scope

**In scope**

- Workflow state machine, task/step transitions, lease/fence handling, retry and replay behavior.
- Controller logic, policy validation, budget/quality guards, and approval timeout handling.
- Prompt construction, output validation, evidence grounding, postcondition checks, and approval-context handling.
- Provider adapters, CLI tools, local scripts, default plans/policies, and release/redaction scripts.
- Vulnerabilities that let a crafted work order, document, model output, or Signal bypass an enforced gate or corrupt the audit ledger.

**Out of scope**

- Vulnerabilities in Temporal, DeepSeek, OpenAI, Python, or other third-party dependencies that are not caused by AttentionOrg's integration or configuration (please report them upstream; we still welcome a heads-up if our defaults are affected).
- Social engineering, phishing, physical attacks, or denial-of-service against third-party hosted services.
- Issues that require the operator to intentionally disable documented protections, expose the local dev server to untrusted networks, or use real credentials in test prompts.
- Spam or reports without a reproducible security impact.

## Security model and safe deployment

AttentionOrg is designed for **local, trusted-operator** use by default. Before using it with external users, real business data, or production side effects, apply the controls below.

### Local runtime and access control

- `scripts/start-temporal.ps1` starts a **local Temporal dev server** with SQLite persistence. It does not provide TLS, authentication, tenant isolation, or production high availability.
- Do not expose the Temporal gRPC/UI ports, the local worker, or the CLI to untrusted networks. Keep them on loopback or behind an authenticated, encrypted gateway.
- The local system has no RBAC, tenant model, or user authentication. `actor` fields on human signals are self-declared and are **not** identity or authorization. Do not rely on them as access control.
- In a production deployment, route human approval/interrupt/resume signals through an authenticated approval channel and enforce authorization independently of this project.

### Untrusted inputs and model output

- Treat work orders, source documents, prompts, and LLM outputs as untrusted data. AttentionOrg enforces output structure, evidence grounding, deterministic campaign postconditions, allowed-answer tokens, confidence thresholds, and approval context, but these are **not** a complete prompt-injection or data-exfiltration defense.
- Apply least privilege to any external tools, network access, or downstream systems connected to a deployment. The Background Check campaign intentionally has no real background check, credit, criminal, employment, or hiring side effects: an "adjudication" is a model recommendation plus human Signals. Candidate records are synthetic; do not replace them with real personal data without a lawful basis and appropriate controls.
- Do not connect a production deployment to payment, inventory, or fulfillment systems without an independent authorization policy, idempotency, reconciliation, and audit controls.
- Prompt content may contain business data; avoid putting secrets, credentials, or unnecessary personal data into prompts or work orders.

### API keys and secrets

- `DEEPSEEK_API_KEY` is read from the process or Windows user environment. Never commit keys, `.env` files, or key-bearing logs.
- `.env`, `.venv/`, `.temporal-cli/`, `runs/`, and raw evaluation artifacts are excluded by `.gitignore`.
- `scripts/release_check.py` scans releasable files for common credential shapes and personal paths, but it is a hygiene check, not a guarantee. Run it before publishing and review the diff manually.
- If a key is exposed, rotate it immediately and remove it from history and artifacts; assume it is compromised.

### Run artifacts and personal data

- `runs/` contains raw prompts, model outputs, source-document excerpts, local absolute paths, Temporal histories, and process logs. `metadata.json` marks these artifacts as `local-sensitive`.
- `runs/` is excluded from source distribution by default. Do not publish raw run directories. Share reviewed, redacted summaries or selected evidence reports instead.
- `scripts/release_check.py --include-runs` is an explicit audit mode and is expected to report findings for raw runs; its output should not be published.
- Local Temporal databases (`runs/local-temporal/`) and process logs can retain prompts and metadata. Delete or secure them according to your data-retention policy.
- The legacy HotpotQA fixture and third-party materials have their own terms; see `NOTICE`.

### Dependencies and release hygiene

- Runtime dependencies are pinned in `requirements.txt` and `requirements.lock.txt`. Monitor the Temporal SDK, OpenAI SDK, and transitive packages for security advisories and upgrade deliberately.
- Before publishing a release: run `scripts/release_check.py`; ensure no `tmp*` or debug directories remain in the project root; verify that `runs/` is not included; and confirm third-party attribution and license terms in `NOTICE` and `LICENSE`.
- Release artifacts and evaluation evidence should be reproducible from a tagged commit and a documented command sequence.

## Safe harbor

Good-faith security research that respects this policy is welcome. Please avoid privacy violations, data destruction, service disruption, and testing against systems you do not own or have permission to test. We will not pursue legal action for good-faith research conducted in accordance with this policy.

## Updates

This policy may be updated as the project evolves. The current version is maintained in the repository and referenced from `README.md` and `NOTICE`.
