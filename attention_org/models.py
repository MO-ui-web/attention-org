"""Shared data types for AttentionOrg v1.

Only plain dataclasses and built-in containers are used here so the same types
can cross the Temporal Workflow/Activity boundary and be serialized to JSON.
"""

from dataclasses import dataclass, field
from typing import Any


@dataclass
class AgentSpec:
    """A department/agent in the attention organization."""

    id: str
    display_name: str
    role_prompt: str
    attention_budget_tokens: int
    max_focus_seconds: float = 120.0
    cooldown_seconds: float = 2.0


@dataclass
class StepSpec:
    """One bounded step in the organization's task graph."""

    id: str
    role: str
    depends_on: list[str]
    instruction: str
    attention_budget_tokens: int = 0
    paragraph_indices: list[int] = field(default_factory=list)
    include_all_paragraphs: bool = False
    include_paragraph_titles: bool = False
    upstream_fields: list[str] = field(
        default_factory=lambda: ["summary", "evidence", "confidence"]
    )
    requires_answer: bool = False
    # A step-level human gate. The step waits for a durable human approval
    # before downstream work is activated (mid-workflow gates, e.g. candidate
    # consent). The final step is also gated when the policy requires it.
    requires_approval: bool = False
    # Conditional activation: all entries must match the referenced upstream
    # step's answer. Each entry is {"step": <ancestor step id>, "answer_in": [...]}.
    # An empty list means the step always runs when its dependencies are ready.
    run_if: list[dict[str, Any]] = field(default_factory=list)
    block_on_blocked_reason: bool = True
    prompt_profile: str = "full"
    compression_enabled: bool = True
    allow_context_expansion: bool = True
    expansion_fields: list[str] = field(default_factory=list)
    answer_must_be_supported: bool = False
    allowed_answers: list[str] = field(default_factory=list)
    postcondition: str | None = None
    timeout_seconds: float = 180.0
    max_attempts: int = 2


@dataclass
class PlanSpec:
    name: str
    description: str
    agents: list[AgentSpec]
    steps: list[StepSpec]
    final_step_id: str


@dataclass
class PolicySpec:
    """Setpoints, controller weights, and actuator limits.

    ``context_pressure`` is intentionally relative to the agent's configured
    attention budget, not to the model's physical context window. The model
    window is a safety ceiling; organizational attention is the controlled
    resource.
    """

    controller_mode: str = "homeostatic"
    context_pressure_low: float = 0.20
    context_pressure_high: float = 0.70
    context_pressure_hard_high: float = 0.80
    focus_fraction_low: float = 0.20
    focus_fraction_high: float = 0.85
    focus_window_seconds: float = 120.0
    cooldown_refractory_seconds: float = 60.0
    max_concurrent_leases: int = 4
    fairness_grace_seconds: float = 10.0
    fairness_guarantee_seconds: float = 30.0
    max_validation_attempts: int = 2
    max_compression_attempts: int = 1
    # Online context-pressure calibration. The estimator is never trusted
    # blindly after an under-estimate: upward corrections apply immediately and
    # decay slowly; over-estimates relax gradually.
    calibration_alpha: float = 0.35
    calibration_margin: float = 0.05
    # Focus cooldown becomes longer when the focus error is larger.
    cooldown_gain: float = 1.0
    # Outcome/quality guard (validation or execution failures in a trailing
    # window of inference calls).
    quality_window_calls: int = 6
    quality_min_samples: int = 4
    quality_failure_high: float = 0.25
    quality_compression_shift: float = 0.10
    quality_concurrency_cut: int = 1
    # Optional run-level token budget guard. 0 disables it. It is intentionally
    # separate from the per-agent context-pressure setpoints.
    token_budget_tokens: int = 0
    budget_pressure_high: float = 0.80
    budget_pressure_hard: float = 0.95
    budget_value_weight: float = 1.0
    budget_concurrency_cut: int = 1
    # Compression worthiness floor: minimum upstream tokens, or a fraction of
    # the attention budget, whichever is larger. The default keeps the v2
    # behaviour (15%, 250-token floor); a task with compact structured handoffs
    # can lower it deliberately in its policy.
    compression_min_upstream_tokens: int = 250
    compression_min_upstream_fraction: float = 0.15
    # Minimum estimated-token gain required before underfill expansion is used.
    expansion_min_gain_tokens: int = 20
    # Optional minimum confidence for a non-blocked answer (0 disables).
    min_answer_confidence: float = 0.0
    value_weight: float = 0.5
    priority_weight: float = 1.0
    fairness_weight: float = 0.8
    focus_low_weight: float = 0.4
    pressure_penalty: float = 1.0
    provider: str = "mock"
    model: str = "deepseek-flash"
    max_output_tokens: int = 700
    temperature: float = 0.0
    require_human_approval: bool = False
    # Durable approval deadline. 0 means wait indefinitely (previous behavior).
    approval_timeout_seconds: float = 0.0


@dataclass
class Paragraph:
    title: str
    text: str


@dataclass
class WorkOrder:
    work_id: str
    question: str
    paragraphs: list[Paragraph]
    priority: int = 5
    value: float = 0.5


@dataclass
class AttentionOrgInput:
    run_id: str
    work_orders: list[WorkOrder]
    plan: PlanSpec
    policy: PolicySpec
    artifact_root: str


@dataclass
class Usage:
    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0
    prompt_cache_hit_tokens: int = 0
    prompt_cache_miss_tokens: int = 0
    model: str = ""
    finish_reason: str = ""
    latency_ms: int = 0


@dataclass
class AgentCallInput:
    run_id: str
    work_id: str
    step_id: str
    agent_id: str
    system_prompt: str
    user_prompt: str
    model: str
    max_output_tokens: int
    temperature: float = 0.0
    provider: str = "mock"
    estimated_prompt_tokens: int = 0
    lease_id: str = ""
    fencing_token: int = 0


@dataclass
class LLMCallResult:
    text: str
    usage: Usage


@dataclass
class CompressionCallInput:
    run_id: str
    work_id: str
    step_id: str
    agent_id: str
    system_prompt: str
    user_prompt: str
    model: str
    max_output_tokens: int
    temperature: float = 0.0
    provider: str = "mock"
    lease_id: str = ""
    fencing_token: int = 0


@dataclass
class EvidenceItem:
    claim: str
    quote: str
    source: str


@dataclass
class StepOutput:
    summary: str
    evidence: list[EvidenceItem]
    confidence: float
    open_questions: list[str]
    answer: str | None
    blocked_reason: str | None


@dataclass
class LedgerEvent:
    seq: int
    at: float
    kind: str
    actor_type: str
    actor_id: str
    work_id: str | None = None
    step_id: str | None = None
    lease_id: str | None = None
    data: dict[str, Any] = field(default_factory=dict)


@dataclass
class TaskResult:
    work_id: str
    status: str
    answer: str | None
    priority: int
    value: float
    started_at: float
    finished_at: float
    prompt_tokens: int
    completion_tokens: int
    step_statuses: dict[str, str]
    error: str | None = None
    confidence: float | None = None
    low_confidence: bool = False
    approval_status: str | None = None


@dataclass
class AttentionOrgResult:
    run_id: str
    workflow_id: str
    status: str
    started_at: float
    finished_at: float
    artifact_dir: str
    task_results: list[TaskResult]
    ledger_count: int
    metrics: dict[str, Any]


@dataclass
class ArtifactInput:
    run_id: str
    artifact_root: str
    result: dict[str, Any]
    ledger: list[dict[str, Any]]
    steps: list[dict[str, Any]]
    metadata: dict[str, Any]
    steps_zlib_b64: str = ""


@dataclass
class ApprovalRequest:
    approval_id: str
    work_id: str
    step_id: str
    answer: str | None
    summary: str
    created_at: float
    status: str = "pending"
    decision_note: str | None = None
    decided_at: float | None = None
    decided_by: str | None = None
    expires_at: float | None = None
    timeout_seconds: float = 0.0
    confidence: float = 0.0
    evidence: list[dict[str, Any]] = field(default_factory=list)
    open_questions: list[str] = field(default_factory=list)
    low_confidence: bool = False
    evidence_count: int = 0
