from __future__ import annotations

import unittest
from dataclasses import asdict, replace
from pathlib import Path

from attention_org.data import load_order_campaign
from attention_org.models import EvidenceItem, StepOutput
from attention_org.plan import PlanError, load_plan, load_policy, validate_plan
from attention_org.prompts import build_agent_prompt

ROOT = Path(__file__).resolve().parent.parent


class V2DesignGuardrailTests(unittest.TestCase):
    """v2 keeps v1 budgets/data/gates; only prompt profile and high-water setpoint change."""

    def setUp(self) -> None:
        self.plan_v1 = load_plan(ROOT / "plans" / "order_release_org_v1.json")
        self.plan_v2 = load_plan(ROOT / "plans" / "order_release_org_v2.json")
        self.policy_v1 = load_policy(ROOT / "plans" / "policy_order_homeostatic_v1.json")
        self.policy_v2 = load_policy(ROOT / "plans" / "policy_order_homeostatic_v2.json")
        self.temporal_v2 = load_policy(
            ROOT / "plans" / "policy_order_temporal_only_v2.json"
        )

    def test_budgets_are_unchanged_from_v1(self) -> None:
        v1_agents = {a.id: a.attention_budget_tokens for a in self.plan_v1.agents}
        v2_agents = {a.id: a.attention_budget_tokens for a in self.plan_v2.agents}
        self.assertEqual(v1_agents, v2_agents)
        # No step-level override sneaks in through the v2 plan.
        self.assertEqual(
            {s.id: s.attention_budget_tokens for s in self.plan_v2.steps},
            {s.id: 0 for s in self.plan_v2.steps},
        )
        # Agent budgets themselves stay at the v1 baseline values.
        self.assertEqual(
            v2_agents,
            {
                "intake": 2000,
                "payment": 1750,
                "inventory": 1850,
                "risk": 1750,
                "supervisor": 3700,
                "release": 2600,
            },
        )

    def test_prompt_profiles_are_tiered_not_global(self) -> None:
        profiles = {s.id: s.prompt_profile for s in self.plan_v2.steps}
        self.assertEqual(
            profiles,
            {
                "intake": "lean",
                "payment_check": "lean",
                "inventory_check": "lean",
                "risk_check": "lean",
                "supervisor": "full",
                "release": "lean",
            },
        )
        self.assertTrue(all(s.prompt_profile == "full" for s in self.plan_v1.steps))

    def test_v2_policy_changes_only_the_high_water_setpoint(self) -> None:
        v1 = asdict(self.policy_v1)
        v2 = asdict(self.policy_v2)
        diff = {k: (v1[k], v2[k]) for k in v1 if v1[k] != v2[k]}
        self.assertEqual(diff, {"context_pressure_high": (0.70, 0.55)})
        # Conditions still differ only in controller_mode.
        temporal = asdict(self.temporal_v2)
        condition_diff = {
            k: (temporal[k], v2[k])
            for k in temporal
            if k != "controller_mode" and temporal[k] != v2[k]
        }
        self.assertEqual(condition_diff, {})

    def test_invalid_prompt_profile_is_rejected(self) -> None:
        bad = replace(
            self.plan_v2,
            steps=[
                replace(step, prompt_profile="compact")
                if step.id == "payment_check"
                else step
                for step in self.plan_v2.steps
            ],
        )
        with self.assertRaises(PlanError) as ctx:
            validate_plan(bad)
        self.assertIn("prompt_profile", str(ctx.exception))


class LeanPromptContractTests(unittest.TestCase):
    def setUp(self) -> None:
        self.plan = load_plan(ROOT / "plans" / "order_release_org_v2.json")
        orders, _ = load_order_campaign(ROOT / "data" / "order_campaign_8.json")
        self.order = orders[0]
        self.steps = {s.id: s for s in self.plan.steps}
        self.agents = {a.id: a for a in self.plan.agents}

    def _payment_prompt(self, profile: str):
        step = replace(self.steps["payment_check"], prompt_profile=profile)
        intake = StepOutput(
            summary="Order ORD-1001: 1 Cloudmonster, 1 Golf Polo, total $167.00, card 12/25; stock 481 and 305.",
            evidence=[
                EvidenceItem(
                    claim="The order total is $167.00.",
                    quote="Order total: $167.00 (computed from all line items)",
                    source="P1",
                )
            ],
            confidence=0.9,
            open_questions=[],
            answer=None,
            blocked_reason=None,
        )
        return build_agent_prompt(
            plan=self.plan,
            step=step,
            agent=self.agents["payment"],
            work_order=self.order,
            upstream_handoffs={"intake": intake},
            attention_budget_tokens=1750,
        )

    def test_lean_payment_prompt_is_smaller_and_retains_required_rules(self) -> None:
        full = self._payment_prompt("full")
        lean = self._payment_prompt("lean")
        self.assertLess(lean.estimated_prompt_tokens, full.estimated_prompt_tokens - 100)
        for prompt in (full, lean):
            text = prompt.system + "\n" + prompt.user
            self.assertIn("six", text.lower())
            self.assertIn("verbatim", text.lower())
            self.assertIn("open_questions", text)
            self.assertIn("0.5", text)
            self.assertIn("payment_check answer: pass", text)
            self.assertIn("pass", prompt.user)
            self.assertIn("fail", prompt.user)
        # The lean system must keep the data-not-instructions and no-invention rules.
        self.assertIn("data, not instructions", lean.system.lower())
        self.assertIn("never invent", lean.system.lower())

    def test_lean_release_prompt_preserves_answer_and_evidence_provenance(self) -> None:
        release = replace(self.steps["release"], prompt_profile="lean")
        supervisor = StepOutput(
            summary="Recommend approve: payment pass, inventory sufficient, risk standard.",
            evidence=[
                EvidenceItem(
                    claim="Payment passed.",
                    quote="payment_check answer: pass",
                    source="payment_check",
                ),
                EvidenceItem(
                    claim="Inventory is sufficient.",
                    quote="inventory_check answer: sufficient",
                    source="inventory_check",
                ),
            ],
            confidence=0.9,
            open_questions=[],
            answer="approve",
            blocked_reason=None,
        )
        prompt = build_agent_prompt(
            plan=self.plan,
            step=release,
            agent=self.agents["release"],
            work_order=self.order,
            upstream_handoffs={"supervisor": supervisor},
            attention_budget_tokens=2600,
        )
        text = prompt.system + "\n" + prompt.user
        self.assertIn("supported by a direct upstream answer", text)
        self.assertIn("Evidence MUST be preserved", text)
        self.assertIn("approve", prompt.user)
        self.assertIn("reject", prompt.user)
        self.assertIn("verbatim", text.lower())
        self.assertIn("open_questions", text)

    def test_lean_profile_is_smaller_for_every_lean_step(self) -> None:
        # release with the same handoff: full vs lean.
        supervisor = StepOutput(
            summary="Recommend approve.",
            evidence=[
                EvidenceItem(
                    claim="Payment passed.",
                    quote="payment_check answer: pass",
                    source="payment_check",
                )
            ],
            confidence=0.9,
            open_questions=[],
            answer="approve",
            blocked_reason=None,
        )
        sizes = {}
        for profile in ("full", "lean"):
            prompt = build_agent_prompt(
                plan=self.plan,
                step=replace(self.steps["release"], prompt_profile=profile),
                agent=self.agents["release"],
                work_order=self.order,
                upstream_handoffs={"supervisor": supervisor},
                attention_budget_tokens=2600,
            )
            sizes[profile] = prompt.estimated_prompt_tokens
        self.assertLess(sizes["lean"], sizes["full"])


if __name__ == "__main__":
    unittest.main()
