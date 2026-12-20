from __future__ import annotations

import json
import unittest
from pathlib import Path

from attention_org.data import load_work_orders
from attention_org.models import EvidenceItem, StepOutput
from attention_org.plan import load_plan
from attention_org.prompts import build_agent_prompt
from attention_org.token_estimation import estimate_prompt_tokens
from attention_org.validation import extract_json_object, parse_step_output

ROOT = Path(__file__).resolve().parent.parent


class PromptTests(unittest.TestCase):
    def setUp(self) -> None:
        self.plan = load_plan(ROOT / "plans" / "hotpotqa_org_v1.json")
        self.orders = load_work_orders(ROOT / "data" / "hotpotqa_pilot_8.json", limit=2)
        self.steps = {step.id: step for step in self.plan.steps}
        self.agents = {agent.id: agent for agent in self.plan.agents}

    def _scope_output(self) -> StepOutput:
        return StepOutput(
            summary="scope-summary: bridge the two entities via the album",
            evidence=[],
            confidence=0.7,
            open_questions=[],
            answer="SHOULD-NOT-APPEAR",
            blocked_reason=None,
        )

    def test_scope_gets_titles_but_not_paragraph_text(self) -> None:
        order = self.orders[0]
        step = self.steps["scope"]
        prompt = build_agent_prompt(
            plan=self.plan,
            step=step,
            agent=self.agents[step.role],
            work_order=order,
            upstream_handoffs={},
            attention_budget_tokens=self.agents[step.role].attention_budget_tokens,
        )
        self.assertIn(order.question, prompt.user)
        self.assertIn(order.paragraphs[0].title, prompt.user)
        self.assertNotIn(order.paragraphs[0].text[:80], prompt.user)
        self.assertNotIn("SHOULD-NOT-APPEAR", prompt.user)

    def test_evidence_gets_only_its_slice_and_selected_upstream_fields(self) -> None:
        order = self.orders[0]
        step = self.steps["evidence_1"]
        prompt = build_agent_prompt(
            plan=self.plan,
            step=step,
            agent=self.agents[step.role],
            work_order=order,
            upstream_handoffs={"scope": self._scope_output()},
            attention_budget_tokens=self.agents[step.role].attention_budget_tokens,
        )
        self.assertIn("scope-summary", prompt.user)
        self.assertIn("[P1]", prompt.user)
        self.assertIn(order.paragraphs[0].text[:60], prompt.user)
        self.assertNotIn("[P4]", prompt.user)
        self.assertNotIn(order.paragraphs[3].text[:60], prompt.user)
        self.assertNotIn("SHOULD-NOT-APPEAR", prompt.user)

    def test_prompt_is_isolated_from_other_work_orders(self) -> None:
        order = self.orders[0]
        other = self.orders[1]
        step = self.steps["scope"]
        prompt = build_agent_prompt(
            plan=self.plan,
            step=step,
            agent=self.agents[step.role],
            work_order=order,
            upstream_handoffs={},
            attention_budget_tokens=self.agents[step.role].attention_budget_tokens,
        )
        self.assertNotIn(other.work_id, prompt.user)
        self.assertNotIn(other.question, prompt.user)

    def test_reconciler_does_not_receive_raw_paragraphs(self) -> None:
        order = self.orders[0]
        step = self.steps["reconcile"]
        upstream = {}
        for dep in step.depends_on:
            upstream[dep] = StepOutput(
                summary=f"{dep} summary",
                evidence=[EvidenceItem(claim="c", quote="q", source="P1")],
                confidence=0.5,
                open_questions=[],
                answer=None,
                blocked_reason=None,
            )
        prompt = build_agent_prompt(
            plan=self.plan,
            step=step,
            agent=self.agents[step.role],
            work_order=order,
            upstream_handoffs=upstream,
            attention_budget_tokens=self.agents[step.role].attention_budget_tokens,
        )
        self.assertNotIn(order.paragraphs[0].text[:60], prompt.user)
        self.assertIn("evidence_1 summary", prompt.user)
        self.assertIn("evidence_4 summary", prompt.user)

    def test_estimate_is_positive(self) -> None:
        self.assertGreater(estimate_prompt_tokens("system", "user"), 16)


class ValidationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.plan = load_plan(ROOT / "plans" / "hotpotqa_org_v1.json")
        self.steps = {step.id: step for step in self.plan.steps}

    def _payload(self, answer: str | None = "yes") -> dict:
        return {
            "summary": "concise",
            "evidence": [{"claim": "c", "quote": "q", "source": "P1"}],
            "confidence": 0.8,
            "open_questions": [],
            "answer": answer,
            "blocked_reason": None,
        }

    def test_valid_json(self) -> None:
        output = parse_step_output(json.dumps(self._payload()), self.steps["final"])
        self.assertEqual(output.answer, "yes")
        self.assertEqual(output.evidence[0].source, "P1")

    def test_fenced_json_is_accepted(self) -> None:
        text = "```json\n" + json.dumps(self._payload()) + "\n```"
        self.assertEqual(extract_json_object(text)["answer"], "yes")

    def test_required_answer_is_enforced(self) -> None:
        with self.assertRaises(ValueError):
            parse_step_output(json.dumps(self._payload(answer=None)), self.steps["final"])

    def test_blocked_output_can_omit_answer(self) -> None:
        data = self._payload(answer=None)
        data["blocked_reason"] = "evidence insufficient"
        output = parse_step_output(json.dumps(data), self.steps["final"])
        self.assertIsNone(output.answer)
        self.assertEqual(output.blocked_reason, "evidence insufficient")

    def test_malformed_evidence_is_rejected(self) -> None:
        data = self._payload()
        data["evidence"] = [{"claim": "c", "quote": "q"}]
        with self.assertRaises(ValueError):
            parse_step_output(json.dumps(data), self.steps["final"])


if __name__ == "__main__":
    unittest.main()
