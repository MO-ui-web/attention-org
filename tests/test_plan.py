from __future__ import annotations

import copy
import json
import tempfile
import unittest
from pathlib import Path

from attention_org.data import load_hotpotqa_items, load_work_orders
from attention_org.models import PlanSpec
from attention_org.plan import PlanError, load_plan, load_policy, validate_plan

ROOT = Path(__file__).resolve().parent.parent


class PlanTests(unittest.TestCase):
    def test_pilot_plan_and_policy_load(self) -> None:
        plan = load_plan(ROOT / "plans" / "hotpotqa_org_v1.json")
        policy = load_policy(ROOT / "plans" / "policy_homeostatic_v1.json")
        self.assertEqual(plan.name, "hotpotqa_org_v1")
        self.assertEqual(len(plan.steps), 8)
        self.assertEqual(len(plan.agents), 8)
        self.assertEqual(policy.controller_mode, "homeostatic")
        self.assertLess(policy.context_pressure_high, policy.context_pressure_hard_high)

    def test_single_agent_plan(self) -> None:
        plan = load_plan(ROOT / "plans" / "single_agent_v1.json")
        self.assertEqual(len(plan.steps), 1)
        self.assertTrue(plan.steps[0].include_all_paragraphs)
        self.assertTrue(plan.steps[0].requires_answer)

    def test_cycle_is_rejected(self) -> None:
        plan = load_plan(ROOT / "plans" / "hotpotqa_org_v1.json")
        broken = copy.deepcopy(plan)
        by_id = {step.id: step for step in broken.steps}
        by_id["evidence_1"].depends_on.append("evidence_2")
        by_id["evidence_2"].depends_on.append("evidence_1")
        with self.assertRaises(PlanError):
            validate_plan(broken)

    def test_pilot_has_eight_items_of_ten_paragraphs(self) -> None:
        items = load_hotpotqa_items(ROOT / "data" / "hotpotqa_pilot_8.json")
        self.assertEqual(len(items), 8)
        self.assertTrue(all(len(item["paragraphs"]) == 10 for item in items))
        orders = load_work_orders(ROOT / "data" / "hotpotqa_pilot_8.json")
        self.assertEqual(len({order.work_id for order in orders}), 8)
        self.assertEqual(sum(order.priority == 10 for order in orders), 4)
        self.assertEqual(sum(order.priority == 1 for order in orders), 4)

    def test_unknown_field_is_rejected(self) -> None:
        raw = json.loads((ROOT / "plans" / "single_agent_v1.json").read_text(encoding="utf-8"))
        raw["surprise"] = 1
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "bad.json"
            path.write_text(json.dumps(raw), encoding="utf-8")
            with self.assertRaises(PlanError):
                load_plan(path)


if __name__ == "__main__":
    unittest.main()
