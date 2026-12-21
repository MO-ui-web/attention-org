from __future__ import annotations

import json
import unittest
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path

from attention_org.data import load_background_campaign
from attention_org.models import StepOutput, WorkOrder
from attention_org.plan import load_plan
from attention_org.rules import (
    POSTCONDITIONS,
    SUPPORTED_POSTCONDITIONS,
    background_adjudication_expected,
    background_employment_expected,
    background_federal_expected,
    background_motor_expected,
    background_ssn_expected,
    background_state_expected,
    background_tier_expected,
    validate_postcondition,
)
from attention_org.validation import OutputValidationError, parse_step_output

ROOT = Path(__file__).resolve().parent.parent
DATA_PATH = ROOT / "data" / "background_check_campaign_8.json"
PLAN_PATH = ROOT / "plans" / "background_check_org_v3.json"

# Expected tokens transcribed from the campaign's visible record paragraphs.
# These are intentionally independent of the parsing code under test.
GOLD_RECORDS: dict[str, dict[str, str]] = {
    "CAND-1001": {
        "tier": "standard",
        "ssn_trace": "valid",
        "federal_criminal": "clean",
        "state_criminal": "clean",
        "motor_vehicle": "clear",
        "employment_verification": "verified",
    },
    "CAND-1002": {
        "tier": "full",
        "ssn_trace": "valid",
        "federal_criminal": "clean",
        "state_criminal": "clean",
        "motor_vehicle": "clear",
        "employment_verification": "verified",
    },
    "CAND-1003": {
        "tier": "full",
        "ssn_trace": "valid",
        "federal_criminal": "record",
        "state_criminal": "clean",
        "motor_vehicle": "clear",
        "employment_verification": "verified",
    },
    "CAND-1004": {
        "tier": "full",
        "ssn_trace": "invalid",
        "federal_criminal": "clean",
        "state_criminal": "clean",
        "motor_vehicle": "clear",
        "employment_verification": "verified",
    },
    "CAND-1005": {
        "tier": "full",
        "ssn_trace": "valid",
        "federal_criminal": "clean",
        "state_criminal": "clean",
        "motor_vehicle": "clear",
        "employment_verification": "verified",
    },
    "CAND-1006": {
        "tier": "standard",
        "ssn_trace": "valid",
        "federal_criminal": "clean",
        "state_criminal": "clean",
        "motor_vehicle": "clear",
        "employment_verification": "verified",
    },
    "CAND-1007": {
        "tier": "full",
        "ssn_trace": "valid",
        "federal_criminal": "clean",
        "state_criminal": "clean",
        "motor_vehicle": "clear",
        "employment_verification": "verified",
    },
    "CAND-1008": {
        "tier": "full",
        "ssn_trace": "valid",
        "federal_criminal": "clean",
        "state_criminal": "clean",
        "motor_vehicle": "clear",
        "employment_verification": "unverified",
    },
}

# Gold final answers from the campaign's hidden candidate table. 1006 and 1007
# never reach adjudication because consent is declined/times out.
GOLD_FINAL_ANSWERS: dict[str, str | None] = {
    "CAND-1001": "eligible",
    "CAND-1002": "eligible",
    "CAND-1003": "not_eligible",
    "CAND-1004": "not_eligible",
    "CAND-1005": "eligible",
    "CAND-1006": None,
    "CAND-1007": None,
    "CAND-1008": "not_eligible",
}

# postcondition -> (step id, expected helper, gold record key, allowed tokens)
DIRECT_POSTCONDITIONS: dict[
    str,
    tuple[str, Callable[[WorkOrder], str], str, tuple[str, ...]],
] = {
    "background_tier": (
        "intake",
        background_tier_expected,
        "tier",
        ("standard", "full"),
    ),
    "background_ssn": (
        "ssn_trace",
        background_ssn_expected,
        "ssn_trace",
        ("valid", "invalid"),
    ),
    "background_federal": (
        "federal_criminal",
        background_federal_expected,
        "federal_criminal",
        ("clean", "record"),
    ),
    "background_state": (
        "state_criminal",
        background_state_expected,
        "state_criminal",
        ("clean", "record"),
    ),
    "background_motor": (
        "motor_vehicle",
        background_motor_expected,
        "motor_vehicle",
        ("clear", "incident"),
    ),
    "background_employment": (
        "employment_verification",
        background_employment_expected,
        "employment_verification",
        ("verified", "unverified"),
    ),
}

FULL_UPSTREAM_STEPS = (
    "intake",
    "ssn_trace",
    "federal_criminal",
    "state_criminal",
    "motor_vehicle",
    "employment_verification",
)


def _output(answer: str | None) -> StepOutput:
    return StepOutput(
        summary="decision",
        evidence=[],
        confidence=0.9,
        open_questions=[],
        answer=answer,
        blocked_reason=None,
    )


class BackgroundRuleTests(unittest.TestCase):
    def setUp(self) -> None:
        self.orders, self.campaign = load_background_campaign(DATA_PATH)
        self.by_id = {order.work_id: order for order in self.orders}
        self.labels = self.campaign["labels"]
        self.plan = load_plan(PLAN_PATH)
        self.steps = {step.id: step for step in self.plan.steps}

    def _assert_postcondition_rejected(
        self,
        answer: str | None,
        step_id: str,
        work_id: str,
        upstream: dict[str, StepOutput] | None = None,
    ) -> OutputValidationError:
        with self.assertRaises(OutputValidationError) as ctx:
            validate_postcondition(
                _output(answer),
                step=self.steps[step_id],
                work_order=self.by_id[work_id],
                upstream_handoffs=upstream or {},
            )
        self.assertEqual(ctx.exception.code, "postcondition")
        return ctx.exception

    def _adjudication_upstream(self, work_id: str) -> dict[str, StepOutput]:
        """Build the direct handoffs a plan run produces for this candidate.

        Mirrors the plan's conditional branches using only visible record
        values: every search needs a valid SSN, and state/motor/employment
        also need a full package. A skipped branch contributes no handoff.
        """

        record = GOLD_RECORDS[work_id]
        upstream = {
            "intake": _output(record["tier"]),
            "ssn_trace": _output(record["ssn_trace"]),
        }
        if record["ssn_trace"] == "valid":
            upstream["federal_criminal"] = _output(record["federal_criminal"])
            if record["tier"] == "full":
                upstream["state_criminal"] = _output(record["state_criminal"])
                upstream["motor_vehicle"] = _output(record["motor_vehicle"])
                upstream["employment_verification"] = _output(
                    record["employment_verification"]
                )
        return upstream

    def _assert_adjudication(
        self, work_id: str, expected: str
    ) -> dict[str, StepOutput]:
        upstream = self._adjudication_upstream(work_id)
        self.assertEqual(background_adjudication_expected(upstream), expected)
        validate_postcondition(
            _output(expected),
            step=self.steps["adjudication"],
            work_order=self.by_id[work_id],
            upstream_handoffs=upstream,
        )
        return upstream

    # ------------------------------------------------------------------
    # Registry and plan wiring
    # ------------------------------------------------------------------

    def test_supported_postconditions_match_registry_and_plan(self) -> None:
        expected = {
            "order_payment",
            "order_inventory",
            "order_risk",
            "order_supervisor_consistency",
            "background_tier",
            "background_ssn",
            "background_federal",
            "background_state",
            "background_motor",
            "background_employment",
            "background_adjudication",
            "oms_inventory",
            "oms_fraud",
            "oms_billing",
            "oms_delivery",
            "oms_resolution",
            "oms_triage",
            "oms_single_resolution",
        }
        self.assertEqual(SUPPORTED_POSTCONDITIONS, frozenset(expected))
        self.assertEqual(SUPPORTED_POSTCONDITIONS, frozenset(POSTCONDITIONS))

        plan_postconditions = {
            "intake": "background_tier",
            "ssn_trace": "background_ssn",
            "federal_criminal": "background_federal",
            "state_criminal": "background_state",
            "motor_vehicle": "background_motor",
            "employment_verification": "background_employment",
            "adjudication": "background_adjudication",
        }
        for step_id, name in plan_postconditions.items():
            self.assertEqual(self.steps[step_id].postcondition, name, step_id)
        for step in self.plan.steps:
            if step.postcondition is not None:
                self.assertIn(step.postcondition, SUPPORTED_POSTCONDITIONS)

    # ------------------------------------------------------------------
    # Direct record postconditions
    # ------------------------------------------------------------------

    def test_direct_postconditions_recompute_gold_for_all_eight_candidates(self) -> None:
        self.assertEqual(len(self.orders), 8)
        self.assertEqual(set(self.by_id), set(GOLD_RECORDS))
        for order in self.orders:
            gold = GOLD_RECORDS[order.work_id]
            for postcondition, (
                step_id,
                expected_fn,
                gold_key,
                _tokens,
            ) in DIRECT_POSTCONDITIONS.items():
                with self.subTest(
                    candidate=order.work_id, postcondition=postcondition
                ):
                    self.assertEqual(expected_fn(order), gold[gold_key])
                    validate_postcondition(
                        _output(gold[gold_key]),
                        step=self.steps[step_id],
                        work_order=order,
                        upstream_handoffs={},
                    )

    def test_direct_postconditions_reject_mismatched_answer_for_each_token_family(
        self,
    ) -> None:
        for order in self.orders:
            gold = GOLD_RECORDS[order.work_id]
            for postcondition, (
                step_id,
                _expected_fn,
                gold_key,
                tokens,
            ) in DIRECT_POSTCONDITIONS.items():
                correct = gold[gold_key]
                wrong = next(token for token in tokens if token != correct)
                with self.subTest(
                    candidate=order.work_id,
                    postcondition=postcondition,
                    wrong=wrong,
                ):
                    error = self._assert_postcondition_rejected(
                        wrong, step_id, order.work_id
                    )
                    self.assertIn(f"expected {correct!r}", str(error))

    def test_direct_postconditions_reject_non_token_answers(self) -> None:
        order = self.by_id["CAND-1002"]
        for postcondition, (step_id, _expected_fn, _gold_key, _tokens) in (
            DIRECT_POSTCONDITIONS.items()
        ):
            with self.subTest(postcondition=postcondition):
                self._assert_postcondition_rejected(
                    "not-a-valid-token", step_id, order.work_id
                )
        # The answer must be the exact token, not a descriptive phrase
        # containing it.
        self._assert_postcondition_rejected(
            "full package", "intake", order.work_id
        )

    def test_direct_postconditions_fail_closed_on_bad_record_values(self) -> None:
        order = self.by_id["CAND-1002"]
        malformed = {
            "background_tier": (0, "Package tier: platinum"),
            "background_ssn": (
                1,
                "SSN trace for Daniel Okafor (SSN ending 7356): unknown",
            ),
            "background_federal": (
                2,
                "Federal criminal search for Daniel Okafor: unknown",
            ),
            "background_state": (
                3,
                "State criminal search for Daniel Okafor in Massachusetts: unknown",
            ),
            "background_motor": (
                4,
                "Motor vehicle search for Daniel Okafor in Massachusetts: unknown",
            ),
            "background_employment": (
                5,
                "Employment verification for Daniel Okafor at Helio Health: unknown",
            ),
        }
        for postcondition, (index, unsupported_line) in malformed.items():
            step_id, _expected_fn, gold_key, _tokens = DIRECT_POSTCONDITIONS[
                postcondition
            ]
            correct = GOLD_RECORDS["CAND-1002"][gold_key]
            for variant, line in (
                ("unsupported token", unsupported_line),
                ("missing decision line", "no decision line here"),
            ):
                paragraphs = list(order.paragraphs)
                paragraphs[index] = replace(paragraphs[index], text=line)
                broken = replace(order, paragraphs=paragraphs)
                with self.subTest(
                    postcondition=postcondition, variant=variant
                ):
                    with self.assertRaises(OutputValidationError) as ctx:
                        validate_postcondition(
                            _output(correct),
                            step=self.steps[step_id],
                            work_order=broken,
                            upstream_handoffs={},
                        )
                    self.assertEqual(ctx.exception.code, "postcondition")

    # ------------------------------------------------------------------
    # Adjudication
    # ------------------------------------------------------------------

    def test_adjudication_recomputes_hidden_gold_for_all_reached_candidates(
        self,
    ) -> None:
        reached = [
            order.work_id
            for order in self.orders
            if self.labels[order.work_id]["reached_adjudication"]
        ]
        self.assertEqual(
            set(reached),
            {
                "CAND-1001",
                "CAND-1002",
                "CAND-1003",
                "CAND-1004",
                "CAND-1005",
                "CAND-1008",
            },
        )
        for work_id in reached:
            gold = self.labels[work_id]["expected_final_answer"]
            with self.subTest(candidate=work_id):
                self.assertEqual(gold, GOLD_FINAL_ANSWERS[work_id])
                self.assertEqual(
                    background_adjudication_expected(
                        self._adjudication_upstream(work_id)
                    ),
                    gold,
                )

        not_reached = [
            order.work_id
            for order in self.orders
            if not self.labels[order.work_id]["reached_adjudication"]
        ]
        self.assertEqual(set(not_reached), {"CAND-1006", "CAND-1007"})
        for work_id in not_reached:
            with self.subTest(candidate=work_id):
                self.assertIsNone(self.labels[work_id]["expected_final_answer"])
                self.assertIsNone(GOLD_FINAL_ANSWERS[work_id])

    def test_adjudication_1001_standard_eligible_without_conditional_searches(
        self,
    ) -> None:
        upstream = self._assert_adjudication("CAND-1001", "eligible")
        self.assertEqual(
            set(upstream),
            {"intake", "ssn_trace", "federal_criminal"},
        )
        self.assertNotIn("state_criminal", upstream)
        self.assertNotIn("motor_vehicle", upstream)
        self.assertNotIn("employment_verification", upstream)

    def test_adjudication_1002_full_eligible(self) -> None:
        upstream = self._assert_adjudication("CAND-1002", "eligible")
        self.assertEqual(set(upstream), set(FULL_UPSTREAM_STEPS))

    def test_adjudication_1003_federal_record_not_eligible(self) -> None:
        upstream = self._assert_adjudication("CAND-1003", "not_eligible")
        self.assertEqual(upstream["federal_criminal"].answer, "record")

    def test_adjudication_1004_invalid_ssn_not_eligible_without_searches(
        self,
    ) -> None:
        upstream = self._assert_adjudication("CAND-1004", "not_eligible")
        self.assertEqual(set(upstream), {"intake", "ssn_trace"})
        self.assertEqual(upstream["ssn_trace"].answer, "invalid")
        for skipped in (
            "federal_criminal",
            "state_criminal",
            "motor_vehicle",
            "employment_verification",
        ):
            self.assertNotIn(skipped, upstream)

    def test_adjudication_1005_full_eligible(self) -> None:
        upstream = self._assert_adjudication("CAND-1005", "eligible")
        self.assertEqual(set(upstream), set(FULL_UPSTREAM_STEPS))

    def test_adjudication_1008_unverified_employment_not_eligible(self) -> None:
        upstream = self._assert_adjudication("CAND-1008", "not_eligible")
        self.assertEqual(
            upstream["employment_verification"].answer, "unverified"
        )

    def test_adjudication_rejects_wrong_answer_for_every_reached_candidate(
        self,
    ) -> None:
        for work_id in (
            "CAND-1001",
            "CAND-1002",
            "CAND-1003",
            "CAND-1004",
            "CAND-1005",
            "CAND-1008",
        ):
            gold = GOLD_FINAL_ANSWERS[work_id]
            wrong = "not_eligible" if gold == "eligible" else "eligible"
            upstream = self._adjudication_upstream(work_id)
            with self.subTest(candidate=work_id, wrong=wrong):
                error = self._assert_postcondition_rejected(
                    wrong, "adjudication", work_id, upstream
                )
                self.assertIn(f"expected {gold!r}", str(error))

    def test_adjudication_rejects_unknown_answer_tokens(self) -> None:
        upstream = self._adjudication_upstream("CAND-1002")
        for answer in ("approved", "eligible?", "maybe"):
            with self.subTest(answer=answer):
                self._assert_postcondition_rejected(
                    answer, "adjudication", "CAND-1002", upstream
                )

    def test_adjudication_rejects_missing_required_upstream_for_full_valid(
        self,
    ) -> None:
        for work_id in ("CAND-1002", "CAND-1003", "CAND-1005", "CAND-1008"):
            base = self._adjudication_upstream(work_id)
            self.assertEqual(set(base), set(FULL_UPSTREAM_STEPS))
            gold = GOLD_FINAL_ANSWERS[work_id]
            for missing_step in FULL_UPSTREAM_STEPS:
                upstream = {
                    key: value
                    for key, value in base.items()
                    if key != missing_step
                }
                with self.subTest(candidate=work_id, missing=missing_step):
                    with self.assertRaises(OutputValidationError) as ctx:
                        background_adjudication_expected(upstream)
                    self.assertEqual(ctx.exception.code, "postcondition")
                    self._assert_postcondition_rejected(
                        gold, "adjudication", work_id, upstream
                    )

    def test_adjudication_rejects_missing_federal_handoff_for_standard(
        self,
    ) -> None:
        upstream = self._adjudication_upstream("CAND-1001")
        self.assertIn("federal_criminal", upstream)
        upstream.pop("federal_criminal")
        with self.assertRaises(OutputValidationError) as ctx:
            background_adjudication_expected(upstream)
        self.assertEqual(ctx.exception.code, "postcondition")
        self._assert_postcondition_rejected(
            "eligible", "adjudication", "CAND-1001", upstream
        )

    def test_adjudication_treats_answerless_required_handoff_as_missing(
        self,
    ) -> None:
        base = self._adjudication_upstream("CAND-1002")
        for step_id in FULL_UPSTREAM_STEPS:
            upstream = dict(base)
            upstream[step_id] = _output(None)
            with self.subTest(step=step_id):
                with self.assertRaises(OutputValidationError) as ctx:
                    background_adjudication_expected(upstream)
                self.assertEqual(ctx.exception.code, "postcondition")

    def test_adjudication_rejects_invalid_upstream_answer_tokens(self) -> None:
        base = self._adjudication_upstream("CAND-1002")
        invalid_tokens = {
            "intake": "gold",
            "ssn_trace": "clean",
            "federal_criminal": "valid",
            "state_criminal": "unverified",
            "motor_vehicle": "record",
            "employment_verification": "clear",
        }
        for step_id, bad_token in invalid_tokens.items():
            upstream = dict(base)
            upstream[step_id] = _output(bad_token)
            with self.subTest(step=step_id, bad_token=bad_token):
                with self.assertRaises(OutputValidationError) as ctx:
                    background_adjudication_expected(upstream)
                self.assertEqual(ctx.exception.code, "postcondition")

    def test_adjudication_requires_intake_and_ssn_even_for_invalid_ssn(self) -> None:
        base = self._adjudication_upstream("CAND-1004")
        self.assertEqual(set(base), {"intake", "ssn_trace"})
        for missing_step in ("intake", "ssn_trace"):
            upstream = {
                key: value for key, value in base.items() if key != missing_step
            }
            with self.subTest(missing=missing_step):
                with self.assertRaises(OutputValidationError) as ctx:
                    background_adjudication_expected(upstream)
                self.assertEqual(ctx.exception.code, "postcondition")
                self._assert_postcondition_rejected(
                    "not_eligible", "adjudication", "CAND-1004", upstream
                )

    # ------------------------------------------------------------------
    # Output contract integration
    # ------------------------------------------------------------------

    def test_parsed_adjudication_output_passes_postcondition(self) -> None:
        upstream = self._adjudication_upstream("CAND-1003")
        raw = json.dumps(
            {
                "summary": (
                    "The federal criminal handoff reports a record, so the "
                    "candidate is not eligible."
                ),
                "evidence": [
                    {
                        "claim": "The federal criminal search handoff returned record.",
                        "quote": "federal_criminal answer: record",
                        "source": "federal_criminal",
                    }
                ],
                "confidence": 0.95,
                "open_questions": [],
                "answer": "not_eligible",
            }
        )
        output = parse_step_output(raw, self.steps["adjudication"])
        validate_postcondition(
            output,
            step=self.steps["adjudication"],
            work_order=self.by_id["CAND-1003"],
            upstream_handoffs=upstream,
        )

    def test_parsed_model_output_rejects_wrong_answer_token(self) -> None:
        raw = json.dumps(
            {
                "summary": "The candidate is eligible.",
                "evidence": [
                    {
                        "claim": "The federal criminal search handoff returned clean.",
                        "quote": "federal_criminal answer: clean",
                        "source": "federal_criminal",
                    }
                ],
                "confidence": 0.95,
                "open_questions": [],
                "answer": "approved",
            }
        )
        with self.assertRaises(OutputValidationError) as ctx:
            parse_step_output(raw, self.steps["adjudication"])
        self.assertEqual(ctx.exception.code, "answer_token")


if __name__ == "__main__":
    unittest.main()
