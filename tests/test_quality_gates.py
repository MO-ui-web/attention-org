from __future__ import annotations

import json
import unittest

from attention_org.models import (
    EvidenceItem,
    Paragraph,
    StepOutput,
    StepSpec,
    WorkOrder,
)
from attention_org.validation import (
    OutputValidationError,
    parse_step_output,
    validate_output_grounding,
)


def _step(**overrides) -> StepSpec:
    defaults = {
        "id": "check",
        "role": "reviewer",
        "depends_on": [],
        "instruction": "Check the record.",
        "paragraph_indices": [0],
        "requires_answer": True,
        "block_on_blocked_reason": True,
        "compression_enabled": True,
    }
    defaults.update(overrides)
    return StepSpec(**defaults)


def _order() -> WorkOrder:
    return WorkOrder(
        work_id="ORD-1",
        question="Check order ORD-1.",
        paragraphs=[
            Paragraph(title="Order record", text="Order total is $167.00. Card expiration is 12/25."),
            Paragraph(title="Payment policy", text="Payment policy. Cards expiring before 12/25 are expired."),
        ],
    )


def _payload(**overrides) -> dict:
    data = {
        "summary": "card is valid",
        "evidence": [
            {
                "claim": "card expires 12/25",
                "quote": "Card expiration is 12/25",
                "source": "P1",
            }
        ],
        "confidence": 0.9,
        "open_questions": [],
        "answer": "pass",
        "blocked_reason": None,
    }
    data.update(overrides)
    return data


class OutputContractTests(unittest.TestCase):
    def test_valid_payload_and_bounded_fields(self) -> None:
        output = parse_step_output(json.dumps(_payload()), _step())
        self.assertEqual(output.answer, "pass")
        self.assertEqual(output.evidence[0].source, "P1")

    def test_extra_key_is_rejected(self) -> None:
        with self.assertRaises(OutputValidationError) as ctx:
            parse_step_output(json.dumps(_payload(extra="x")), _step())
        self.assertEqual(ctx.exception.code, "schema")

    def test_summary_size_limit(self) -> None:
        with self.assertRaises(OutputValidationError) as ctx:
            parse_step_output(json.dumps(_payload(summary="x" * 2001)), _step())
        self.assertEqual(ctx.exception.code, "limits")

    def test_evidence_count_limit(self) -> None:
        evidence = [_payload()["evidence"][0]] * 13
        with self.assertRaises(OutputValidationError) as ctx:
            parse_step_output(json.dumps(_payload(evidence=evidence)), _step())
        self.assertEqual(ctx.exception.code, "limits")

    def test_answer_step_requires_evidence(self) -> None:
        with self.assertRaises(OutputValidationError) as ctx:
            parse_step_output(json.dumps(_payload(evidence=[])), _step())
        self.assertEqual(ctx.exception.code, "evidence_required")

    def test_blocked_output_may_omit_answer_and_evidence(self) -> None:
        output = parse_step_output(
            json.dumps(_payload(answer=None, evidence=[], blocked_reason="record missing")),
            _step(),
        )
        self.assertIsNone(output.answer)
        self.assertEqual(output.blocked_reason, "record missing")

    def test_low_confidence_must_be_explicit(self) -> None:
        with self.assertRaises(OutputValidationError) as ctx:
            parse_step_output(json.dumps(_payload(confidence=0.3)), _step())
        self.assertEqual(ctx.exception.code, "uncertainty")
        output = parse_step_output(
            json.dumps(_payload(confidence=0.3, open_questions=["need card record"])),
            _step(),
        )
        self.assertEqual(output.confidence, 0.3)

    def test_missing_quote_is_rejected(self) -> None:
        data = _payload()
        data["evidence"][0]["quote"] = ""
        with self.assertRaises(OutputValidationError):
            parse_step_output(json.dumps(data), _step())


class GroundingTests(unittest.TestCase):
    def _output(self, **overrides) -> StepOutput:
        data = _payload()
        data.update(overrides)
        return StepOutput(
            summary=data["summary"],
            evidence=[EvidenceItem(**item) for item in data["evidence"]],
            confidence=data["confidence"],
            open_questions=data["open_questions"],
            answer=data["answer"],
            blocked_reason=data["blocked_reason"],
        )

    def test_quote_must_be_in_visible_paragraph(self) -> None:
        step = _step()
        output = self._output()
        checked = validate_output_grounding(
            output, step=step, work_order=_order(), upstream_handoffs={}
        )
        self.assertEqual(checked, 1)
        bad = self._output(
            evidence=[
                {
                    "claim": "fabricated",
                    "quote": "not in the order record",
                    "source": "P1",
                }
            ]
        )
        with self.assertRaises(OutputValidationError) as ctx:
            validate_output_grounding(
                bad, step=step, work_order=_order(), upstream_handoffs={}
            )
        self.assertEqual(ctx.exception.code, "grounding")

    def test_unseen_paragraph_is_rejected(self) -> None:
        step = _step(paragraph_indices=[1])
        output = self._output()  # cites P1, which is not visible to this step
        with self.assertRaises(OutputValidationError) as ctx:
            validate_output_grounding(
                output, step=step, work_order=_order(), upstream_handoffs={}
            )
        self.assertEqual(ctx.exception.code, "grounding")

    def test_upstream_evidence_can_support_a_downstream_citation(self) -> None:
        step = _step(
            id="supervisor",
            depends_on=["payment"],
            paragraph_indices=[],
            upstream_fields=["evidence"],
        )
        upstream = {
            "payment": StepOutput(
                summary="card valid",
                evidence=[
                    EvidenceItem(
                        claim="card expires 12/25",
                        quote="Card expiration is 12/25",
                        source="P1",
                    )
                ],
                confidence=0.9,
                open_questions=[],
                answer="pass",
                blocked_reason=None,
            )
        }
        output = self._output()
        self.assertEqual(
            validate_output_grounding(
                output,
                step=step,
                work_order=_order(),
                upstream_handoffs=upstream,
            ),
            1,
        )

    def test_upstream_step_id_citation_is_supported(self) -> None:
        step = _step(
            id="note",
            depends_on=["supervisor"],
            paragraph_indices=[],
            upstream_fields=["summary", "answer"],
            answer_must_be_supported=False,
        )
        upstream = {
            "supervisor": StepOutput(
                summary="payment passes; recommend approve",
                evidence=[],
                confidence=0.8,
                open_questions=[],
                answer="approve",
                blocked_reason=None,
            )
        }
        output = self._output(
            evidence=[
                {
                    "claim": "supervisor recommends approve",
                    "quote": "recommend approve",
                    "source": "supervisor",
                }
            ],
            answer="approve",
        )
        self.assertEqual(
            validate_output_grounding(
                output,
                step=step,
                work_order=_order(),
                upstream_handoffs=upstream,
                effective_upstream_fields=["summary", "answer", "evidence"],
            ),
            1,
        )

    def test_answer_must_be_supported_by_upstream(self) -> None:
        step = _step(
            id="release",
            depends_on=["supervisor"],
            paragraph_indices=[],
            upstream_fields=["summary", "evidence", "answer"],
            answer_must_be_supported=True,
        )
        upstream = {
            "supervisor": StepOutput(
                summary="recommend reject",
                evidence=[
                    EvidenceItem(
                        claim="card expired",
                        quote="Card expiration is 12/25",
                        source="P1",
                    )
                ],
                confidence=0.9,
                open_questions=[],
                answer="reject",
                blocked_reason=None,
            )
        }
        good = self._output(
            evidence=[
                {
                    "claim": "card expired",
                    "quote": "Card expiration is 12/25",
                    "source": "P1",
                }
            ],
            answer="reject",
        )
        validate_output_grounding(
            good,
            step=step,
            work_order=_order(),
            upstream_handoffs=upstream,
        )
        bad = self._output(
            evidence=[
                {
                    "claim": "card expired",
                    "quote": "Card expiration is 12/25",
                    "source": "P1",
                }
            ],
            answer="approve",
        )
        with self.assertRaises(OutputValidationError) as ctx:
            validate_output_grounding(
                bad,
                step=step,
                work_order=_order(),
                upstream_handoffs=upstream,
            )
        self.assertEqual(ctx.exception.code, "answer_provenance")

    def test_rendered_handoff_lines_can_be_quoted_verbatim(self) -> None:
        step = _step(
            id="supervisor",
            depends_on=["payment_check"],
            paragraph_indices=[],
            upstream_fields=["summary", "evidence", "confidence", "answer"],
        )
        upstream = {
            "payment_check": StepOutput(
                summary="card valid",
                evidence=[],
                confidence=0.9,
                open_questions=[],
                answer="pass",
                blocked_reason=None,
            )
        }
        output = self._output(
            evidence=[
                {
                    "claim": "payment reviewer returned pass",
                    "quote": "answer: pass",
                    "source": "payment_check",
                }
            ],
            answer="approve",
        )
        self.assertEqual(
            validate_output_grounding(
                output,
                step=step,
                work_order=_order(),
                upstream_handoffs=upstream,
            ),
            1,
        )

    def test_upstream_reference_must_include_the_right_answer(self) -> None:
        step = _step(
            id="supervisor",
            depends_on=["payment_check"],
            paragraph_indices=[],
            upstream_fields=["summary", "answer"],
        )
        upstream = {
            "payment_check": StepOutput(
                summary="card valid",
                evidence=[],
                confidence=0.9,
                open_questions=[],
                answer="pass",
                blocked_reason=None,
            )
        }
        good = self._output(
            evidence=[
                {
                    "claim": "payment reviewer returned pass",
                    "quote": "payment answer: pass (confidence 0.99)",
                    "source": "payment",
                }
            ],
            answer="approve",
        )
        validate_output_grounding(
            good,
            step=step,
            work_order=_order(),
            upstream_handoffs=upstream,
        )
        bad = self._output(
            evidence=[
                {
                    "claim": "payment reviewer returned fail",
                    "quote": "payment answer: fail (confidence 0.99)",
                    "source": "payment",
                }
            ],
            answer="approve",
        )
        with self.assertRaises(OutputValidationError) as ctx:
            validate_output_grounding(
                bad,
                step=step,
                work_order=_order(),
                upstream_handoffs=upstream,
            )
        self.assertEqual(ctx.exception.code, "grounding")

    def test_final_evidence_must_be_subset_of_upstream(self) -> None:
        step = _step(
            id="release",
            depends_on=["supervisor"],
            paragraph_indices=[],
            upstream_fields=["summary", "evidence", "confidence", "answer"],
            answer_must_be_supported=True,
        )
        upstream = {
            "supervisor": StepOutput(
                summary="recommend reject",
                evidence=[
                    EvidenceItem(
                        claim="card expired",
                        quote="Card expiration is 12/25",
                        source="P1",
                    ),
                    EvidenceItem(
                        claim="expired cards rejected",
                        quote="Cards expiring before 12/25 are expired.",
                        source="P2",
                    ),
                ],
                confidence=0.9,
                open_questions=[],
                answer="reject",
                blocked_reason=None,
            )
        }
        extra = self._output(
            evidence=[
                {
                    "claim": "card expired",
                    "quote": "Card expiration is 12/25",
                    "source": "P1",
                },
                {
                    "claim": "new fact from policy",
                    "quote": "Payment policy.",
                    "source": "P2",
                },
            ],
            answer="reject",
        )
        with self.assertRaises(OutputValidationError) as ctx:
            validate_output_grounding(
                extra,
                step=step,
                work_order=_order(),
                upstream_handoffs=upstream,
            )
        self.assertEqual(ctx.exception.code, "evidence_provenance")

    def test_answer_token_must_be_allowed(self) -> None:
        step = _step(allowed_answers=["approve", "reject"])
        with self.assertRaises(OutputValidationError) as ctx:
            parse_step_output(json.dumps(_payload(answer="The order should pass")), step)
        self.assertEqual(ctx.exception.code, "answer_token")
        # Allowed tokens are case-insensitive but the answer is still a single token.
        parsed = parse_step_output(json.dumps(_payload(answer="APPROVE")), step)
        self.assertEqual(parsed.answer, "APPROVE")


if __name__ == "__main__":
    unittest.main()
