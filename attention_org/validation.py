"""LLM output parsing, schema limits, and deterministic evidence grounding.

The model output is untrusted input. Two gates run before a step is accepted:

1. ``parse_step_output`` enforces the output contract: exact keys, field limits,
   required answer/evidence, and explicit uncertainty at low confidence.
2. ``validate_output_grounding`` checks every evidence item against the raw
   paragraphs or direct upstream handoffs that were actually available to the
   step, and (for steps that opt in) checks that a final answer is supported by
   the upstream handoff.

Validation errors are surfaced to the Workflow, which gives the step one
bounded repair opportunity and feeds the failure into the quality guard.
"""

from __future__ import annotations

import json
import math
import re
import unicodedata
from typing import Any

from .models import EvidenceItem, StepOutput, StepSpec, WorkOrder

# Output contract limits. These are intentionally generous relative to the
# frozen HotpotQA workload but bound prompt, repair, and artifact growth.
MAX_SUMMARY_CHARS = 2_000
MAX_EVIDENCE_ITEMS = 12
MAX_CLAIM_CHARS = 600
MAX_QUOTE_CHARS = 1_000
MAX_SOURCE_CHARS = 200
MAX_OPEN_QUESTIONS = 12
MAX_OPEN_QUESTION_CHARS = 300
MAX_ANSWER_CHARS = 300
MAX_BLOCKED_REASON_CHARS = 600
LOW_CONFIDENCE_THRESHOLD = 0.5

_ALLOWED_OUTPUT_KEYS = frozenset(
    {"summary", "evidence", "confidence", "open_questions", "answer", "blocked_reason"}
)


class OutputValidationError(ValueError):
    """A contract or grounding failure that can be repaired by the same step."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        super().__init__(f"[{code}] {message}")


def extract_json_object(text: str) -> dict[str, Any]:
    stripped = text.strip()
    if not stripped:
        raise OutputValidationError("schema", "empty response")
    candidates = [stripped]
    if stripped.startswith("```"):
        lines = stripped.splitlines()
        if lines and lines[0].startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip().startswith("```"):
            lines = lines[:-1]
        candidates.append("\n".join(lines).strip())
    for candidate in candidates:
        try:
            value = json.loads(candidate)
            if isinstance(value, dict):
                return value
        except json.JSONDecodeError:
            pass
    decoder = json.JSONDecoder()
    for index, char in enumerate(stripped):
        if char != "{":
            continue
        try:
            value, _end = decoder.raw_decode(stripped[index:])
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict):
            return value
    raise OutputValidationError(
        "schema", "response does not contain a valid JSON object"
    )


def _required_string(obj: dict[str, Any], key: str, max_chars: int) -> str:
    value = obj.get(key)
    if not isinstance(value, str) or not value.strip():
        raise OutputValidationError("schema", f"{key} must be a non-empty string")
    value = value.strip()
    if len(value) > max_chars:
        raise OutputValidationError(
            "limits", f"{key} exceeds {max_chars} characters"
        )
    return value


def _optional_string(
    obj: dict[str, Any], key: str, max_chars: int
) -> str | None:
    value = obj.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise OutputValidationError("schema", f"{key} must be a string or null")
    value = value.strip()
    if not value:
        return None
    if len(value) > max_chars:
        raise OutputValidationError(
            "limits", f"{key} exceeds {max_chars} characters"
        )
    return value


def parse_step_output(text: str, step: StepSpec) -> StepOutput:
    obj = extract_json_object(text)
    unknown = sorted(set(obj) - _ALLOWED_OUTPUT_KEYS)
    if unknown:
        raise OutputValidationError(
            "schema", f"unexpected field(s): {', '.join(unknown)}"
        )
    summary = _required_string(obj, "summary", MAX_SUMMARY_CHARS)

    raw_evidence = obj.get("evidence")
    if not isinstance(raw_evidence, list):
        raise OutputValidationError("schema", "evidence must be an array")
    if len(raw_evidence) > MAX_EVIDENCE_ITEMS:
        raise OutputValidationError(
            "limits", f"evidence exceeds {MAX_EVIDENCE_ITEMS} items"
        )
    evidence: list[EvidenceItem] = []
    for index, item in enumerate(raw_evidence):
        if not isinstance(item, dict):
            raise OutputValidationError("schema", f"evidence[{index}] must be an object")
        claim = item.get("claim")
        quote = item.get("quote")
        source = item.get("source")
        if not isinstance(claim, str) or not claim.strip():
            raise OutputValidationError(
                "schema", f"evidence[{index}].claim must be a non-empty string"
            )
        if not isinstance(quote, str) or not quote.strip():
            raise OutputValidationError(
                "schema", f"evidence[{index}].quote must be a non-empty string"
            )
        if not isinstance(source, str) or not source.strip():
            raise OutputValidationError(
                "schema", f"evidence[{index}].source must be a non-empty string"
            )
        claim = claim.strip()
        quote = quote.strip()
        source = source.strip()
        for name, value, limit in (
            ("claim", claim, MAX_CLAIM_CHARS),
            ("quote", quote, MAX_QUOTE_CHARS),
            ("source", source, MAX_SOURCE_CHARS),
        ):
            if len(value) > limit:
                raise OutputValidationError(
                    "limits",
                    f"evidence[{index}].{name} exceeds {limit} characters",
                )
        evidence.append(EvidenceItem(claim=claim, quote=quote, source=source))

    confidence = obj.get("confidence")
    if isinstance(confidence, bool) or not isinstance(confidence, (int, float)):
        raise OutputValidationError(
            "schema", "confidence must be a number between 0 and 1"
        )
    confidence = float(confidence)
    if not math.isfinite(confidence) or not 0.0 <= confidence <= 1.0:
        raise OutputValidationError(
            "schema", "confidence must be between 0 and 1"
        )

    raw_open = obj.get("open_questions", [])
    if not isinstance(raw_open, list) or not all(isinstance(q, str) for q in raw_open):
        raise OutputValidationError(
            "schema", "open_questions must be an array of strings"
        )
    if len(raw_open) > MAX_OPEN_QUESTIONS:
        raise OutputValidationError(
            "limits", f"open_questions exceeds {MAX_OPEN_QUESTIONS} items"
        )
    open_questions = [q.strip() for q in raw_open if q.strip()]
    for question in open_questions:
        if len(question) > MAX_OPEN_QUESTION_CHARS:
            raise OutputValidationError(
                "limits",
                f"an open_questions item exceeds {MAX_OPEN_QUESTION_CHARS} characters",
            )

    answer = _optional_string(obj, "answer", MAX_ANSWER_CHARS)
    blocked_reason = _optional_string(
        obj, "blocked_reason", MAX_BLOCKED_REASON_CHARS
    )
    if step.requires_answer and not blocked_reason and not answer:
        raise OutputValidationError(
            "schema",
            "this step requires a non-empty answer unless blocked_reason is set",
        )
    if step.requires_answer and not blocked_reason and not evidence:
        raise OutputValidationError(
            "evidence_required",
            "this step requires at least one evidence item unless blocked_reason is set",
        )
    if step.allowed_answers and answer is not None and not blocked_reason:
        allowed = {value.casefold() for value in step.allowed_answers}
        if answer.casefold() not in allowed:
            raise OutputValidationError(
                "answer_token",
                f"answer {answer!r} is not one of the allowed exact tokens: "
                + ", ".join(repr(value) for value in step.allowed_answers),
            )
    if confidence < LOW_CONFIDENCE_THRESHOLD and not open_questions and not blocked_reason:
        raise OutputValidationError(
            "uncertainty",
            "low confidence requires explicit open_questions or blocked_reason",
        )

    return StepOutput(
        summary=summary,
        evidence=evidence,
        confidence=confidence,
        open_questions=open_questions,
        answer=answer,
        blocked_reason=blocked_reason,
    )


# ---------------------------------------------------------------------------
# Deterministic evidence grounding
# ---------------------------------------------------------------------------

_P_LABEL_RE = re.compile(r"^P(\d+)\b", re.IGNORECASE)
_QUOTE_EDGE_CHARS = " \t\r\n.,;:!?\"'`()[]{}"


def _normalize_for_match(text: str) -> str:
    value = unicodedata.normalize("NFKC", text)
    value = (
        value.replace("\u2018", "'")
        .replace("\u2019", "'")
        .replace("\u201c", '"')
        .replace("\u201d", '"')
        .replace("\u2013", "-")
        .replace("\u2014", "-")
    )
    value = value.lower()
    return re.sub(r"\s+", " ", value).strip()


def _normalize_quote(text: str) -> str:
    return _normalize_for_match(text).strip(_QUOTE_EDGE_CHARS)


def _source_identity(source: str, paragraphs: list) -> tuple[str, object]:
    """Collapse P-label/title spellings to a paragraph identity; else step id."""

    match = _P_LABEL_RE.match(source.strip())
    if match:
        index = int(match.group(1)) - 1
        if 0 <= index < len(paragraphs):
            return ("paragraph", index)
    normalized = _normalize_for_match(source)
    for index, paragraph in enumerate(paragraphs):
        if normalized == _normalize_for_match(paragraph.title):
            return ("paragraph", index)
    return ("step", normalized)


def _validate_evidence_subset(
    output: StepOutput,
    *,
    step: StepSpec,
    work_order: WorkOrder,
    upstream_handoffs: dict[str, StepOutput],
) -> None:
    """Final writer must not introduce evidence outside the upstream handoff."""

    upstream_items: list[tuple[tuple[str, object], str]] = []
    for dep_id in step.depends_on:
        dep = upstream_handoffs.get(dep_id)
        if dep is None:
            continue
        for item in dep.evidence:
            upstream_items.append(
                (
                    _source_identity(item.source, work_order.paragraphs),
                    _normalize_quote(item.quote),
                )
            )
    for index, item in enumerate(output.evidence):
        identity = _source_identity(item.source, work_order.paragraphs)
        quote = _normalize_quote(item.quote)
        if not any(
            identity == upstream_identity and quote and quote in upstream_quote
            for upstream_identity, upstream_quote in upstream_items
        ):
            raise OutputValidationError(
                "evidence_provenance",
                f"evidence[{index}] is not present in the direct upstream evidence; "
                "a writer step may only preserve upstream evidence, not add new claims",
            )


def _dep_id_aliases(dep_id: str) -> set[str]:
    """Accept common reviewer references such as 'payment' for 'payment_check'."""

    normalized = _normalize_for_match(dep_id)
    aliases = {normalized}
    for suffix in ("_check", "_review", "_reviewer", "_verifier", "_agent"):
        if normalized.endswith(suffix) and len(normalized) > len(suffix):
            aliases.add(normalized[: -len(suffix)])
    match = re.match(r"^(.*)_\d+$", normalized)
    if match and match.group(1):
        aliases.add(match.group(1))
    return aliases


def _normalize_source_label(source: str) -> str:
    normalized = _normalize_for_match(source.strip())
    for prefix in ("step:", "step "):
        if normalized.startswith(prefix):
            normalized = normalized[len(prefix) :].strip()
    return normalized


def _preserves_upstream_answer(upstream_answer: str | None, quote: str) -> bool:
    """Upstream step citations may be references that include the answer value.

    Raw paragraphs require verbatim quotes. A direct-upstream reference such as
    ``payment_check answer: pass`` is accepted when it contains that step's
    exact answer token (words boundary, underscore treated as space). This
    matches natural reviewer-to-supervisor citations while still failing a
    citation of the wrong decision. The downstream step's deterministic
    postcondition remains the authoritative decision check.
    """

    if not upstream_answer:
        return False
    answer = _normalize_for_match(upstream_answer).replace("_", " ")
    haystack = _normalize_for_match(quote).replace("_", " ")
    if not answer or not haystack:
        return False
    return re.search(
        r"(?<![a-z0-9])" + re.escape(answer) + r"(?![a-z0-9])", haystack
    ) is not None


def _render_upstream_for_grounding(
    output: StepOutput, fields: list[str]
) -> str:
    """Render visible fields close to the prompt's handoff format.

    Models commonly quote a rendered line such as ``answer: pass`` or
    ``confidence: 0.950`` when citing an upstream step. Matching against the
    same labels keeps verbatim-quote validation aligned with what was shown.
    """

    parts: list[str] = []
    for field in fields:
        if field == "summary":
            parts.append(f"summary: {output.summary}")
        elif field == "evidence":
            parts.append("evidence:")
            if not output.evidence:
                parts.append("  (empty)")
            for item in output.evidence:
                parts.append(
                    f"  - claim: {item.claim} | quote: {item.quote} | source: {item.source}"
                )
        elif field == "confidence":
            parts.append(f"confidence: {output.confidence:.3f}")
        elif field == "open_questions":
            parts.append("open_questions:")
            if not output.open_questions:
                parts.append("  (none)")
            for question in output.open_questions:
                parts.append(f"  - {question}")
        elif field == "answer":
            parts.append(
                f"answer: {output.answer if output.answer is not None else '(null)'}"
            )
        elif field == "blocked_reason":
            parts.append(
                f"blocked_reason: {output.blocked_reason if output.blocked_reason else '(null)'}"
            )
    return "\n".join(parts)


def _effective_fields(
    step: StepSpec, effective_upstream_fields: list[str] | None
) -> list[str]:
    if effective_upstream_fields is not None:
        return list(effective_upstream_fields)
    return list(step.upstream_fields)


def validate_output_grounding(
    output: StepOutput,
    *,
    step: StepSpec,
    work_order: WorkOrder,
    upstream_handoffs: dict[str, StepOutput],
    effective_upstream_fields: list[str] | None = None,
) -> int:
    """Verify every evidence quote against the sources the step could see.

    Returns the number of evidence items checked. Raises
    ``OutputValidationError(code="grounding")`` on the first unsupported item.

    Allowed sources:
    - paragraph labels (``P1`` / ``P1 (title)``) or titles that the step sees
      directly, or that appeared in evidence of a visible direct dependency;
    - the ID of a direct dependency, with a quote present in its visible fields.

    A quote must appear (after case/whitespace/quote normalization) in the
    cited source. For steps declaring ``answer_must_be_supported`` the answer
    must appear in an upstream answer or upstream evidence quote.
    """

    fields = _effective_fields(step, effective_upstream_fields)
    paragraphs = work_order.paragraphs

    # index -> searchable text made visible by the step's own paragraph scope.
    allowed_paragraphs: dict[int, str] = {}
    if step.include_all_paragraphs:
        for index, paragraph in enumerate(paragraphs):
            allowed_paragraphs[index] = paragraph.text
    elif step.paragraph_indices:
        for index in step.paragraph_indices:
            if 0 <= index < len(paragraphs):
                allowed_paragraphs[index] = paragraphs[index].text
    elif step.include_paragraph_titles:
        for index, paragraph in enumerate(paragraphs):
            allowed_paragraphs[index] = paragraph.title

    # Evidence from a direct dependency is allowed to cite the paragraphs it
    # already grounded, or preserve an upstream evidence item's own source label
    # (including a transitive source such as "payment_check"). Only the visible
    # evidence field is inspected.
    upstream_evidence_quotes: dict[str, list[str]] = {}
    upstream_evidence_visible = "evidence" in fields
    if upstream_evidence_visible:
        for dep_id in step.depends_on:
            dep = upstream_handoffs.get(dep_id)
            if dep is None:
                continue
            for item in dep.evidence:
                source = item.source.strip()
                quote_norm = _normalize_quote(item.quote)
                if quote_norm:
                    upstream_evidence_quotes.setdefault(
                        _normalize_for_match(source), []
                    ).append(quote_norm)
                match = _P_LABEL_RE.match(source)
                if match:
                    index = int(match.group(1)) - 1
                    if 0 <= index < len(paragraphs):
                        allowed_paragraphs[index] = paragraphs[index].text
                    continue
                for index, paragraph in enumerate(paragraphs):
                    if _normalize_for_match(source) == _normalize_for_match(
                        paragraph.title
                    ):
                        allowed_paragraphs[index] = paragraph.text
                        break

    # Title aliases for allowed paragraphs (unique and duplicate titles).
    title_aliases: dict[str, list[int]] = {}
    for index in allowed_paragraphs:
        alias = _normalize_for_match(paragraphs[index].title)
        title_aliases.setdefault(alias, []).append(index)

    upstream_texts: dict[str, str] = {}
    for dep_id in step.depends_on:
        dep = upstream_handoffs.get(dep_id)
        if dep is not None:
            upstream_texts[dep_id] = _render_upstream_for_grounding(dep, fields)

    for item_index, item in enumerate(output.evidence):
        source = item.source.strip()
        quote = _normalize_quote(item.quote)
        if not quote:
            raise OutputValidationError(
                "grounding", f"evidence[{item_index}].quote is empty after normalization"
            )

        paragraph_indices: list[int] = []
        match = _P_LABEL_RE.match(source)
        if match:
            paragraph_indices = [int(match.group(1)) - 1]
            if paragraph_indices[0] not in allowed_paragraphs:
                raise OutputValidationError(
                    "grounding",
                    f"evidence[{item_index}] cites {source!r}, which is not visible "
                    "to this step and not supported by visible upstream evidence",
                )
        else:
            normalized_source = _normalize_for_match(source)
            if normalized_source in title_aliases:
                paragraph_indices = title_aliases[normalized_source]
            else:
                matched_direct_dep = False
                normalized_label = _normalize_source_label(source)
                for dep_id, dep_text in upstream_texts.items():
                    if normalized_label in _dep_id_aliases(dep_id):
                        matched_direct_dep = True
                        dep = upstream_handoffs.get(dep_id)
                        dep_answer = dep.answer if dep else None
                        if quote in _normalize_for_match(dep_text):
                            break
                        if _preserves_upstream_answer(dep_answer, item.quote):
                            break
                        raise OutputValidationError(
                            "grounding",
                            f"evidence[{item_index}] quotes {dep_id!r} but the quote "
                            "is neither present in that handoff nor a reference that "
                            f"contains its answer {dep_answer!r}",
                        )
                if matched_direct_dep:
                    continue
                if normalized_source in upstream_evidence_quotes:
                    if any(
                        quote in upstream_quote
                        for upstream_quote in upstream_evidence_quotes[normalized_source]
                    ):
                        continue
                    raise OutputValidationError(
                        "grounding",
                        f"evidence[{item_index}] cites upstream evidence source {source!r} "
                        "but the quote is not present in that upstream evidence",
                    )
                raise OutputValidationError(
                    "grounding",
                    f"evidence[{item_index}] cites unknown source {source!r}; "
                    "use a visible paragraph label/title, a direct upstream step id, "
                    "or an evidence source preserved from a direct upstream handoff",
                )
                continue

        grounded = False
        for paragraph_index in paragraph_indices:
            if paragraph_index < 0 or paragraph_index >= len(paragraphs):
                continue
            if paragraph_index not in allowed_paragraphs:
                continue
            target = allowed_paragraphs[paragraph_index]
            if quote in _normalize_quote(target):
                grounded = True
                break
        if not grounded:
            raise OutputValidationError(
                "grounding",
                f"evidence[{item_index}] quote was not found verbatim in the cited "
                f"source {source!r}",
            )

    if (
        step.answer_must_be_supported
        and output.evidence
        and not output.blocked_reason
    ):
        _validate_evidence_subset(
            output,
            step=step,
            work_order=work_order,
            upstream_handoffs=upstream_handoffs,
        )

    if step.answer_must_be_supported and output.answer and not output.blocked_reason:
        answer = _normalize_quote(output.answer)
        support_parts: list[str] = []
        for dep_id in step.depends_on:
            dep = upstream_handoffs.get(dep_id)
            if dep is None:
                continue
            if "answer" in fields and dep.answer:
                support_parts.append(dep.answer)
            if "evidence" in fields:
                for item in dep.evidence:
                    support_parts.append(item.quote)
        support = " ".join(support_parts)
        if not answer or answer not in _normalize_quote(support):
            raise OutputValidationError(
                "answer_provenance",
                "answer is not supported by any direct upstream answer or evidence quote",
            )

    return len(output.evidence)
