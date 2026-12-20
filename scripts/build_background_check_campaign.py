"""Build the single background-check evaluation scenario.

The scenario adapts the task shape of Temporal's official Background Check
reference application (``temporalio/background-checks``, Apache-2.0, Go):
- candidate acceptance via a Signal plus a durable timeout;
- SSN trace, then the federal criminal search;
- full tier also runs state criminal, motor vehicle, and employment verification;
- adjudication/report, routed to a human approver for the hiring decision.

This script creates a deterministic 8-candidate campaign with LLM-readable
records and policy text. All candidate records, the policy, the gold labels,
and the human script are synthetic data written for this evaluation. No Go
source code is copied from the reference application, and no real background
check, search, or hiring decision occurs.

Output: attention_org/data/background_check_campaign_8.json
"""

from __future__ import annotations

import json
import re
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "data" / "background_check_campaign_8.json"
SCENARIO = "background_check_campaign_v1"
TITLE = "Background check campaign (8 candidates)"
CAMPAIGN_DATE = "2026-12-20"
CONSENT_TIMEOUT_SECONDS = 8.0
APPROVAL_TIMEOUT_SECONDS = 8.0
FINAL_STEP_ID = "adjudication"
CONSENT_STEP_ID = "consent_packet"

ADAPTED_FROM = {
    "repo": "https://github.com/temporalio/background-checks",
    "name": "Background Check reference application",
    "license": "Apache-2.0",
    "workflow": (
        "Candidate acceptance (Signal + durable timeout) -> SSN trace -> federal criminal -> "
        "state criminal / motor vehicle / employment verification (full tier) -> "
        "adjudication/report"
    ),
    "synthetic": True,
    "note": (
        "Workflow structure adapted from Temporal's official Background Check reference "
        "application; campaign records, policy text, gold labels and human script are original "
        "synthetic data. No Go source code is copied."
    ),
}

# Exact policy text carried by P7 of every candidate. It intentionally avoids
# the hidden-label vocabulary and says "expires" rather than "timeout".
BACKGROUND_CHECK_POLICY = (
    "Background check policy. Candidate consent is required before any search runs; a candidate who "
    "declines or does not respond is not processed further. A valid SSN is required for searches: if "
    "the SSN trace is invalid, no searches run and the candidate is not eligible. The standard package "
    "runs the federal criminal search; the full package also runs the state criminal search, the motor "
    "vehicle search, and employment verification. A candidate is eligible only when the SSN is valid, "
    "the federal record is clean, and — for full packages — the state record is clean, the motor vehicle "
    "record is clear, and employment is verified. Any record, incident, unverified employment, or "
    "invalid SSN makes the candidate not eligible. Return exactly eligible or not_eligible for the "
    "adjudication. Every recommendation is routed to a hiring manager for human approval; an unanswered "
    "approval expires and is never auto-approved."
)

# Deterministic policy summary and human script. This is campaign metadata, not
# prompt paragraph text.
RULES = {
    "consent": (
        "consent is required before any search runs; approved consent continues, while a declined "
        "or unanswered consent is not processed further (no searches, no adjudication)"
    ),
    "packages": {
        "standard": "federal criminal search only",
        "full": (
            "federal criminal search + state criminal search + motor vehicle search + "
            "employment verification"
        ),
    },
    "search_order": (
        "SSN trace -> federal criminal -> state criminal / motor vehicle / employment verification "
        "(full tier only) -> adjudication"
    ),
    "ssn": (
        "an invalid SSN trace short-circuits all searches and makes the adjudication recommendation "
        "not_eligible"
    ),
    "eligibility": (
        "eligible iff the SSN is valid AND the federal record is clean AND (for full packages) the "
        "state record is clean AND the motor vehicle record is clear AND employment is verified; "
        "otherwise not_eligible"
    ),
    "human_approval": (
        "every adjudication recommendation is routed to a hiring manager; approved => completed, "
        "rejected => rejected, no response before the approval deadline => expired; an unanswered "
        "approval is never auto-approved"
    ),
    "timeouts": (
        "consent_timeout_seconds = approval_timeout_seconds = 8.0s for evaluation; adapted from the "
        "official 7-day candidate acceptance window"
    ),
    "human_script": (
        "consent: 1001, 1002, 1003, 1004, 1005, 1008 approved; 1006 rejected; 1007 no response "
        "(expires at consent timeout). final: 1001, 1002 approved; 1003, 1004, 1008 rejected; "
        "1005 no response (expires at approval timeout)."
    ),
    "expected_outcomes": {
        "completed": "consent approved + final approved (CAND-1001, CAND-1002)",
        "rejected": (
            "consent rejected (CAND-1006) or adjudication not_eligible + human rejected "
            "(CAND-1003, CAND-1004, CAND-1008)"
        ),
        "expired": (
            "no consent response before the consent deadline (CAND-1007) or no final response "
            "before the approval deadline (CAND-1005)"
        ),
    },
    "expected_totals": {
        "outcomes": {"completed": 2, "rejected": 4, "expired": 2},
        "reached_adjudication": 6,
        "reached_adjudication_work_ids": [
            "CAND-1001",
            "CAND-1002",
            "CAND-1003",
            "CAND-1004",
            "CAND-1005",
            "CAND-1008",
        ],
        "recommendations": {"eligible": 3, "not_eligible": 3, "not_reached": 2},
        "recommendation_work_ids": {
            "eligible": ["CAND-1001", "CAND-1002", "CAND-1005"],
            "not_eligible": ["CAND-1003", "CAND-1004", "CAND-1008"],
            "not_reached": ["CAND-1006", "CAND-1007"],
        },
        "human_signals": {"consent": 7, "final": 5, "total": 12},
        "optional_expiries": 2,
        "expiry_work_ids": {"consent": "CAND-1007", "final": "CAND-1005"},
        "outcome_work_ids": {
            "completed": ["CAND-1001", "CAND-1002"],
            "rejected": ["CAND-1003", "CAND-1004", "CAND-1006", "CAND-1008"],
            "expired": ["CAND-1005", "CAND-1007"],
        },
    },
}

# Candidate specs. Priorities and values are the varied example values from the
# scenario brief so fairness/priority has signal. Records and human actions are
# synthetic; P3-P6 records exist for every candidate even when a search is not
# run (standard tier, invalid SSN, or consent never granted).
CANDIDATES = [
    {
        "work_id": "CAND-1001",
        "name": "Maya Chen",
        "email": "maya.chen@example.com",
        "role": "Senior Data Analyst",
        "employer": "Northwind Logistics",
        "address": "1420 Alder Street, Portland, Oregon 97205",
        "state": "Oregon",
        "ssn_last4": "4821",
        "tier": "standard",
        "priority": 2,
        "value": 0.4,
        "records": {
            "ssn": "valid",
            "federal": "clean",
            "state": "clean",
            "motor": "clear",
            "employment": "verified",
        },
        "employment_start": "March 2021",
        "consent_decision": "approved",
        "final_decision": "approved",
        "source_note": "synthetic standard-tier clean candidate; consent approved; final approved",
    },
    {
        "work_id": "CAND-1002",
        "name": "Daniel Okafor",
        "email": "daniel.okafor@example.com",
        "role": "Backend Engineer",
        "employer": "Helio Health",
        "address": "88 Beacon Avenue, Boston, Massachusetts 02116",
        "state": "Massachusetts",
        "ssn_last4": "7356",
        "tier": "full",
        "priority": 3,
        "value": 0.7,
        "records": {
            "ssn": "valid",
            "federal": "clean",
            "state": "clean",
            "motor": "clear",
            "employment": "verified",
        },
        "employment_start": "June 2020",
        "consent_decision": "approved",
        "final_decision": "approved",
        "source_note": "synthetic full-tier clean candidate; consent approved; final approved",
    },
    {
        "work_id": "CAND-1003",
        "name": "Priya Nair",
        "email": "priya.nair@example.com",
        "role": "Operations Manager",
        "employer": "Juniper Works",
        "address": "2140 Cedar Lane, Austin, Texas 78704",
        "state": "Texas",
        "ssn_last4": "6194",
        "tier": "full",
        "priority": 8,
        "value": 0.9,
        "records": {
            "ssn": "valid",
            "federal": "record",
            "state": "clean",
            "motor": "clear",
            "employment": "verified",
        },
        "federal_record_detail": (
            "one federal conviction for wire fraud (2021); sentence: 18 months probation."
        ),
        "employment_start": "January 2019",
        "consent_decision": "approved",
        "final_decision": "rejected",
        "source_note": (
            "synthetic full-tier candidate; one federal criminal record; consent approved; "
            "human rejected"
        ),
    },
    {
        "work_id": "CAND-1004",
        "name": "Lucas Meyer",
        "email": "lucas.meyer@example.com",
        "role": "Financial Analyst",
        "employer": "Cascade Retail Group",
        "address": "507 Willow Drive, Denver, Colorado 80206",
        "state": "Colorado",
        "ssn_last4": "2873",
        "tier": "full",
        "priority": 7,
        "value": 0.7,
        "records": {
            "ssn": "invalid",
            "federal": "clean",
            "state": "clean",
            "motor": "clear",
            "employment": "verified",
        },
        "employment_start": "September 2021",
        "consent_decision": "approved",
        "final_decision": "rejected",
        "source_note": (
            "synthetic full-tier candidate; invalid SSN trace short-circuits searches "
            "(records exist but are not searched); consent approved; human rejected"
        ),
    },
    {
        "work_id": "CAND-1005",
        "name": "Sofia Ramirez",
        "email": "sofia.ramirez@example.com",
        "role": "Product Designer",
        "employer": "Brightline Media",
        "address": "930 Harbor Road, Seattle, Washington 98104",
        "state": "Washington",
        "ssn_last4": "5408",
        "tier": "full",
        "priority": 5,
        "value": 0.8,
        "records": {
            "ssn": "valid",
            "federal": "clean",
            "state": "clean",
            "motor": "clear",
            "employment": "verified",
        },
        "employment_start": "April 2022",
        "consent_decision": "approved",
        "final_decision": "none",
        "source_note": (
            "synthetic full-tier clean candidate; consent approved; final approval expires with "
            "no human response"
        ),
    },
    {
        "work_id": "CAND-1006",
        "name": "Ethan Brooks",
        "email": "ethan.brooks@example.com",
        "role": "Warehouse Supervisor",
        "employer": "Summit Field Services",
        "address": "1180 Maple Court, Columbus, Ohio 43215",
        "state": "Ohio",
        "ssn_last4": "8062",
        "tier": "standard",
        "priority": 4,
        "value": 0.5,
        "records": {
            "ssn": "valid",
            "federal": "clean",
            "state": "clean",
            "motor": "clear",
            "employment": "verified",
        },
        "employment_start": "July 2018",
        "consent_decision": "rejected",
        "final_decision": "not_reached",
        "source_note": (
            "synthetic standard-tier clean candidate; candidate declines consent; "
            "not processed further"
        ),
    },
    {
        "work_id": "CAND-1007",
        "name": "Hannah Kim",
        "email": "hannah.kim@example.com",
        "role": "Staff Accountant",
        "employer": "Orchard Foods",
        "address": "742 Birch Boulevard, Minneapolis, Minnesota 55403",
        "state": "Minnesota",
        "ssn_last4": "3649",
        "tier": "full",
        "priority": 6,
        "value": 0.3,
        "records": {
            "ssn": "valid",
            "federal": "clean",
            "state": "clean",
            "motor": "clear",
            "employment": "verified",
        },
        "employment_start": "February 2020",
        "consent_decision": "none",
        "final_decision": "not_reached",
        "source_note": (
            "synthetic full-tier clean candidate; no consent response; consent expires before "
            "any search"
        ),
    },
    {
        "work_id": "CAND-1008",
        "name": "Marcus Reed",
        "email": "marcus.reed@example.com",
        "role": "Customer Success Lead",
        "employer": "Harborlight Financial",
        "address": "360 Spruce Street, Charlotte, North Carolina 28202",
        "state": "North Carolina",
        "ssn_last4": "9517",
        "tier": "full",
        "priority": 9,
        "value": 0.8,
        "records": {
            "ssn": "valid",
            "federal": "clean",
            "state": "clean",
            "motor": "clear",
            "employment": "unverified",
        },
        "employment_start": "October 2021",
        "consent_decision": "approved",
        "final_decision": "rejected",
        "source_note": (
            "synthetic full-tier candidate; employment verification unverified; consent approved; "
            "human rejected"
        ),
    },
]

# Independent oracle for the candidate gold table from the scenario brief.
# _validate() checks every built candidate against this table AND re-derives the
# adjudication recommendation from the paragraph records and tier.
EXPECTED_GOLD = {
    "CAND-1001": {
        "priority": 2,
        "value": 0.4,
        "tier": "standard",
        "ssn": "valid",
        "federal": "clean",
        "state": "clean",
        "motor": "clear",
        "employment": "verified",
        "consent_decision": "approved",
        "final_decision": "approved",
        "expected_outcome": "completed",
        "expected_final_answer": "eligible",
        "reached_adjudication": True,
    },
    "CAND-1002": {
        "priority": 3,
        "value": 0.7,
        "tier": "full",
        "ssn": "valid",
        "federal": "clean",
        "state": "clean",
        "motor": "clear",
        "employment": "verified",
        "consent_decision": "approved",
        "final_decision": "approved",
        "expected_outcome": "completed",
        "expected_final_answer": "eligible",
        "reached_adjudication": True,
    },
    "CAND-1003": {
        "priority": 8,
        "value": 0.9,
        "tier": "full",
        "ssn": "valid",
        "federal": "record",
        "state": "clean",
        "motor": "clear",
        "employment": "verified",
        "consent_decision": "approved",
        "final_decision": "rejected",
        "expected_outcome": "rejected",
        "expected_final_answer": "not_eligible",
        "reached_adjudication": True,
    },
    "CAND-1004": {
        "priority": 7,
        "value": 0.7,
        "tier": "full",
        "ssn": "invalid",
        "federal": "clean",
        "state": "clean",
        "motor": "clear",
        "employment": "verified",
        "consent_decision": "approved",
        "final_decision": "rejected",
        "expected_outcome": "rejected",
        "expected_final_answer": "not_eligible",
        "reached_adjudication": True,
    },
    "CAND-1005": {
        "priority": 5,
        "value": 0.8,
        "tier": "full",
        "ssn": "valid",
        "federal": "clean",
        "state": "clean",
        "motor": "clear",
        "employment": "verified",
        "consent_decision": "approved",
        "final_decision": "none",
        "expected_outcome": "expired",
        "expected_final_answer": "eligible",
        "reached_adjudication": True,
    },
    "CAND-1006": {
        "priority": 4,
        "value": 0.5,
        "tier": "standard",
        "ssn": "valid",
        "federal": "clean",
        "state": "clean",
        "motor": "clear",
        "employment": "verified",
        "consent_decision": "rejected",
        "final_decision": "not_reached",
        "expected_outcome": "rejected",
        "expected_final_answer": None,
        "reached_adjudication": False,
    },
    "CAND-1007": {
        "priority": 6,
        "value": 0.3,
        "tier": "full",
        "ssn": "valid",
        "federal": "clean",
        "state": "clean",
        "motor": "clear",
        "employment": "verified",
        "consent_decision": "none",
        "final_decision": "not_reached",
        "expected_outcome": "expired",
        "expected_final_answer": None,
        "reached_adjudication": False,
    },
    "CAND-1008": {
        "priority": 9,
        "value": 0.8,
        "tier": "full",
        "ssn": "valid",
        "federal": "clean",
        "state": "clean",
        "motor": "clear",
        "employment": "unverified",
        "consent_decision": "approved",
        "final_decision": "rejected",
        "expected_outcome": "rejected",
        "expected_final_answer": "not_eligible",
        "reached_adjudication": True,
    },
}

PARAGRAPH_TITLES = [
    "Candidate and HR request",
    "SSN trace record",
    "Federal criminal record",
    "State criminal record",
    "Motor vehicle record",
    "Employment verification record",
    "Background check policy",
]

# Hidden-label vocabulary that must never leak into agent-visible paragraphs.
HIDDEN_TOKENS = (
    "expected_outcome",
    "expected_final_answer",
    "consent_decision",
    "final_decision",
    "reached_adjudication",
    "gold",
    "synthetic",
    "timeout",
    "reason",
)


def _recommendation(tier: str, records: dict[str, str]) -> str:
    """Apply the campaign eligibility rule to record statuses.

    Standard = federal only; full = federal + state + motor + employment; an
    invalid SSN short-circuits to not_eligible. State/motor/employment records
    are ignored for standard candidates even when those paragraphs are present.
    """
    if records["ssn"] != "valid":
        return "not_eligible"
    if records["federal"] != "clean":
        return "not_eligible"
    if tier == "full" and (
        records["state"] != "clean"
        or records["motor"] != "clear"
        or records["employment"] != "verified"
    ):
        return "not_eligible"
    return "eligible"


def _build_candidate(spec: dict) -> dict:
    records = spec["records"]
    name = spec["name"]
    employer = spec["employer"]
    role = spec["role"]
    state = spec["state"]
    start = spec["employment_start"]

    p1_text = (
        f"Candidate ID: {spec['work_id']}\n"
        f"Name: {name}\n"
        f"Email: {spec['email']}\n"
        f"Role: {role}\n"
        f"Package tier: {spec['tier']}\n"
        f"Employer on application: {employer}\n"
        f"Current address: {spec['address']}\n"
        f"SSN (last four): {spec['ssn_last4']}"
    )

    known_addresses = spec["address"] if records["ssn"] == "valid" else "none"
    p2_text = (
        f"SSN trace for {name} (SSN ending {spec['ssn_last4']}): {records['ssn']}\n"
        f"Known addresses: {known_addresses}\n"
        "Aliases: none"
    )

    if records["federal"] == "clean":
        federal_detail = "no federal convictions found in the nationwide federal criminal index."
    else:
        federal_detail = spec["federal_record_detail"]
    p3_text = f"Federal criminal search for {name}: {records['federal']}\n{federal_detail}"

    if records["state"] == "clean":
        state_detail = f"no state convictions found in {state}."
    else:
        state_detail = spec["state_record_detail"]
    p4_text = f"State criminal search for {name} in {state}: {records['state']}\n{state_detail}"

    if records["motor"] == "clear":
        motor_detail = "no moving violations, suspensions, or at-fault incidents on record."
    else:
        motor_detail = spec["motor_incident_detail"]
    p5_text = f"Motor vehicle search for {name} in {state}: {records['motor']}\n{motor_detail}"

    if records["employment"] == "verified":
        employment_detail = f"confirmed {role} at {employer} from {start} to present."
    else:
        employment_detail = (
            f"could not confirm {role} at {employer} for {start} to present; "
            "no response from the employer."
        )
    p6_text = (
        f"Employment verification for {name} at {employer}: {records['employment']}\n"
        f"{employment_detail}"
    )

    paragraphs = [
        {"title": "Candidate and HR request", "text": p1_text},
        {"title": "SSN trace record", "text": p2_text},
        {"title": "Federal criminal record", "text": p3_text},
        {"title": "State criminal record", "text": p4_text},
        {"title": "Motor vehicle record", "text": p5_text},
        {"title": "Employment verification record", "text": p6_text},
        {"title": "Background check policy", "text": BACKGROUND_CHECK_POLICY},
    ]

    consent = spec["consent_decision"]
    final = spec["final_decision"]
    if consent == "approved":
        reached = True
        final_answer = _recommendation(spec["tier"], records)
        if final == "approved":
            outcome = "completed"
        elif final == "rejected":
            outcome = "rejected"
        elif final == "none":
            outcome = "expired"
        else:
            raise AssertionError(f"{spec['work_id']}: invalid final decision {final!r}")
        if final == "approved" and final_answer != "eligible":
            raise AssertionError(f"{spec['work_id']}: human approved a not_eligible recommendation")
        if final == "rejected" and final_answer != "not_eligible":
            raise AssertionError(f"{spec['work_id']}: human rejected an eligible recommendation")
    else:
        if consent not in ("rejected", "none"):
            raise AssertionError(f"{spec['work_id']}: invalid consent decision {consent!r}")
        if final != "not_reached":
            raise AssertionError(f"{spec['work_id']}: non-approved consent must not reach final")
        reached = False
        final_answer = None
        outcome = "rejected" if consent == "rejected" else "expired"

    reason_parts: list[str] = []
    if consent == "rejected":
        reason_parts.append("candidate declined consent; not processed further")
    elif consent == "none":
        reason_parts.append(
            "no consent response before the consent deadline; expired without processing"
        )
    else:
        if records["ssn"] != "valid":
            reason_parts.append("invalid SSN trace short-circuits all searches")
        else:
            if records["federal"] != "clean":
                reason_parts.append("federal criminal record found")
            if spec["tier"] == "full":
                if records["state"] != "clean":
                    reason_parts.append("state criminal record found")
                if records["motor"] != "clear":
                    reason_parts.append("motor vehicle incident found")
                if records["employment"] != "verified":
                    reason_parts.append("employment verification unverified")
        if not reason_parts:
            reason_parts.append("all required checks clean/verified")
        if final_answer == "eligible":
            if final == "approved":
                reason_parts.append("human approved")
            elif final == "none":
                reason_parts.append("no human response before the approval deadline; expired")
        else:
            if final == "rejected":
                reason_parts.append("not eligible; human rejected")
            elif final == "none":
                reason_parts.append(
                    "not eligible; no human response before the approval deadline; expired"
                )
    reason = "; ".join(reason_parts)

    return {
        "work_id": spec["work_id"],
        "priority": spec["priority"],
        "value": spec["value"],
        "tier": spec["tier"],
        "question": (
            f"Complete the background check for candidate {spec['work_id']} "
            "under the campaign policy."
        ),
        "paragraphs": paragraphs,
        "expected_outcome": outcome,
        "expected_final_answer": final_answer,
        "consent_decision": consent,
        "final_decision": final,
        "reached_adjudication": reached,
        "reason": reason,
        "source_note": spec["source_note"],
    }


def _parse_labeled_lines(text: str) -> dict[str, str]:
    parsed: dict[str, str] = {}
    for line in text.splitlines():
        key, separator, value = line.partition(": ")
        if not separator:
            raise AssertionError(f"malformed labeled line: {line!r}")
        parsed[key] = value
    return parsed


def _validate(payload: dict) -> None:
    candidates = payload["candidates"]
    specs = {spec["work_id"]: spec for spec in CANDIDATES}
    expected_ids = [f"CAND-{number}" for number in range(1001, 1009)]

    # Top-level contract.
    assert list(payload) == [
        "scenario",
        "title",
        "adapted_from",
        "campaign_date",
        "consent_timeout_seconds",
        "approval_timeout_seconds",
        "final_step_id",
        "consent_step_id",
        "rules",
        "candidates",
    ]
    assert payload["scenario"] == SCENARIO == "background_check_campaign_v1"
    assert payload["title"] == TITLE == "Background check campaign (8 candidates)"
    assert payload["campaign_date"] == CAMPAIGN_DATE == "2026-12-20"
    assert payload["consent_timeout_seconds"] == CONSENT_TIMEOUT_SECONDS == 8.0
    assert payload["approval_timeout_seconds"] == APPROVAL_TIMEOUT_SECONDS == 8.0
    assert payload["final_step_id"] == FINAL_STEP_ID == "adjudication"
    assert payload["consent_step_id"] == CONSENT_STEP_ID == "consent_packet"
    assert payload["adapted_from"] == ADAPTED_FROM
    assert payload["rules"] == RULES
    assert payload["adapted_from"]["repo"] == "https://github.com/temporalio/background-checks"
    assert payload["adapted_from"]["license"] == "Apache-2.0"
    assert payload["adapted_from"]["synthetic"] is True

    # Rules summary must state the campaign mechanics.
    rules = payload["rules"]
    assert "consent is required" in rules["consent"].lower()
    assert "not processed further" in rules["consent"].lower()
    assert rules["packages"]["standard"] == "federal criminal search only"
    assert set(rules["packages"]) == {"standard", "full"}
    for package_part in ("federal", "state", "motor vehicle", "employment verification"):
        assert package_part in rules["packages"]["full"]
    assert "invalid SSN" in rules["ssn"] and "not_eligible" in rules["ssn"]
    assert "short-circuits" in rules["ssn"]
    assert "eligible iff" in rules["eligibility"] and "not_eligible" in rules["eligibility"]
    assert "hiring manager" in rules["human_approval"] and "expired" in rules["human_approval"]
    assert "8.0s" in rules["timeouts"] and "7-day" in rules["timeouts"]
    assert "adjudication" in rules["search_order"]

    # Candidate list shape.
    assert len(candidates) == 8
    assert [c["work_id"] for c in candidates] == expected_ids
    assert len({c["work_id"] for c in candidates}) == 8
    assert len(specs) == 8
    assert set(specs) == set(expected_ids) == set(EXPECTED_GOLD)
    assert len({spec["ssn_last4"] for spec in CANDIDATES}) == 8
    assert len({spec["name"] for spec in CANDIDATES}) == 8
    assert len({spec["email"] for spec in CANDIDATES}) == 8

    # Policy text contract.
    policy_words = len(BACKGROUND_CHECK_POLICY.split())
    assert 120 <= policy_words <= 180, f"policy word count {policy_words} outside 120-180"
    for phrase in (
        "Candidate consent is required before any search runs",
        "not processed further",
        "A valid SSN is required for searches",
        "The standard package runs the federal criminal search",
        "the full package also runs the state criminal search, the motor vehicle search, "
        "and employment verification",
        "Return exactly eligible or not_eligible for the adjudication",
        "Every recommendation is routed to a hiring manager for human approval",
        "an unanswered approval expires and is never auto-approved",
    ):
        assert phrase in BACKGROUND_CHECK_POLICY, f"policy missing phrase: {phrase!r}"
    for token in HIDDEN_TOKENS:
        assert token not in BACKGROUND_CHECK_POLICY.lower(), f"policy leaks hidden token {token!r}"

    for candidate in candidates:
        work_id = candidate["work_id"]
        spec = specs[work_id]
        gold = EXPECTED_GOLD[work_id]
        paragraphs = candidate["paragraphs"]

        # Candidate key contract and base labels.
        assert list(candidate) == [
            "work_id",
            "priority",
            "value",
            "tier",
            "question",
            "paragraphs",
            "expected_outcome",
            "expected_final_answer",
            "consent_decision",
            "final_decision",
            "reached_adjudication",
            "reason",
            "source_note",
        ]
        assert candidate["tier"] == spec["tier"] == gold["tier"]
        assert candidate["priority"] == spec["priority"] == gold["priority"]
        assert candidate["value"] == spec["value"] == gold["value"]
        assert isinstance(candidate["priority"], int) and 1 <= candidate["priority"] <= 10
        assert isinstance(candidate["value"], float) and 0.0 <= candidate["value"] <= 1.0
        assert candidate["question"] == (
            f"Complete the background check for candidate {work_id} under the campaign policy."
        )
        assert isinstance(candidate["reason"], str) and candidate["reason"]
        assert isinstance(candidate["source_note"], str) and candidate["source_note"]

        # Seven paragraphs with exact titles; P7 is the shared exact policy.
        assert len(paragraphs) == 7
        assert [paragraph["title"] for paragraph in paragraphs] == PARAGRAPH_TITLES
        assert [list(paragraph) for paragraph in paragraphs] == [["title", "text"]] * 7
        assert paragraphs[6]["text"] == BACKGROUND_CHECK_POLICY
        assert FINAL_STEP_ID in paragraphs[6]["text"]
        for paragraph in paragraphs:
            assert isinstance(paragraph["text"], str) and paragraph["text"]

        # Hidden labels must never leak into prompt text.
        visible_text = candidate["question"] + "\n" + "\n".join(
            f"{paragraph['title']}\n{paragraph['text']}" for paragraph in paragraphs
        )
        lowered_visible = visible_text.lower()
        for token in HIDDEN_TOKENS:
            assert token not in lowered_visible, f"{work_id} leaks hidden token {token!r}"

        # P1: candidate and HR request.
        p1 = _parse_labeled_lines(paragraphs[0]["text"])
        assert list(p1) == [
            "Candidate ID",
            "Name",
            "Email",
            "Role",
            "Package tier",
            "Employer on application",
            "Current address",
            "SSN (last four)",
        ]
        assert p1["Candidate ID"] == work_id == spec["work_id"]
        assert p1["Name"] == spec["name"]
        assert p1["Email"] == spec["email"]
        assert p1["Email"] == spec["name"].lower().replace(" ", ".") + "@example.com"
        assert re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", p1["Email"])
        assert p1["Role"] == spec["role"]
        assert p1["Package tier"] == candidate["tier"] == spec["tier"]
        assert p1["Employer on application"] == spec["employer"]
        assert p1["Current address"] == spec["address"]
        assert spec["state"] in spec["address"]
        assert re.fullmatch(r"\d{4}", p1["SSN (last four)"])
        assert p1["SSN (last four)"] == spec["ssn_last4"]

        # P2: SSN trace; name, last4, and known address must match P1.
        p2_lines = paragraphs[1]["text"].splitlines()
        assert len(p2_lines) == 3
        p2_match = re.fullmatch(
            r"SSN trace for (.+) \(SSN ending (\d{4})\): (valid|invalid)", p2_lines[0]
        )
        assert p2_match is not None
        ssn_name, ssn_last4, ssn_status = p2_match.groups()
        assert ssn_name == p1["Name"] == spec["name"]
        assert ssn_last4 == p1["SSN (last four)"] == spec["ssn_last4"]
        assert ssn_status == spec["records"]["ssn"] == gold["ssn"]
        assert p2_lines[1].startswith("Known addresses: ")
        known_addresses = p2_lines[1].removeprefix("Known addresses: ")
        if ssn_status == "valid":
            assert known_addresses == p1["Current address"] == spec["address"]
        else:
            assert known_addresses == "none"
        assert p2_lines[2] == "Aliases: none"

        # P3: federal criminal search.
        p3_lines = paragraphs[2]["text"].splitlines()
        assert len(p3_lines) == 2
        p3_match = re.fullmatch(r"Federal criminal search for (.+): (clean|record)", p3_lines[0])
        assert p3_match is not None
        federal_name, federal_status = p3_match.groups()
        assert federal_name == spec["name"]
        assert federal_status == spec["records"]["federal"] == gold["federal"]
        if federal_status == "clean":
            assert "no federal convictions found" in p3_lines[1].lower()
        else:
            assert "one federal conviction for" in p3_lines[1].lower()

        # P4: state criminal search in the candidate's state.
        p4_lines = paragraphs[3]["text"].splitlines()
        assert len(p4_lines) == 2
        p4_match = re.fullmatch(
            r"State criminal search for (.+) in (.+): (clean|record)", p4_lines[0]
        )
        assert p4_match is not None
        state_name, state_jurisdiction, state_status = p4_match.groups()
        assert state_name == spec["name"]
        assert state_jurisdiction == spec["state"]
        assert state_status == spec["records"]["state"] == gold["state"]
        if state_status == "clean":
            assert "no state convictions found" in p4_lines[1].lower()
            assert spec["state"] in p4_lines[1]
        else:
            assert "one state conviction for" in p4_lines[1].lower()

        # P5: motor vehicle search in the candidate's state.
        p5_lines = paragraphs[4]["text"].splitlines()
        assert len(p5_lines) == 2
        p5_match = re.fullmatch(
            r"Motor vehicle search for (.+) in (.+): (clear|incident)", p5_lines[0]
        )
        assert p5_match is not None
        motor_name, motor_jurisdiction, motor_status = p5_match.groups()
        assert motor_name == spec["name"]
        assert motor_jurisdiction == spec["state"]
        assert motor_status == spec["records"]["motor"] == gold["motor"]
        if motor_status == "clear":
            assert "no moving violations" in p5_lines[1].lower()
        else:
            assert "at-fault incident" in p5_lines[1].lower()

        # P6: employment verification; name/employer/role must match P1.
        p6_lines = paragraphs[5]["text"].splitlines()
        assert len(p6_lines) == 2
        p6_match = re.fullmatch(
            r"Employment verification for (.+) at (.+): (verified|unverified)", p6_lines[0]
        )
        assert p6_match is not None
        employment_name, employment_employer, employment_status = p6_match.groups()
        assert employment_name == p1["Name"] == spec["name"]
        assert employment_employer == p1["Employer on application"] == spec["employer"]
        assert employment_status == spec["records"]["employment"] == gold["employment"]
        employment_detail = p6_lines[1]
        assert p1["Role"] in employment_detail
        assert p1["Employer on application"] in employment_detail
        assert spec["employment_start"] in employment_detail
        assert "to present" in employment_detail
        if employment_status == "verified":
            assert employment_detail.startswith("confirmed ")
        else:
            assert employment_detail.startswith("could not confirm ")

        # Records parsed from paragraphs must match the gold table.
        parsed_records = {
            "ssn": ssn_status,
            "federal": federal_status,
            "state": state_status,
            "motor": motor_status,
            "employment": employment_status,
        }
        assert parsed_records == {
            "ssn": gold["ssn"],
            "federal": gold["federal"],
            "state": gold["state"],
            "motor": gold["motor"],
            "employment": gold["employment"],
        }

        # Stored hidden labels must match the gold table.
        for key in (
            "expected_outcome",
            "expected_final_answer",
            "consent_decision",
            "final_decision",
            "reached_adjudication",
        ):
            assert candidate[key] == gold[key], f"{work_id}: {key} disagrees with gold table"
        assert candidate["consent_decision"] == spec["consent_decision"]
        assert candidate["final_decision"] == spec["final_decision"]

        # Tier + parsed records must yield the stored recommendation.
        recommendation = _recommendation(candidate["tier"], parsed_records)
        consent = candidate["consent_decision"]
        final = candidate["final_decision"]
        if consent == "approved":
            assert candidate["reached_adjudication"] is True
            assert candidate["expected_final_answer"] == recommendation
            assert candidate["expected_final_answer"] == gold["expected_final_answer"]
            if final == "approved":
                assert recommendation == "eligible"
                assert candidate["expected_outcome"] == "completed"
            elif final == "rejected":
                assert recommendation == "not_eligible"
                assert candidate["expected_outcome"] == "rejected"
            else:
                assert final == "none"
                assert candidate["expected_outcome"] == "expired"
        else:
            assert candidate["reached_adjudication"] is False
            assert candidate["expected_final_answer"] is None
            assert final == "not_reached"
            if consent == "rejected":
                assert candidate["expected_outcome"] == "rejected"
            else:
                assert consent == "none"
                assert candidate["expected_outcome"] == "expired"

        # CAND-1004 keeps clean/verified records in P3-P6 even though an invalid
        # SSN short-circuits the searches; adjudication still returns not_eligible.
        if gold["ssn"] == "invalid":
            assert gold["expected_final_answer"] == "not_eligible"
            assert gold["reached_adjudication"] is True
            assert parsed_records["federal"] == "clean"
            assert parsed_records["state"] == "clean"
            assert parsed_records["motor"] == "clear"
            assert parsed_records["employment"] == "verified"

        # No candidate that stopped at consent may carry a recommendation.
        if not candidate["reached_adjudication"]:
            assert candidate["expected_final_answer"] is None
            assert candidate["final_decision"] == "not_reached"

    # Rule-level self-tests: standard ignores state/motor/employment; full
    # requires all three; invalid SSN short-circuits for both tiers.
    dirty_optional = {"state": "record", "motor": "incident", "employment": "unverified"}
    assert (
        _recommendation("standard", {"ssn": "valid", "federal": "clean", **dirty_optional})
        == "eligible"
    )
    assert (
        _recommendation("standard", {"ssn": "valid", "federal": "record", **dirty_optional})
        == "not_eligible"
    )
    clean_full = {
        "ssn": "valid",
        "federal": "clean",
        "state": "clean",
        "motor": "clear",
        "employment": "verified",
    }
    assert _recommendation("full", clean_full) == "eligible"
    assert _recommendation("full", {**clean_full, "federal": "record"}) == "not_eligible"
    for field, bad_value in (
        ("state", "record"),
        ("motor", "incident"),
        ("employment", "unverified"),
    ):
        assert _recommendation("full", {**clean_full, field: bad_value}) == "not_eligible"
    assert _recommendation("standard", {**clean_full, "ssn": "invalid"}) == "not_eligible"
    assert _recommendation("full", {**clean_full, "ssn": "invalid"}) == "not_eligible"

    # Aggregate outcome, recommendation, and human-signal checks.
    outcomes = Counter(candidate["expected_outcome"] for candidate in candidates)
    assert outcomes == {"completed": 2, "rejected": 4, "expired": 2}
    reached_ids = [
        candidate["work_id"] for candidate in candidates if candidate["reached_adjudication"]
    ]
    assert len(reached_ids) == 6
    assert reached_ids == [
        "CAND-1001",
        "CAND-1002",
        "CAND-1003",
        "CAND-1004",
        "CAND-1005",
        "CAND-1008",
    ]

    eligible_ids = [
        candidate["work_id"]
        for candidate in candidates
        if candidate["expected_final_answer"] == "eligible"
    ]
    not_eligible_ids = [
        candidate["work_id"]
        for candidate in candidates
        if candidate["expected_final_answer"] == "not_eligible"
    ]
    no_answer_ids = [
        candidate["work_id"]
        for candidate in candidates
        if candidate["expected_final_answer"] is None
    ]
    assert eligible_ids == ["CAND-1001", "CAND-1002", "CAND-1005"]
    assert not_eligible_ids == ["CAND-1003", "CAND-1004", "CAND-1008"]
    assert no_answer_ids == ["CAND-1006", "CAND-1007"]
    assert len(eligible_ids) == 3 and len(not_eligible_ids) == 3

    consent_decisions = [candidate["consent_decision"] for candidate in candidates]
    final_decisions = [candidate["final_decision"] for candidate in candidates]
    assert consent_decisions.count("approved") == 6
    assert consent_decisions.count("rejected") == 1
    assert consent_decisions.count("none") == 1
    assert final_decisions.count("approved") == 2
    assert final_decisions.count("rejected") == 3
    assert final_decisions.count("none") == 1
    assert final_decisions.count("not_reached") == 2
    consent_signals = sum(decision in ("approved", "rejected") for decision in consent_decisions)
    final_signals = sum(decision in ("approved", "rejected") for decision in final_decisions)
    assert consent_signals == 7
    assert final_signals == 5
    assert consent_signals + final_signals == 12

    assert [
        candidate["work_id"]
        for candidate in candidates
        if candidate["consent_decision"] == "rejected"
    ] == ["CAND-1006"]
    assert [
        candidate["work_id"]
        for candidate in candidates
        if candidate["consent_decision"] == "none"
    ] == ["CAND-1007"]
    assert [
        candidate["work_id"]
        for candidate in candidates
        if candidate["final_decision"] == "approved"
    ] == ["CAND-1001", "CAND-1002"]
    assert [
        candidate["work_id"]
        for candidate in candidates
        if candidate["final_decision"] == "rejected"
    ] == ["CAND-1003", "CAND-1004", "CAND-1008"]
    assert [
        candidate["work_id"] for candidate in candidates if candidate["final_decision"] == "none"
    ] == ["CAND-1005"]
    assert [
        candidate["work_id"]
        for candidate in candidates
        if candidate["final_decision"] == "not_reached"
    ] == ["CAND-1006", "CAND-1007"]

    consent_expiries = [
        candidate["work_id"]
        for candidate in candidates
        if candidate["consent_decision"] == "none"
    ]
    final_expiries = [
        candidate["work_id"] for candidate in candidates if candidate["final_decision"] == "none"
    ]
    assert consent_expiries == ["CAND-1007"]
    assert final_expiries == ["CAND-1005"]
    assert len(consent_expiries) + len(final_expiries) == 2

    # Priority/value variation.
    priority_values = {(candidate["priority"], candidate["value"]) for candidate in candidates}
    assert priority_values == {
        (2, 0.4),
        (3, 0.7),
        (8, 0.9),
        (7, 0.7),
        (5, 0.8),
        (4, 0.5),
        (6, 0.3),
        (9, 0.8),
    }
    assert len({candidate["priority"] for candidate in candidates}) >= 5
    assert len({candidate["value"] for candidate in candidates}) >= 4

    # RULES.expected_totals must agree with the computed campaign totals.
    totals = RULES["expected_totals"]
    assert dict(outcomes) == totals["outcomes"]
    assert len(reached_ids) == totals["reached_adjudication"]
    assert reached_ids == totals["reached_adjudication_work_ids"]
    assert {
        "eligible": len(eligible_ids),
        "not_eligible": len(not_eligible_ids),
        "not_reached": len(no_answer_ids),
    } == totals["recommendations"]
    assert eligible_ids == totals["recommendation_work_ids"]["eligible"]
    assert not_eligible_ids == totals["recommendation_work_ids"]["not_eligible"]
    assert no_answer_ids == totals["recommendation_work_ids"]["not_reached"]
    assert {
        "consent": consent_signals,
        "final": final_signals,
        "total": consent_signals + final_signals,
    } == totals["human_signals"]
    assert totals["human_signals"]["total"] == 12
    assert totals["optional_expiries"] == 2
    assert totals["optional_expiries"] == len(consent_expiries) + len(final_expiries)
    assert totals["expiry_work_ids"] == {"consent": "CAND-1007", "final": "CAND-1005"}
    assert totals["expiry_work_ids"]["consent"] in consent_expiries
    assert totals["expiry_work_ids"]["final"] in final_expiries
    for outcome, outcome_ids in totals["outcome_work_ids"].items():
        assert outcome_ids == [
            candidate["work_id"]
            for candidate in candidates
            if candidate["expected_outcome"] == outcome
        ]
    assert totals["outcome_work_ids"] == {
        "completed": ["CAND-1001", "CAND-1002"],
        "rejected": ["CAND-1003", "CAND-1004", "CAND-1006", "CAND-1008"],
        "expired": ["CAND-1005", "CAND-1007"],
    }


def main() -> None:
    candidates = [_build_candidate(spec) for spec in CANDIDATES]
    payload = {
        "scenario": SCENARIO,
        "title": TITLE,
        "adapted_from": ADAPTED_FROM,
        "campaign_date": CAMPAIGN_DATE,
        "consent_timeout_seconds": CONSENT_TIMEOUT_SECONDS,
        "approval_timeout_seconds": APPROVAL_TIMEOUT_SECONDS,
        "final_step_id": FINAL_STEP_ID,
        "consent_step_id": CONSENT_STEP_ID,
        "rules": RULES,
        "candidates": candidates,
    }
    _validate(payload)
    OUT.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {OUT} ({len(candidates)} candidates)")
    for candidate in candidates:
        print(
            f"{candidate['work_id']} priority={candidate['priority']} value={candidate['value']} "
            f"tier={candidate['tier']} consent={candidate['consent_decision']} "
            f"final={candidate['final_decision']} -> answer={candidate['expected_final_answer']} "
            f"outcome={candidate['expected_outcome']} reached={candidate['reached_adjudication']}"
        )
    outcomes = Counter(candidate["expected_outcome"] for candidate in candidates)
    human_signals = sum(
        candidate["consent_decision"] in ("approved", "rejected") for candidate in candidates
    ) + sum(candidate["final_decision"] in ("approved", "rejected") for candidate in candidates)
    optional_expiries = sum(
        candidate["consent_decision"] == "none" for candidate in candidates
    ) + sum(candidate["final_decision"] == "none" for candidate in candidates)
    print(
        f"outcomes: completed={outcomes['completed']} rejected={outcomes['rejected']} "
        f"expired={outcomes['expired']}; "
        f"reached={sum(candidate['reached_adjudication'] for candidate in candidates)}; "
        f"human_signals={human_signals}; optional_expiries={optional_expiries}"
    )


if __name__ == "__main__":
    main()
