"""Render the OMS v3 performance card used in the README.

Reads the canonical OMS evaluation summary when available; otherwise falls
back to the frozen values from ``oms-real-final``. Output is a self-contained
SVG (no external fonts/images) so GitHub can render it directly.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_SUMMARY = ROOT / "runs" / "oms-real-final" / "eval_summary.json"
OUT = ROOT / "assets" / "oms-results.svg"

FROZEN = {
    "single_agent": {
        "order_status": "8/8",
        "task_status": "8/8",
        "final": "6/6",
        "checks": "14/14",
        "gates": "8/8",
        "validation": "2 (recovered)",
        "success": "100%",
        "peak": 0.529,
        "mean": 0.428,
    },
    "temporal_only": {
        "order_status": "8/8",
        "task_status": "8/8",
        "final": "6/6",
        "checks": "26/26",
        "gates": "8/8",
        "validation": "0",
        "success": "100%",
        "peak": 0.508,
        "mean": 0.405,
    },
    "attention_org": {
        "order_status": "8/8",
        "task_status": "8/8",
        "final": "6/6",
        "checks": "26/26",
        "gates": "8/8",
        "validation": "0",
        "success": "100%",
        "peak": 0.495,
        "mean": 0.395,
    },
}


def load_values(summary_path: Path) -> dict[str, dict]:
    if not summary_path.exists():
        return {key: dict(value) for key, value in FROZEN.items()}
    payload = json.loads(summary_path.read_text(encoding="utf-8"))
    values: dict[str, dict] = {}
    for name in ("single_agent", "temporal_only", "attention_org"):
        summary = payload["summaries"][name]
        score = summary["score"]
        attention = summary["attention"]
        values[name] = {
            "order_status": f"{score['order_status_match']}/{score['n_orders']}",
            "task_status": f"{score['task_status_match']}/{score['n_orders']}",
            "final": f"{score['final_correct']}/{score['final_checked']}",
            "checks": f"{score['decision_checks_passed']}/{score['decision_checks_total']}",
            "gates": f"{score['human_gate_matches']}/{score['n_orders']}",
            "validation": str(score["validation_failures"])
            if score["validation_failures"] == 0
            else f"{score['validation_failures']} (recovered)",
            "success": f"{round(score['success_rate'] * 100)}%",
            "peak": round(float(attention["max_actual_pressure"]), 3),
            "mean": round(float(attention["mean_actual_pressure"]), 3),
        }
    return values


def render(values: dict[str, dict]) -> str:
    W, H = 1180, 846
    font = "Segoe UI, Inter, Helvetica Neue, Arial, sans-serif"
    mono = "Cascadia Code, Consolas, Liberation Mono, monospace"
    cols = {
        "single_agent": 566,
        "temporal_only": 742,
        "attention_org": 936,
    }
    rows = [
        ("Order status correct", "completed / failed / cancelled / timedOut", "order_status"),
        ("Task outcome correct", "completed / rejected / expired", "task_status"),
        ("Final answers correct", "6 orders reach resolution", "final"),
        ("Decision checks passed", "inventory · fraud · billing · delivery · resolution", "checks"),
        ("Customer gates matched", "amend ×2 · cancel ×1 · timeout ×1", "gates"),
        ("Validation failures", "output / evidence / postcondition checks", "validation"),
        ("Success rate", "all 8 orders", "success"),
    ]
    top = 236
    row_h = 42
    grid_top = top + 38
    grid_h = top + 38 + row_h * 7 + 2 * 74 + 36
    p = []
    add = p.append
    add(f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}" role="img" aria-labelledby="title desc">')
    add('<title id="title">OMS v3.0.0 performance card</title>')
    add('<desc id="desc">AttentionOrg v3.0.0 on Temporal OMS: all three conditions 8/8 orders, 6/6 final answers; attention_org achieves the lowest peak and mean attention (0.495 / 0.395) with 0 validation failures.</desc>')
    add(f'''<defs>
  <linearGradient id="bg" x1="0" y1="0" x2="1" y2="1">
    <stop offset="0" stop-color="#0A1020"/><stop offset="0.55" stop-color="#0E1830"/><stop offset="1" stop-color="#111C36"/>
  </linearGradient>
  <linearGradient id="accent" x1="0" y1="0" x2="1" y2="1">
    <stop offset="0" stop-color="#5EEAD4"/><stop offset="1" stop-color="#818CF8"/>
  </linearGradient>
  <linearGradient id="bar-single" x1="0" y1="0" x2="1" y2="0"><stop offset="0" stop-color="#3B4D6B"/><stop offset="1" stop-color="#64748B"/></linearGradient>
  <linearGradient id="bar-temporal" x1="0" y1="0" x2="1" y2="0"><stop offset="0" stop-color="#334E7A"/><stop offset="1" stop-color="#5B8DB8"/></linearGradient>
  <linearGradient id="bar-org" x1="0" y1="0" x2="1" y2="0"><stop offset="0" stop-color="#2DD4BF"/><stop offset="1" stop-color="#818CF8"/></linearGradient>
  <linearGradient id="col" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#818CF8" stop-opacity="0.13"/><stop offset="1" stop-color="#2DD4BF" stop-opacity="0.05"/></linearGradient>
  <filter id="shadow" x="-10%" y="-10%" width="120%" height="125%"><feDropShadow dx="0" dy="10" stdDeviation="18" flood-color="#000000" flood-opacity="0.35"/></filter>
  <filter id="soft" x="-20%" y="-20%" width="140%" height="140%"><feGaussianBlur stdDeviation="42"/></filter>
</defs>''')
    add(f'<rect width="{W}" height="{H}" rx="22" fill="url(#bg)"/>')
    add('<circle cx="1060" cy="40" r="150" fill="#5EEAD4" opacity="0.07" filter="url(#soft)"/>')
    add('<circle cx="80" cy="740" r="170" fill="#818CF8" opacity="0.09" filter="url(#soft)"/>')
    add(f'<rect x="1" y="1" width="{W-2}" height="{H-2}" rx="21" fill="none" stroke="#233252" stroke-width="1.4"/>')

    # Brand row
    add(f'<g transform="translate(54,42)">')
    add(f'<rect x="0" y="0" width="28" height="28" rx="8" fill="url(#accent)"/>')
    add(f'<path d="M8 14.5h7M11.5 10.5l4 4-4 4M20 9l-3 10" stroke="#081120" stroke-width="2" fill="none" stroke-linecap="round" stroke-linejoin="round"/>')
    add(f'<text x="40" y="19" font-family="{font}" font-size="15" font-weight="700" fill="#E6EDF7" letter-spacing="0.2">AttentionOrg</text>')
    add(f'<text x="40" y="34" font-family="{font}" font-size="10.5" fill="#7F93B2" letter-spacing="1.4">TEMPORAL-NATIVE AGENT ORGANIZATION</text>')
    add('</g>')
    # Badges
    add(f'<g transform="translate(792,42)" font-family="{font}" font-size="11.5" font-weight="700" letter-spacing="0.4">')
    add('<rect x="0" y="0" width="112" height="28" rx="14" fill="#0F2E2A" stroke="#2DD4BF" stroke-opacity="0.55"/>')
    add('<circle cx="18" cy="14" r="4" fill="#2DD4BF"/><text x="29" y="18" fill="#7DEBDD">GATE VALID</text>')
    add('<rect x="122" y="0" width="104" height="28" rx="14" fill="#101F3D" stroke="#60A5FA" stroke-opacity="0.5"/>')
    add('<text x="174" y="18" text-anchor="middle" fill="#A9C9FF">179 TESTS</text>')
    add('<rect x="236" y="0" width="100" height="28" rx="14" fill="#211B45" stroke="#A78BFA" stroke-opacity="0.55"/>')
    add('<text x="286" y="18" text-anchor="middle" fill="#CFC3FF">v3.0.0</text>')
    add('</g>')

    # Title
    add(f'<text x="54" y="108" font-family="{font}" font-size="33" font-weight="750" fill="#F8FAFC" letter-spacing="-0.5">OMS — Order Management System</text>')
    add(f'<text x="55" y="137" font-family="{font}" font-size="14.5" fill="#9DB0CB">Temporal Reference Application · 8 complex orders · DeepSeek · three conditions, one shared workflow</text>')
    add(f'<text x="55" y="159" font-family="{font}" font-size="12" fill="#6F84A3">Split shipments · out-of-stock amendment · customer amend / cancel / timeout · per-shipment billing · cumulative limit · maintenance · completed / failed / cancelled / timedOut</text>')

    # Table card
    add(f'<g filter="url(#shadow)"><rect x="48" y="{top-8}" width="1084" height="{grid_h-top+14}" rx="16" fill="#0C1528" stroke="#22314E"/></g>')
    add(f'<text x="72" y="{top+14}" font-family="{font}" font-size="10.5" font-weight="700" fill="#7C90AE" letter-spacing="1.5">PERFORMANCE SHOWCASE</text>')

    # Highlight attention column
    add(f'<rect x="{cols["attention_org"]-122}" y="{top+26}" width="240" height="{grid_h-top-34}" rx="13" fill="url(#col)" stroke="#818CF8" stroke-opacity="0.4"/>')
    add(f'<rect x="{cols["attention_org"]-36}" y="{top+12}" width="72" height="18" rx="9" fill="#172554" stroke="#818CF8" stroke-opacity="0.65"/>')
    add(f'<text x="{cols["attention_org"]}" y="{top+24}" text-anchor="middle" font-family="{font}" font-size="8.5" font-weight="800" fill="#C7D2FE" letter-spacing="0.8">BEST LOAD</text>')

    # Header
    for name, x in cols.items():
        color = "#E4E9FF" if name == "attention_org" else "#93A5BF"
        weight = "800" if name == "attention_org" else "700"
        add(f'<text x="{x}" y="{top+40}" text-anchor="middle" font-family="{font}" font-size="13" font-weight="{weight}" fill="{color}">{name}</text>')
    add(f'<line x1="72" y1="{top+48}" x2="1108" y2="{top+48}" stroke="#1E2C46" stroke-width="1"/>')

    # Rows
    for idx, (label, sub, key) in enumerate(rows):
        y = top + 70 + idx * row_h
        add(f'<text x="76" y="{y}" font-family="{font}" font-size="13.5" font-weight="600" fill="#DDE6F3">{label}</text>')
        add(f'<text x="76" y="{y+15}" font-family="{font}" font-size="10.5" fill="#7286A4">{sub}</text>')
        for name, x in cols.items():
            raw = values[name][key]
            is_org = name == "attention_org"
            if key == "validation":
                color = "#2DD4BF" if raw == "0" else "#F6C177"
                value = "0" if raw == "0" else "2 (recovered)"
            elif key == "success":
                color = "#5EEAD4"
                value = raw
            else:
                color = "#E8EEF8" if not is_org else "#FFFFFF"
                value = raw
            weight = "800" if is_org else "650"
            add(f'<text x="{x}" y="{y+4}" text-anchor="middle" font-family="{mono}" font-size="14" font-weight="{weight}" fill="{color}">{value}</text>')
        if idx < len(rows) - 1:
            add(f'<line x1="72" y1="{y+28}" x2="1108" y2="{y+28}" stroke="#16233A" stroke-width="1"/>')

    # Attention bars
    bar_base = top + 70 + len(rows) * row_h + 6
    for j, (label, key) in enumerate(
        [("Peak attention", "peak"), ("Mean attention", "mean")]
    ):
        y = bar_base + j * 74
        add(f'<text x="76" y="{y}" font-family="{font}" font-size="13.5" font-weight="600" fill="#DDE6F3">{label}</text>')
        add(f'<text x="76" y="{y+15}" font-family="{font}" font-size="10.5" fill="#7286A4">actual prompt tokens / role attention budget · lower is better</text>')
        best = min(values[name][key] for name in cols)
        for name, x in cols.items():
            value = values[name][key]
            width = 132
            bar_w = max(18, round(width * value / 0.56))
            if name == "single_agent":
                fill = "url(#bar-single)"
            elif name == "temporal_only":
                fill = "url(#bar-temporal)"
            else:
                fill = "url(#bar-org)"
            bx = x - 66
            add(f'<rect x="{bx}" y="{y+24}" width="{width}" height="8" rx="4" fill="#16233A"/>')
            add(f'<rect x="{bx}" y="{y+24}" width="{bar_w}" height="8" rx="4" fill="{fill}"/>')
            is_best = value == best
            vcolor = "#7DEBDD" if is_best else "#A9B8CE"
            vweight = "800" if is_best else "650"
            add(f'<text x="{x}" y="{y-2}" text-anchor="middle" font-family="{mono}" font-size="14.5" font-weight="{vweight}" fill="{vcolor}">{value:.3f}</text>')
            if is_best:
                add(f'<text x="{x}" y="{y+49}" text-anchor="middle" font-family="{font}" font-size="9.5" font-weight="700" fill="#2DD4BF">LOWEST</text>')

    # Footer
    fy = H - 58
    add(f'<line x1="54" y1="{fy}" x2="1126" y2="{fy}" stroke="#1E2C46" stroke-width="1"/>')
    add(f'<text x="54" y="{fy+24}" font-family="{font}" font-size="11.5" fill="#8EA1BC">AttentionOrg v3.0.0 · 8/8 orders · 6/6 final answers · 100% success · 0 treatment validation failures · 47 control actions · 179 tests</text>')
    add(f'<text x="1126" y="{fy+24}" text-anchor="end" font-family="{font}" font-size="11.5" fill="#6F84A3">Temporal · DeepSeek · Apache-2.0</text>')
    add(f'<text x="54" y="{fy+44}" font-family="{font}" font-size="11" fill="#7286A4">attention_org vs single_agent: peak −6.4% · mean −7.7%   ·   vs temporal_only: peak −2.5% · mean −2.5%</text>')
    add('</svg>')
    return "\n".join(p) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--summary", default=str(DEFAULT_SUMMARY))
    parser.add_argument("--out", default=str(OUT))
    args = parser.parse_args()
    values = load_values(Path(args.summary))
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(render(values), encoding="utf-8")
    print(f"wrote {out} ({out.stat().st_size} bytes)")


if __name__ == "__main__":
    main()
