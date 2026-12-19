"""Render a completed lab run without printing authentication headers or bodies."""

import json
import sys
from pathlib import Path


def render(report):
    if not report.get("complete") or not all(case["ok"] for case in report["cases"]):
        raise ValueError("not a completed validation run")
    cases = report["cases"]
    steps = [step for case in cases for step in case["result"]["steps"]]
    effects = [effect for step in steps for effect in step["effects"]]
    chains = report["chains"]
    messages = [message for chain in chains.values() for message in chain]
    server = report["after"]
    lines = [
        f"# Ticket commerce · {report['project']}",
        f"{report['started']} — {report['ended']}",
        f"QA-MCP {server['version']} · `{server['source_fingerprint']}` · "
        f"restarted at {server['started_at']} · degraded watchers: {len(server['degraded'])}",
        f"{len(cases)} scenario verdicts matched expectations; {len(steps)} HTTP steps; "
        f"{len(effects)} effect checks including "
        f"{sum(e['expectation'].startswith('probe ') for e in effects)} SQL probes.",
        f"{len(messages)} business messages across {len(chains)} orders. "
        f"{sum(len(m['acks']) for m in messages)} consumer inbox + ACK cross-checks. "
        "Replay and poison messages are separate.",
        "Durations include observation windows and SQL polling. The API time is per request.",
    ]
    for case in cases:
        result = case["result"]
        lines.append(
            f"## {case['name']} · expected {case['expected']} · "
            f"actual {case['actual']} · {result['duration_ms']:.0f} ms"
        )
        plan = case["plan"]
        for step, spec in zip(
            result["steps"], plan["steps"] + plan.get("teardown", []), strict=True
        ):
            expect = spec["expect"]
            lines.append(f"### {step['name']} · {step['verdict']}")
            lines.append(
                f"`{spec['call']}` · expected {expect['status']}, "
                f"received {step['status']} · {step['elapsed_ms']:.1f} ms · "
                f"trace `{step['trace_id']}`"
            )
            if step["stages"]:
                lines.append(" · ".join(f"{k}: {v}" for k, v in step["stages"].items()))
            for effect in step["effects"]:
                detail = effect["matched"] or effect["near_misses"]
                lines.append(
                    f"- {effect['expectation']}: "
                    f"{'met' if effect['met'] else 'unmet'} "
                    f"{', '.join(detail)} {effect['correlation']}".rstrip()
                )
            for failure in step["failures"]:
                lines.append(f"- {failure['kind']}: {failure['detail']}")
    lines.append("## Broker and inbox reconciliation")
    for oid, chain in chains.items():
        lines.append(f"### Order `{oid}`")
        for msg in chain:
            receipts = ", ".join(
                f"{name} (floor {a['floor']}, delivery {a['attempts']})"
                for name, a in msg["acks"].items()
            )
            lines.append(
                f"- {msg['seq']} · {msg['publisher']} → ticket.{msg['subject']} → {receipts}"
            )
    lines.append(
        f"Replay sequence: {report['replayed_seq']}. Dead letter: `{report['dead_letter']}`"
    )
    lines.append("## Final independent SQL reads")
    for db, records in report["snapshot"].items():
        lines.append(f"- {db}: `{json.dumps(records)}`")
    return "\n\n".join(lines) + "\n"


if __name__ == "__main__":
    source = Path(sys.argv[1])
    summary = render(json.loads(source.read_text()))
    source.with_name("summary.md").write_text(summary)
    print(summary.split("## ")[0])
