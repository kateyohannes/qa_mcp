"""Group failed steps that differ only by ids, timestamps, or counts."""

import hashlib
import re
from typing import Any

NORMALIZERS: list[tuple[str, str]] = [
    (r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "<uuid>"),
    (r"\b[0-9a-f]{16,}\b", "<hex>"),
    (r"\d{4}-\d{2}-\d{2}[T ][\d:.]+Z?", "<ts>"),
    (r"\b\d+\b", "<n>"),
]


def normalize(message: str) -> str:
    text = message
    for pattern, replacement in NORMALIZERS:
        text = re.sub(pattern, replacement, text, flags=re.IGNORECASE)
    return text


def failure_signature(step: str, kind: str, entity: str, message: str) -> str:
    material = "|".join((step, kind, entity, normalize(message)))
    return hashlib.sha256(material.encode()).hexdigest()[:16]


def group_failures(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Group records that share a signature. Each record needs step, kind, entity, message."""
    grouped: dict[str, dict[str, Any]] = {}
    order: list[str] = []
    for record in records:
        step = str(record.get("step") or "")
        kind = str(record.get("kind") or "")
        entity = str(record.get("entity") or "")
        message = str(record.get("message") or "")
        signature = failure_signature(step, kind, entity, message)
        bucket = grouped.get(signature)
        if bucket is None:
            bucket = {
                "group_id": signature,
                "signature": signature,
                "title": _title(message, 0),
                "count": 0,
                "scenarios": [],
                "first_seen_step": step,
                "example_evidence_ids": [],
            }
            grouped[signature] = bucket
            order.append(signature)
        bucket["count"] = int(bucket["count"]) + 1
        bucket["title"] = _title(message, int(bucket["count"]))
        scenario = str(record.get("scenario") or "")
        scenarios = bucket["scenarios"]
        if isinstance(scenarios, list) and scenario and scenario not in scenarios:
            scenarios.append(scenario)
        evidence_id = str(record.get("evidence_id") or "")
        examples = bucket["example_evidence_ids"]
        if isinstance(examples, list) and evidence_id and len(examples) < 3:
            examples.append(evidence_id)
    return [grouped[signature] for signature in order]


def _title(message: str, count: int) -> str:
    kafka = re.search(r"kafka [^;]+", message)
    text = kafka.group(0) if kafka else message
    return f"{text} ({count} occurrences)"
