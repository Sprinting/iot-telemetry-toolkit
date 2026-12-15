from __future__ import annotations

from datetime import datetime, timezone

from pydantic import BaseModel, Field

from telemetry_core.config.models import AlertTimingAssertion, AssertionSpec
from telemetry_core.contracts.outcomes import AlertEvent, IngestionOutcome


def _ensure_utc(moment: datetime) -> datetime:
    if moment.tzinfo is None:
        return moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


class AssertionCheck(BaseModel):
    name: str
    passed: bool
    expected: str
    actual: str


class ReplayReport(BaseModel):
    assertion_id: str
    transport: str
    passed: bool
    counts: dict[str, int]
    checks: list[AssertionCheck] = Field(default_factory=list)
    outcomes_count: int
    alerts_count: int


def _alert_event_time(alert: AlertEvent) -> datetime:
    if alert.state == "recovered" and alert.resolved_at is not None:
        return _ensure_utc(alert.resolved_at)
    return _ensure_utc(alert.triggered_at)


def _match_alert(
    spec: AlertTimingAssertion,
    alerts: list[AlertEvent],
    origin_utc: datetime,
    used_indices: set[int],
) -> tuple[bool, str]:
    candidates: list[tuple[int, AlertEvent]] = []
    for idx, alert in enumerate(alerts):
        if alert.rule_id != spec.rule_id:
            continue
        if spec.rule_kind is not None and alert.rule_kind != spec.rule_kind:
            continue
        if spec.device_id is not None and alert.device_id != spec.device_id:
            continue
        if spec.channel is not None and alert.channel != spec.channel:
            continue
        if alert.state != spec.state:
            continue
        candidates.append((idx, alert))

    if not candidates:
        return False, "no matching alert found"

    offsets: list[float] = []
    for idx, item in candidates:
        offset = (_alert_event_time(item) - origin_utc).total_seconds()
        offsets.append(offset)
        if idx in used_indices:
            continue
        too_early = spec.min_offset_seconds is not None and offset < spec.min_offset_seconds
        too_late = spec.max_offset_seconds is not None and offset > spec.max_offset_seconds
        if not too_early and not too_late:
            used_indices.add(idx)
            return True, f"matched at offset {round(offset, 2)}s"
    return False, f"matched alert(s) outside window at offsets {[round(v, 2) for v in offsets]}"


def evaluate_assertions(
    spec: AssertionSpec,
    outcomes: list[IngestionOutcome],
    alerts: list[AlertEvent],
    transport: str,
    origin_utc: datetime | None = None,
) -> ReplayReport:
    counts = {
        "accepted": sum(1 for item in outcomes if item.status == "accepted"),
        "duplicates": sum(1 for item in outcomes if item.status == "duplicate"),
        "conflicts": sum(1 for item in outcomes if item.status == "conflict"),
        "rejected": sum(1 for item in outcomes if item.status == "rejected"),
    }
    checks: list[AssertionCheck] = []

    for field_name in ("accepted", "duplicates", "conflicts", "rejected"):
        expected_val = getattr(spec.counts, field_name)
        if expected_val is not None:
            actual_val = counts[field_name]
            checks.append(
                AssertionCheck(
                    name=f"count.{field_name}",
                    passed=actual_val == expected_val,
                    expected=str(expected_val),
                    actual=str(actual_val),
                )
            )

    observed_flags = {flag for item in outcomes for flag in item.quality_flags}
    for flag in spec.required_quality_flags:
        checks.append(
            AssertionCheck(
                name=f"quality_flag.{flag}",
                passed=flag in observed_flags,
                expected=f"contains '{flag}'",
                actual=str(sorted(observed_flags)),
            )
        )

    observed_reasons = [item.rejection_reason for item in outcomes if item.rejection_reason]
    for substring in spec.required_rejection_reasons:
        matched = any(substring in reason for reason in observed_reasons)
        checks.append(
            AssertionCheck(
                name=f"rejection_reason.{substring}",
                passed=matched,
                expected=f"substring '{substring}'",
                actual=str(observed_reasons),
            )
        )

    resolved_origin = (
        _ensure_utc(origin_utc)
        if origin_utc is not None
        else _ensure_utc(spec.origin_utc)
        if spec.origin_utc is not None
        else datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    )
    used_indices: set[int] = set()
    for idx, alert_spec in enumerate(spec.expected_alerts):
        ok, detail = _match_alert(alert_spec, alerts, resolved_origin, used_indices)
        window = f"[{alert_spec.min_offset_seconds}, {alert_spec.max_offset_seconds}]s"
        checks.append(
            AssertionCheck(
                name=f"alert.{idx}.{alert_spec.rule_id}.{alert_spec.state}",
                passed=ok,
                expected=f"{alert_spec.rule_id} ({alert_spec.state}) within {window}",
                actual=detail,
            )
        )

    if not spec.allow_unexpected_alerts:
        unexpected = [
            f"{alert.rule_id}:{alert.state}@{alert.device_id}"
            for idx, alert in enumerate(alerts)
            if idx not in used_indices
        ]
        checks.append(
            AssertionCheck(
                name="alerts.unexpected",
                passed=len(unexpected) == 0,
                expected="0 unexpected alerts",
                actual="none" if not unexpected else ", ".join(unexpected),
            )
        )

    all_passed = all(check.passed for check in checks)
    return ReplayReport(
        assertion_id=spec.assertion_id,
        transport=transport,
        passed=all_passed,
        counts=counts,
        checks=checks,
        outcomes_count=len(outcomes),
        alerts_count=len(alerts),
    )


def format_text_report(report: ReplayReport) -> str:
    status_label = "PASS" if report.passed else "FAIL"
    lines = [
        f"Replay Assertion Report [{status_label}]",
        f"Assertion: {report.assertion_id} | Transport: {report.transport}",
        (
            f"Counts: accepted={report.counts['accepted']} "
            f"duplicates={report.counts['duplicates']} "
            f"conflicts={report.counts['conflicts']} "
            f"rejected={report.counts['rejected']} "
            f"alerts={report.alerts_count}"
        ),
    ]
    for check in report.checks:
        mark = "OK" if check.passed else "FAIL"
        lines.append(f"  [{mark}] {check.name}: expected={check.expected} actual={check.actual}")
    return "\n".join(lines)
