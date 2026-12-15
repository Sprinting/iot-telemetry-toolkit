from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from telemetry_core.config.models import PolicySpec, StalenessRuleSpec, ThresholdRuleSpec
from telemetry_core.contracts.outcomes import AlertEvent, ChannelLiveness, IngestionOutcome


def _ensure_utc(moment: datetime) -> datetime:
    if moment.tzinfo is None:
        return moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


def _make_alert_id(rule_id: str, device_id: str, channel: str, triggered_at: datetime) -> str:
    raw = f"{rule_id}:{device_id}:{channel}:{triggered_at.isoformat()}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


def _is_breached(rule: ThresholdRuleSpec, value: Any) -> bool:
    if rule.equals_value is not None:
        return value == rule.equals_value
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return False
    numeric = float(value)
    if rule.min_value is not None and numeric < rule.min_value:
        return True
    if rule.max_value is not None and numeric > rule.max_value:
        return True
    return False


@dataclass
class BreachState:
    breach_started_at: datetime | None = None
    active_alert_id: str | None = None
    active_triggered_at: datetime | None = None
    last_evaluated_event_time: datetime | None = None


class RulesEvaluator:
    def __init__(
        self,
        policy: PolicySpec,
        breach_states: dict[tuple[str, str, str], BreachState] | None = None,
        liveness_states: dict[tuple[str, str], ChannelLiveness] | None = None,
        stale_alert_ids: dict[tuple[str, str], tuple[str, datetime]] | None = None,
    ) -> None:
        self._policy = policy
        self.breach_states: dict[tuple[str, str, str], BreachState] = dict(breach_states or {})
        self.liveness_states: dict[tuple[str, str], ChannelLiveness] = dict(liveness_states or {})
        self.stale_alert_ids: dict[tuple[str, str], tuple[str, datetime]] = dict(stale_alert_ids or {})

    def _matching_staleness_rule(self, device_id: str, channel: str) -> StalenessRuleSpec | None:
        for rule in self._policy.staleness:
            if rule.channel == channel and rule.device_id == device_id:
                return rule
        for rule in self._policy.staleness:
            if rule.channel == channel and rule.device_id is None:
                return rule
        return None

    def evaluate_outcome(self, outcome: IngestionOutcome) -> tuple[ChannelLiveness | None, list[AlertEvent]]:
        if (
            outcome.status != "accepted"
            or outcome.device_id is None
            or outcome.channel is None
            or outcome.event_timestamp is None
        ):
            return None, []

        event_time = _ensure_utc(outcome.event_timestamp)
        received_time = _ensure_utc(outcome.received_at)
        alerts: list[AlertEvent] = []
        updated_liveness: ChannelLiveness | None = None

        if not outcome.retained:
            liveness_key = (outcome.device_id, outcome.channel)
            current = self.liveness_states.get(liveness_key) or ChannelLiveness(
                device_id=outcome.device_id,
                channel=outcome.channel,
            )
            last_event = (
                event_time
                if current.last_event_time is None
                else max(_ensure_utc(current.last_event_time), event_time)
            )
            last_valid = current.last_valid_reading_time
            is_stale = current.is_stale
            stale_since = current.stale_since

            if "valid" in outcome.quality_flags:
                last_valid = received_time
                if is_stale:
                    is_stale = False
                    stale_since = None
                    active_stale = self.stale_alert_ids.pop(liveness_key, None)
                    rule = self._matching_staleness_rule(outcome.device_id, outcome.channel)
                    if active_stale is not None:
                        alert_id, triggered_at = active_stale
                        alerts.append(
                            AlertEvent(
                                alert_id=alert_id,
                                rule_id=f"staleness:{outcome.channel}",
                                rule_kind="staleness",
                                device_id=outcome.device_id,
                                channel=outcome.channel,
                                state="recovered",
                                severity=rule.severity if rule is not None else "warning",
                                triggered_at=triggered_at,
                                resolved_at=received_time,
                                value=outcome.normalized_value,
                                message=f"channel '{outcome.channel}' recovered from stale state",
                            )
                        )

            updated_liveness = ChannelLiveness(
                device_id=outcome.device_id,
                channel=outcome.channel,
                last_event_time=last_event,
                last_receipt_time=received_time,
                last_valid_reading_time=last_valid,
                is_stale=is_stale,
                stale_since=stale_since,
            )
            self.liveness_states[liveness_key] = updated_liveness

        for rule in self._policy.thresholds:
            if rule.channel != outcome.channel:
                continue
            if rule.device_id is not None and rule.device_id != outcome.device_id:
                continue

            key = (rule.rule_id, outcome.device_id, outcome.channel)
            state = self.breach_states.setdefault(key, BreachState())
            if state.last_evaluated_event_time is not None and event_time < state.last_evaluated_event_time:
                continue
            state.last_evaluated_event_time = event_time
            if _is_breached(rule, outcome.normalized_value):
                if state.breach_started_at is None:
                    state.breach_started_at = event_time
                elapsed = (event_time - state.breach_started_at).total_seconds()
                if state.active_alert_id is None and elapsed >= rule.sustained_seconds:
                    alert_id = _make_alert_id(rule.rule_id, outcome.device_id, outcome.channel, event_time)
                    state.active_alert_id = alert_id
                    state.active_triggered_at = event_time
                    alerts.append(
                        AlertEvent(
                            alert_id=alert_id,
                            rule_id=rule.rule_id,
                            rule_kind="threshold",
                            device_id=outcome.device_id,
                            channel=outcome.channel,
                            state="active",
                            severity=rule.severity,
                            triggered_at=event_time,
                            value=outcome.normalized_value,
                            message=f"rule '{rule.rule_id}' breached on {outcome.device_id}/{outcome.channel} (value={outcome.normalized_value})",
                        )
                    )
            else:
                if state.active_alert_id is not None and state.active_triggered_at is not None:
                    alerts.append(
                        AlertEvent(
                            alert_id=state.active_alert_id,
                            rule_id=rule.rule_id,
                            rule_kind="threshold",
                            device_id=outcome.device_id,
                            channel=outcome.channel,
                            state="recovered",
                            severity=rule.severity,
                            triggered_at=state.active_triggered_at,
                            resolved_at=event_time,
                            value=outcome.normalized_value,
                            message=f"rule '{rule.rule_id}' recovered on {outcome.device_id}/{outcome.channel} (value={outcome.normalized_value})",
                        )
                    )
                state.breach_started_at = None
                state.active_alert_id = None
                state.active_triggered_at = None

        return updated_liveness, alerts

    def check_staleness(self, now: datetime) -> tuple[list[ChannelLiveness], list[AlertEvent]]:
        now_utc = _ensure_utc(now)
        updated: list[ChannelLiveness] = []
        alerts: list[AlertEvent] = []

        for key, liveness in list(self.liveness_states.items()):
            device_id, channel = key
            rule = self._matching_staleness_rule(device_id, channel)
            if rule is None or liveness.is_stale or liveness.last_valid_reading_time is None:
                continue
            age = (now_utc - _ensure_utc(liveness.last_valid_reading_time)).total_seconds()
            if age > rule.stale_after_seconds:
                stale_liveness = liveness.model_copy(
                    update={"is_stale": True, "stale_since": now_utc}
                )
                self.liveness_states[key] = stale_liveness
                updated.append(stale_liveness)
                rule_id = f"staleness:{channel}"
                alert_id = _make_alert_id(rule_id, device_id, channel, now_utc)
                self.stale_alert_ids[key] = (alert_id, now_utc)
                alerts.append(
                    AlertEvent(
                        alert_id=alert_id,
                        rule_id=rule_id,
                        rule_kind="staleness",
                        device_id=device_id,
                        channel=channel,
                        state="active",
                        severity=rule.severity,
                        triggered_at=now_utc,
                        message=f"channel '{channel}' on '{device_id}' stale for {round(age, 2)}s",
                    )
                )

        return updated, alerts
