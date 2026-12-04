from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from telemetry_core.config.models import PolicySpec, ThresholdRuleSpec
from telemetry_core.contracts.outcomes import AlertEvent, ChannelLiveness, IngestionOutcome


@dataclass
class _CounterState:
    consecutive: int = 0
    active_alert_id: str | None = None
    triggered_at: datetime | None = None


def _check_threshold(rule: ThresholdRuleSpec, value: Any) -> bool:
    if rule.equals_value is not None:
        return value == rule.equals_value
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return False
    num = float(value)
    if rule.min_value is not None and num < rule.min_value:
        return True
    if rule.max_value is not None and num > rule.max_value:
        return True
    return False


class RulesEvaluator:
    def __init__(self, policy: PolicySpec) -> None:
        self._policy = policy
        self._counters: dict[tuple[str, str, str], _CounterState] = {}
        self.liveness_states: dict[tuple[str, str], ChannelLiveness] = {}

    def evaluate_outcome(self, outcome: IngestionOutcome) -> tuple[ChannelLiveness | None, list[AlertEvent]]:
        if outcome.status != "accepted" or outcome.device_id is None or outcome.channel is None:
            return None, []
        event_ts = outcome.event_timestamp or outcome.received_at
        if event_ts.tzinfo is None:
            event_ts = event_ts.replace(tzinfo=timezone.utc)
        alerts: list[AlertEvent] = []
        key = (outcome.device_id, outcome.channel)
        prev = self.liveness_states.get(key)
        stale_flag = False
        if prev is not None and prev.last_seen_at is not None:
            for srule in self._policy.staleness:
                if srule.channel == outcome.channel:
                    gap = (outcome.received_at - prev.last_seen_at).total_seconds()
                    if gap > srule.stale_after_seconds:
                        stale_flag = True
        liveness = ChannelLiveness(
            device_id=outcome.device_id,
            channel=outcome.channel,
            last_seen_at=outcome.received_at,
            is_stale=stale_flag,
        )
        self.liveness_states[key] = liveness

        for rule in self._policy.thresholds:
            if rule.channel != outcome.channel:
                continue
            if rule.device_id is not None and rule.device_id != outcome.device_id:
                continue
            rkey = (rule.rule_id, outcome.device_id, outcome.channel)
            st = self._counters.setdefault(rkey, _CounterState())
            if _check_threshold(rule, outcome.normalized_value):
                st.consecutive += 1
                if st.active_alert_id is None and st.consecutive >= rule.min_consecutive_breaches:
                    aid = hashlib.sha256(f"{rkey}:{event_ts.isoformat()}".encode("utf-8")).hexdigest()[:16]
                    st.active_alert_id = aid
                    st.triggered_at = event_ts
                    alerts.append(
                        AlertEvent(
                            alert_id=aid,
                            rule_id=rule.rule_id,
                            rule_kind="threshold",
                            device_id=outcome.device_id,
                            channel=outcome.channel,
                            state="active",
                            severity=rule.severity,
                            triggered_at=event_ts,
                            value=outcome.normalized_value,
                            message=f"threshold '{rule.rule_id}' breached",
                        )
                    )
            else:
                if st.active_alert_id is not None and st.triggered_at is not None:
                    alerts.append(
                        AlertEvent(
                            alert_id=st.active_alert_id,
                            rule_id=rule.rule_id,
                            rule_kind="threshold",
                            device_id=outcome.device_id,
                            channel=outcome.channel,
                            state="recovered",
                            severity=rule.severity,
                            triggered_at=st.triggered_at,
                            resolved_at=event_ts,
                            value=outcome.normalized_value,
                            message=f"threshold '{rule.rule_id}' recovered",
                        )
                    )
                st.consecutive = 0
                st.active_alert_id = None
                st.triggered_at = None

        return liveness, alerts
