from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from telemetry_core.contracts.outcomes import AlertEvent, ChannelLiveness, IngestionOutcome
from telemetry_core.rules.evaluator import BreachState

_MIGRATIONS: list[tuple[int, str]] = [
    (
        1,
        """
        CREATE TABLE IF NOT EXISTS schema_migrations (
            version INTEGER PRIMARY KEY,
            applied_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS telemetry_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_id TEXT,
            device_id TEXT,
            channel TEXT,
            status TEXT NOT NULL,
            original_value TEXT,
            original_unit TEXT,
            normalized_value TEXT,
            normalized_unit TEXT,
            event_timestamp TEXT,
            received_at TEXT NOT NULL,
            retained INTEGER NOT NULL DEFAULT 0,
            quality_flags TEXT NOT NULL,
            rejection_reason TEXT,
            fingerprint TEXT,
            metadata TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_events_event_id ON telemetry_events(event_id);
        CREATE INDEX IF NOT EXISTS idx_events_device_channel ON telemetry_events(device_id, channel, event_timestamp);

        CREATE TABLE IF NOT EXISTS event_fingerprints (
            event_id TEXT PRIMARY KEY,
            fingerprint TEXT NOT NULL,
            first_received_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS channel_liveness (
            device_id TEXT NOT NULL,
            channel TEXT NOT NULL,
            last_event_time TEXT,
            last_receipt_time TEXT,
            last_valid_reading_time TEXT,
            is_stale INTEGER NOT NULL DEFAULT 0,
            stale_since TEXT,
            stale_alert_id TEXT,
            stale_triggered_at TEXT,
            PRIMARY KEY (device_id, channel)
        );

        CREATE TABLE IF NOT EXISTS alerts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            alert_id TEXT NOT NULL,
            rule_id TEXT NOT NULL,
            rule_kind TEXT NOT NULL,
            device_id TEXT NOT NULL,
            channel TEXT NOT NULL,
            state TEXT NOT NULL,
            severity TEXT NOT NULL,
            triggered_at TEXT NOT NULL,
            resolved_at TEXT,
            value TEXT,
            message TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_alerts_device_channel ON alerts(device_id, channel, triggered_at);

        CREATE TABLE IF NOT EXISTS breach_state (
            rule_id TEXT NOT NULL,
            device_id TEXT NOT NULL,
            channel TEXT NOT NULL,
            breach_started_at TEXT,
            active_alert_id TEXT,
            active_triggered_at TEXT,
            PRIMARY KEY (rule_id, device_id, channel)
        );
        """,
    ),
    (
        2,
        """
        ALTER TABLE telemetry_events ADD COLUMN source_id TEXT;
        """,
    ),
]


def _dump_dt(value: datetime | None) -> str | None:
    if value is None:
        return None
    utc = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    return utc.isoformat().replace("+00:00", "Z")


def _load_dt(raw: str | None) -> datetime | None:
    if raw is None:
        return None
    return datetime.fromisoformat(raw.replace("Z", "+00:00"))


def _dump_json(value: Any) -> str:
    return json.dumps(value)


def _load_json(raw: str | None) -> Any:
    if raw is None:
        return None
    return json.loads(raw)


class SqliteTelemetryStore:
    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self._db_path = str(db_path)
        if self._db_path != ":memory:" and not self._db_path.startswith("file:"):
            Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(self._db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self.migrate()

    def migrate(self) -> None:
        with self._lock:
            self._conn.execute(
                "CREATE TABLE IF NOT EXISTS schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL)"
            )
            applied = {
                row["version"]
                for row in self._conn.execute("SELECT version FROM schema_migrations").fetchall()
            }
            for version, sql in _MIGRATIONS:
                if version in applied:
                    continue
                self._conn.executescript(sql)
                self._conn.execute(
                    "INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)",
                    (version, _dump_dt(datetime.now(timezone.utc))),
                )
            self._conn.commit()

    def get_fingerprint(self, event_id: str) -> str | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT fingerprint FROM event_fingerprints WHERE event_id = ?",
                (event_id,),
            ).fetchone()
            return str(row["fingerprint"]) if row is not None else None

    def record_outcome(self, outcome: IngestionOutcome) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO telemetry_events (
                    event_id, source_id, device_id, channel, status,
                    original_value, original_unit, normalized_value, normalized_unit,
                    event_timestamp, received_at, retained,
                    quality_flags, rejection_reason, fingerprint, metadata
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    outcome.event_id,
                    outcome.source_id,
                    outcome.device_id,
                    outcome.channel,
                    outcome.status,
                    _dump_json(outcome.original_value),
                    outcome.original_unit,
                    _dump_json(outcome.normalized_value),
                    outcome.normalized_unit,
                    _dump_dt(outcome.event_timestamp),
                    _dump_dt(outcome.received_at),
                    int(outcome.retained),
                    _dump_json(outcome.quality_flags),
                    outcome.rejection_reason,
                    outcome.fingerprint,
                    _dump_json(outcome.metadata),
                ),
            )
            if outcome.status == "accepted" and outcome.event_id and outcome.fingerprint:
                self._conn.execute(
                    """
                    INSERT OR IGNORE INTO event_fingerprints (event_id, fingerprint, first_received_at)
                    VALUES (?, ?, ?)
                    """,
                    (outcome.event_id, outcome.fingerprint, _dump_dt(outcome.received_at)),
                )
            self._conn.commit()

    def upsert_liveness(
        self,
        liveness: ChannelLiveness,
        stale_alert: tuple[str, datetime] | None = None,
    ) -> None:
        stale_id = stale_alert[0] if stale_alert is not None else None
        stale_ts = _dump_dt(stale_alert[1]) if stale_alert is not None else None
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO channel_liveness (
                    device_id, channel, last_event_time, last_receipt_time,
                    last_valid_reading_time, is_stale, stale_since,
                    stale_alert_id, stale_triggered_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(device_id, channel) DO UPDATE SET
                    last_event_time = excluded.last_event_time,
                    last_receipt_time = excluded.last_receipt_time,
                    last_valid_reading_time = excluded.last_valid_reading_time,
                    is_stale = excluded.is_stale,
                    stale_since = excluded.stale_since,
                    stale_alert_id = excluded.stale_alert_id,
                    stale_triggered_at = excluded.stale_triggered_at
                """,
                (
                    liveness.device_id,
                    liveness.channel,
                    _dump_dt(liveness.last_event_time),
                    _dump_dt(liveness.last_receipt_time),
                    _dump_dt(liveness.last_valid_reading_time),
                    int(liveness.is_stale),
                    _dump_dt(liveness.stale_since),
                    stale_id,
                    stale_ts,
                ),
            )
            self._conn.commit()

    def record_alert(self, alert: AlertEvent) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO alerts (
                    alert_id, rule_id, rule_kind, device_id, channel,
                    state, severity, triggered_at, resolved_at, value, message
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    alert.alert_id,
                    alert.rule_id,
                    alert.rule_kind,
                    alert.device_id,
                    alert.channel,
                    alert.state,
                    alert.severity,
                    _dump_dt(alert.triggered_at),
                    _dump_dt(alert.resolved_at),
                    _dump_json(alert.value),
                    alert.message,
                ),
            )
            self._conn.commit()

    def save_breach_states(self, states: dict[tuple[str, str, str], BreachState]) -> None:
        with self._lock:
            for (rule_id, device_id, channel), state in states.items():
                self._conn.execute(
                    """
                    INSERT INTO breach_state (
                        rule_id, device_id, channel,
                        breach_started_at, active_alert_id, active_triggered_at
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(rule_id, device_id, channel) DO UPDATE SET
                        breach_started_at = excluded.breach_started_at,
                        active_alert_id = excluded.active_alert_id,
                        active_triggered_at = excluded.active_triggered_at
                    """,
                    (
                        rule_id,
                        device_id,
                        channel,
                        _dump_dt(state.breach_started_at),
                        state.active_alert_id,
                        _dump_dt(state.active_triggered_at),
                    ),
                )
            self._conn.commit()

    def load_breach_states(self) -> dict[tuple[str, str, str], BreachState]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM breach_state").fetchall()
        return {
            (row["rule_id"], row["device_id"], row["channel"]): BreachState(
                breach_started_at=_load_dt(row["breach_started_at"]),
                active_alert_id=row["active_alert_id"],
                active_triggered_at=_load_dt(row["active_triggered_at"]),
            )
            for row in rows
        }

    def load_liveness_states(
        self,
    ) -> tuple[dict[tuple[str, str], ChannelLiveness], dict[tuple[str, str], tuple[str, datetime]]]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM channel_liveness").fetchall()
        liveness_map: dict[tuple[str, str], ChannelLiveness] = {}
        stale_alerts: dict[tuple[str, str], tuple[str, datetime]] = {}
        for row in rows:
            key = (row["device_id"], row["channel"])
            liveness_map[key] = ChannelLiveness(
                device_id=row["device_id"],
                channel=row["channel"],
                last_event_time=_load_dt(row["last_event_time"]),
                last_receipt_time=_load_dt(row["last_receipt_time"]),
                last_valid_reading_time=_load_dt(row["last_valid_reading_time"]),
                is_stale=bool(row["is_stale"]),
                stale_since=_load_dt(row["stale_since"]),
            )
            if row["stale_alert_id"] and row["stale_triggered_at"]:
                stale_ts = _load_dt(row["stale_triggered_at"])
                if stale_ts is not None:
                    stale_alerts[key] = (row["stale_alert_id"], stale_ts)
        return liveness_map, stale_alerts

    def query_outcomes(
        self,
        device_id: str | None = None,
        channel: str | None = None,
        status: str | None = None,
        limit: int = 500,
        newest_first: bool = False,
    ) -> list[IngestionOutcome]:
        clauses: list[str] = []
        params: list[Any] = []
        if device_id is not None:
            clauses.append("device_id = ?")
            params.append(device_id)
        if channel is not None:
            clauses.append("channel = ?")
            params.append(channel)
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        direction = "DESC" if newest_first else "ASC"
        sql = f"SELECT * FROM telemetry_events {where} ORDER BY id {direction} LIMIT ?"
        params.append(limit)
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        return [
            IngestionOutcome(
                event_id=row["event_id"],
                source_id=row["source_id"],
                device_id=row["device_id"],
                channel=row["channel"],
                status=row["status"],
                original_value=_load_json(row["original_value"]),
                original_unit=row["original_unit"],
                normalized_value=_load_json(row["normalized_value"]),
                normalized_unit=row["normalized_unit"],
                event_timestamp=_load_dt(row["event_timestamp"]),
                received_at=_load_dt(row["received_at"]) or datetime.now(timezone.utc),
                retained=bool(row["retained"]),
                quality_flags=_load_json(row["quality_flags"]) or [],
                rejection_reason=row["rejection_reason"],
                fingerprint=row["fingerprint"],
                metadata=_load_json(row["metadata"]) or {},
            )
            for row in rows
        ]

    def query_liveness(self, device_id: str | None = None) -> list[ChannelLiveness]:
        sql = "SELECT * FROM channel_liveness"
        params: list[Any] = []
        if device_id is not None:
            sql += " WHERE device_id = ?"
            params.append(device_id)
        sql += " ORDER BY device_id ASC, channel ASC"
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        return [
            ChannelLiveness(
                device_id=row["device_id"],
                channel=row["channel"],
                last_event_time=_load_dt(row["last_event_time"]),
                last_receipt_time=_load_dt(row["last_receipt_time"]),
                last_valid_reading_time=_load_dt(row["last_valid_reading_time"]),
                is_stale=bool(row["is_stale"]),
                stale_since=_load_dt(row["stale_since"]),
            )
            for row in rows
        ]

    def query_alerts(
        self,
        device_id: str | None = None,
        channel: str | None = None,
        limit: int = 500,
        newest_first: bool = False,
    ) -> list[AlertEvent]:
        clauses: list[str] = []
        params: list[Any] = []
        if device_id is not None:
            clauses.append("device_id = ?")
            params.append(device_id)
        if channel is not None:
            clauses.append("channel = ?")
            params.append(channel)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        direction = "DESC" if newest_first else "ASC"
        sql = f"SELECT * FROM alerts {where} ORDER BY id {direction} LIMIT ?"
        params.append(limit)
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        return [
            AlertEvent(
                alert_id=row["alert_id"],
                rule_id=row["rule_id"],
                rule_kind=row["rule_kind"],
                device_id=row["device_id"],
                channel=row["channel"],
                state=row["state"],
                severity=row["severity"],
                triggered_at=_load_dt(row["triggered_at"]) or datetime.now(timezone.utc),
                resolved_at=_load_dt(row["resolved_at"]),
                value=_load_json(row["value"]),
                message=row["message"],
            )
            for row in rows
        ]

    def close(self) -> None:
        with self._lock:
            self._conn.close()
