from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from replay.cli import main as replay_main
from replay.fixtures import load_fixture
from replay.runner import ReplayRunner
from telemetry_core.config.loader import ConfigCatalog
from telemetry_core.config.models import AssertionSpec, ExpectedCounts

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG_ROOT = REPO_ROOT / "config"
FIXTURES_ROOT = REPO_ROOT / "fixtures"


class TestReplayCli(unittest.TestCase):
    def test_load_json_jsonl_and_yaml_fixtures(self) -> None:
        json_entries = load_fixture(FIXTURES_ROOT / "sample_telemetry.json")
        self.assertEqual(len(json_entries), 7)
        jsonl_entries = load_fixture(FIXTURES_ROOT / "vendor_payloads.jsonl")
        self.assertEqual(len(jsonl_entries), 2)
        self.assertEqual(jsonl_entries[0].source_id, "cold_storage_vendor")

        with tempfile.TemporaryDirectory() as tmp_dir:
            yaml_path = Path(tmp_dir) / "sample.yaml"
            yaml_path.write_text(
                "events:\n"
                "  - offset_seconds: 0.0\n"
                "    payload:\n"
                "      event_id: y-1\n"
                "      device_id: cold-unit-01\n"
                "      channel: temperature\n"
                "      value: 4.5\n"
                "      unit: degC\n"
                "      timestamp: '2026-01-01T00:00:00Z'\n"
                "      metadata: {profile_id: cold_storage}\n",
                encoding="utf-8",
            )
            yaml_entries = load_fixture(yaml_path)
            self.assertEqual(len(yaml_entries), 1)
            self.assertEqual(yaml_entries[0].payload["event_id"], "y-1")

    def test_cli_http_replay_passes_and_writes_json_report(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            report_path = Path(tmp_dir) / "report.json"
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = replay_main(
                    [
                        "--fixture",
                        str(FIXTURES_ROOT / "sample_telemetry.json"),
                        "--assertion",
                        "cold_storage_replay",
                        "--config-root",
                        str(CONFIG_ROOT),
                        "--transport",
                        "http",
                        "--json-out",
                        str(report_path),
                    ]
                )
            self.assertEqual(rc, 0)
            self.assertIn("[PASS]", buf.getvalue())
            saved = json.loads(report_path.read_text(encoding="utf-8"))
            self.assertTrue(saved["passed"])
            self.assertEqual(saved["counts"]["accepted"], 5)
            self.assertEqual(saved["counts"]["duplicates"], 1)
            self.assertEqual(saved["counts"]["rejected"], 1)

    def test_vendor_jsonl_replay_equivalent_over_http_and_mqtt(self) -> None:
        catalog = ConfigCatalog(config_root=CONFIG_ROOT)
        assertion = catalog.get_assertion("vendor_replay")
        entries = load_fixture(FIXTURES_ROOT / "vendor_payloads.jsonl")
        runner = ReplayRunner(config_root=CONFIG_ROOT)

        http_report = runner.run(entries=entries, assertion=assertion, transport="http")
        mqtt_report = runner.run(entries=entries, assertion=assertion, transport="mqtt")
        self.assertTrue(http_report.passed)
        self.assertTrue(mqtt_report.passed)
        self.assertEqual(http_report.counts, mqtt_report.counts)

    def test_cli_returns_nonzero_on_failed_assertion(self) -> None:
        entries = load_fixture(FIXTURES_ROOT / "vendor_payloads.jsonl")
        bad_assertion = AssertionSpec(
            version="1.0",
            assertion_id="expect_too_many",
            counts=ExpectedCounts(accepted=99),
        )
        runner = ReplayRunner(config_root=CONFIG_ROOT)
        report = runner.run(entries=entries, assertion=bad_assertion, transport="http")
        self.assertFalse(report.passed)
        self.assertEqual(report.checks[0].name, "count.accepted")
        self.assertFalse(report.checks[0].passed)

    def test_remote_mqtt_without_target_url_raises(self) -> None:
        catalog = ConfigCatalog(config_root=Path("config"))
        assertion = catalog.get_assertion("vendor_replay")
        entries = load_fixture(Path("fixtures/vendor_payloads.jsonl"))
        runner = ReplayRunner(config_root=Path("config"), mqtt_host="localhost")
        with self.assertRaises(ValueError):
            runner.run(entries=entries, assertion=assertion, transport="mqtt")

    def test_unexpected_alert_fails_unless_allowed(self) -> None:
        from datetime import datetime, timezone
        from replay.assertions.evaluator import evaluate_assertions
        from telemetry_core.config.models import AssertionSpec
        from telemetry_core.contracts.outcomes import AlertEvent

        alert = AlertEvent(
            alert_id="a1",
            rule_id="temp_high",
            rule_kind="threshold",
            device_id="cold-01",
            channel="temperature",
            state="active",
            severity="critical",
            triggered_at=datetime(2026, 1, 1, 0, 1, 0, tzinfo=timezone.utc),
            value=12.0,
            message="breach",
        )
        strict_spec = AssertionSpec(
            version="1",
            assertion_id="no_alerts",
            policy_id="cold_storage_policy",
            expected_alerts=[],
        )
        strict_report = evaluate_assertions(strict_spec, outcomes=[], alerts=[alert], transport="http")
        self.assertFalse(strict_report.passed)

        lenient_spec = AssertionSpec(
            version="1",
            assertion_id="allow_extra",
            policy_id="cold_storage_policy",
            expected_alerts=[],
            allow_unexpected_alerts=True,
        )
        lenient_report = evaluate_assertions(lenient_spec, outcomes=[], alerts=[alert], transport="http")
        self.assertTrue(lenient_report.passed)

    def test_remote_poll_waits_for_expected_outcomes(self) -> None:
        from unittest.mock import MagicMock

        runner = ReplayRunner(config_root=CONFIG_ROOT, target_url="http://localhost:8001")
        empty_resp = MagicMock()
        empty_resp.json.return_value = []
        ready_resp = MagicMock()
        ready_resp.json.return_value = [
            {
                "status": "accepted",
                "device_id": "cold-01",
                "channel": "temperature",
                "original_value": 4.0,
                "normalized_value": 4.0,
                "received_at": "2026-01-01T00:00:00+00:00",
            }
        ]
        client = MagicMock()
        client.get.side_effect = [empty_resp, ready_resp]
        items = runner._poll_remote_outcomes(client, expected_min=1, timeout_seconds=1.0, poll_interval=0.01)
        self.assertEqual(len(items), 1)
        self.assertEqual(client.get.call_count, 2)
