from __future__ import annotations

import unittest
from datetime import datetime, timezone
from pathlib import Path

from telemetry_core.config.loader import ConfigCatalog
from telemetry_core.mapping.mapper import PayloadMapper
from telemetry_core.pipeline.processor import TelemetryValidator
from pydantic import ValidationError
from telemetry_core.config.models import ChannelSpec, DeviceProfile, SignalSpec, UnitConversionRule, UnitRegistryConfig
from telemetry_core.pipeline.units import CompiledUnitConverter, UnitConversionError

CONFIG_ROOT = Path(__file__).resolve().parents[2] / "config"


class TestMappingAndPipeline(unittest.TestCase):
    def setUp(self) -> None:
        self.catalog = ConfigCatalog(config_root=CONFIG_ROOT)
        self.profiles = {pid: self.catalog.get_profile(pid) for pid in self.catalog.list_profiles()}
        self.policy = self.catalog.get_policy("cold_storage_policy")
        self.units = CompiledUnitConverter(self.catalog.get_unit_registry("units"))
        self.validator = TelemetryValidator(
            profiles=self.profiles,
            policy=self.policy,
            unit_converter=self.units,
        )
        self.mapper = PayloadMapper()

    def test_vendor_payload_multi_reading_expansion_and_unit_conversion(self) -> None:
        source = self.catalog.get_source("cold_storage_vendor")
        vendor_payload = {
            "message_id": "msg-42",
            "sent_at": "2026-01-01T00:00:00Z",
            "device": {"id": "cold-unit-01", "fw": "2.1.0"},
            "metrics": {"temp_f": 41.0, "rh": 55.0, "rh_unit": "%"},
        }
        mapped = self.mapper.map_payload(vendor_payload, source=source)
        self.assertEqual(len(mapped), 2)
        self.assertEqual(mapped[0]["event_id"], "msg-42:temperature")
        self.assertEqual(mapped[1]["event_id"], "msg-42:humidity")
        self.assertEqual(mapped[0]["metadata"]["firmware"], "2.1.0")

        rx = datetime(2026, 1, 1, 0, 0, 2, tzinfo=timezone.utc)
        temp_outcome = self.validator.validate(mapped[0], received_at=rx)
        self.assertEqual(temp_outcome.status, "accepted")
        self.assertEqual(temp_outcome.original_value, 41.0)
        self.assertEqual(temp_outcome.original_unit, "degF")
        self.assertEqual(temp_outcome.normalized_value, 5.0)
        self.assertEqual(temp_outcome.normalized_unit, "degC")
        self.assertIn("unit_converted", temp_outcome.quality_flags)
        self.assertIn("valid", temp_outcome.quality_flags)

        rh_outcome = self.validator.validate(mapped[1], received_at=rx)
        self.assertEqual(rh_outcome.status, "accepted")
        self.assertEqual(rh_outcome.normalized_value, 55.0)
        self.assertEqual(rh_outcome.normalized_unit, "pct_rh")

    def test_duplicate_vs_conflict_detection(self) -> None:
        rx = datetime(2026, 1, 1, 0, 0, 2, tzinfo=timezone.utc)
        base = {
            "event_id": "evt-dup-1",
            "device_id": "cold-unit-01",
            "channel": "temperature",
            "value": 4.5,
            "unit": "degC",
            "timestamp": "2026-01-01T00:00:00Z",
            "metadata": {"profile_id": "cold_storage", "facility": "warehouse-a", "zone": "chilled-1"},
        }
        first = self.validator.validate(base, received_at=rx, source_id="http_ingest")
        self.assertEqual(first.status, "accepted")
        self.assertEqual(first.source_id, "http_ingest")

        dup = self.validator.validate(
            base,
            received_at=rx,
            existing_fingerprint=first.fingerprint,
            source_id="mqtt_ingest",
        )
        self.assertEqual(dup.status, "duplicate")
        self.assertEqual(dup.source_id, "mqtt_ingest")

        changed_value = {**base, "value": 9.9}
        conflict_val = self.validator.validate(changed_value, received_at=rx, existing_fingerprint=first.fingerprint)
        self.assertEqual(conflict_val.status, "conflict")
        self.assertIn("conflicting", conflict_val.rejection_reason or "")

        changed_zone = {**base, "metadata": {**base["metadata"], "zone": "frozen-2"}}
        conflict_meta = self.validator.validate(changed_zone, received_at=rx, existing_fingerprint=first.fingerprint)
        self.assertEqual(conflict_meta.status, "conflict")

    def test_boolean_enum_and_malformed_validation(self) -> None:
        rx = datetime(2026, 1, 1, 0, 0, 2, tzinfo=timezone.utc)
        ok_bool = self.validator.validate(
            {
                "event_id": "b-1",
                "device_id": "hvac-01",
                "channel": "door_open",
                "value": True,
                "timestamp": "2026-01-01T00:00:00Z",
                "metadata": {"profile_id": "door_and_hvac"},
            },
            received_at=rx,
        )
        self.assertEqual(ok_bool.status, "accepted")

        bad_enum = self.validator.validate(
            {
                "event_id": "e-1",
                "device_id": "hvac-01",
                "channel": "compressor_mode",
                "value": "turbo",
                "timestamp": "2026-01-01T00:00:00Z",
                "metadata": {"profile_id": "door_and_hvac"},
            },
            received_at=rx,
        )
        self.assertEqual(bad_enum.status, "rejected")
        self.assertIn("enum", bad_enum.rejection_reason or "")

        bad_unit = self.validator.validate(
            {
                "event_id": "u-1",
                "device_id": "cold-unit-01",
                "channel": "temperature",
                "value": 10.0,
                "unit": "bar",
                "timestamp": "2026-01-01T00:00:00Z",
                "metadata": {"profile_id": "cold_storage"},
            },
            received_at=rx,
        )
        self.assertEqual(bad_unit.status, "rejected")
        self.assertIn("cannot convert", bad_unit.rejection_reason or "")

        bad_type = self.validator.validate(
            {
                "event_id": "t-1",
                "device_id": "cold-unit-01",
                "channel": "temperature",
                "value": "sensor_err",
                "unit": "degC",
                "timestamp": "2026-01-01T00:00:00Z",
                "metadata": {"profile_id": "cold_storage"},
            },
            received_at=rx,
        )
        self.assertEqual(bad_type.status, "rejected")
        self.assertIn("numeric", bad_type.rejection_reason or "")


    def test_canonical_unit_allowlist_and_aliases(self) -> None:
        rx = datetime(2026, 1, 1, 0, 0, 2, tzinfo=timezone.utc)
        alias_outcome = self.validator.validate(
            {
                "event_id": "alias-1",
                "device_id": "cold-unit-01",
                "channel": "temperature",
                "value": 6.0,
                "unit": "°C",
                "timestamp": "2026-01-01T00:00:00Z",
                "metadata": {"profile_id": "cold_storage"},
            },
            received_at=rx,
        )
        self.assertEqual(alias_outcome.status, "accepted")
        self.assertEqual(alias_outcome.normalized_value, 6.0)
        self.assertEqual(alias_outcome.normalized_unit, "degC")
        self.assertIn("unit_converted", alias_outcome.quality_flags)

        bad_profile = DeviceProfile(
            version="1.0",
            profile_id="custom_sensor",
            channels=[
                ChannelSpec(
                    name="temp",
                    unit="deg Kartik",
                    sampling_interval_seconds=5.0,
                    signal=SignalSpec(kind="constant", params={"baseline": 4.0}),
                )
            ],
        )
        with self.assertRaises(UnitConversionError):
            self.units.validate_profiles({"custom_sensor": bad_profile})

        with self.assertRaises(ValidationError):
            UnitRegistryConfig(
                version="1.0",
                canonical_units=["degC"],
                conversions=[UnitConversionRule(from_unit="deg Kartik", to_unit="degX", scale=1.0)],
            )

if __name__ == "__main__":
    unittest.main()
