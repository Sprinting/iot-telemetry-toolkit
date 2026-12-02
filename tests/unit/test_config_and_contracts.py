from __future__ import annotations

import json
import random
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from pydantic import ValidationError

from simulator.encoders.base import CanonicalPayloadEncoder
from simulator.engine.simulator import SimulationEngine
from simulator.signals.builtins import (
    BooleanStateSignal,
    EnumStateSignal,
    default_signal_registry,
)
from telemetry_core.config.loader import (
    ConfigCatalog,
    ConfigValidationError,
    load_device_profile,
    load_fleet_spec,
    load_scenario_spec,
)
from telemetry_core.config.models import (
    ChannelSpec,
    DeviceProfile,
    FleetMemberSpec,
    FleetSpec,
    ScenarioSpec,
    SignalSpec,
)
from telemetry_core.contracts.telemetry import TelemetryReading, TickContext


def _tick(elapsed: float = 0.0, sequence: int = 1) -> TickContext:
    return TickContext(
        run_id="run-1",
        device_id="dev-01",
        profile_id="door_and_hvac",
        channel="door_open",
        elapsed_seconds=elapsed,
        sequence=sequence,
    )


class TestConfigAndContracts(unittest.TestCase):
    def test_version_required_and_file_scoped_errors(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bad_profile = root / "bad_profile.yaml"
            bad_profile.write_text(
                "profile_id: p1\nchannels:\n  - name: temp\n    sampling_interval_seconds: 5.0\n    signal:\n      kind: constant\n      params:\n        baseline: 1.0\n",
                encoding="utf-8",
            )
            with self.assertRaises(ConfigValidationError) as ctx:
                load_device_profile(bad_profile)
            self.assertIn(str(bad_profile), str(ctx.exception))
            self.assertIn("version", str(ctx.exception))

            bad_fleet = root / "bad_fleet.json"
            bad_fleet.write_text(
                json.dumps({"version": "1.0", "fleet_id": "f1", "members": []}),
                encoding="utf-8",
            )
            with self.assertRaises(ConfigValidationError) as fctx:
                load_fleet_spec(bad_fleet)
            self.assertIn(str(bad_fleet), str(fctx.exception))
            self.assertIn("members", str(fctx.exception))

            bad_scenario = root / "bad_scenario.yaml"
            bad_scenario.write_text(
                'version: "1.0"\nscenario_id: s1\nduration_seconds: -5\n',
                encoding="utf-8",
            )
            with self.assertRaises(ConfigValidationError) as sctx:
                load_scenario_spec(bad_scenario)
            self.assertIn(str(bad_scenario), str(sctx.exception))
            self.assertIn("duration_seconds", str(sctx.exception))

    def test_telemetry_reading_contract_and_timestamp_serialization(self) -> None:
        reading = TelemetryReading(
            event_id="evt-1",
            device_id="dev-01",
            channel="door_open",
            value=True,
            timestamp="2026-01-01T00:00:05Z",
        )
        self.assertIsNone(reading.unit)
        self.assertEqual(reading.timestamp, datetime(2026, 1, 1, 0, 0, 5, tzinfo=timezone.utc))
        dumped = CanonicalPayloadEncoder().encode(reading)
        self.assertEqual(dumped["timestamp"], "2026-01-01T00:00:05Z")
        self.assertEqual(
            set(dumped.keys()),
            {"event_id", "device_id", "channel", "value", "timestamp", "unit", "metadata"},
        )

        with self.assertRaises(ValidationError):
            TelemetryReading(
                event_id="evt-2",
                device_id="dev-01",
                channel="door_open",
                value=True,
                timestamp="not-a-timestamp",
            )

    def test_channel_spec_validation_for_boolean_and_enum(self) -> None:
        bool_ch = ChannelSpec(
            name="door_open",
            value_type="boolean",
            sampling_interval_seconds=5.0,
            signal=SignalSpec(kind="boolean_state"),
        )
        self.assertIsNone(bool_ch.unit)
        self.assertIsNone(bool_ch.precision)

        enum_ch = ChannelSpec(
            name="mode",
            value_type="enum",
            sampling_interval_seconds=5.0,
            allowed_values=["idle", "cooling"],
            signal=SignalSpec(kind="enum_state", params={"values": ["idle", "cooling"]}),
        )
        self.assertEqual(enum_ch.allowed_values, ["idle", "cooling"])

        with self.assertRaises(ValidationError):
            ChannelSpec(
                name="bad_bool",
                value_type="boolean",
                sampling_interval_seconds=5.0,
                valid_min=0.0,
                signal=SignalSpec(kind="boolean_state"),
            )

        with self.assertRaises(ValidationError):
            ChannelSpec(
                name="bad_enum",
                value_type="enum",
                sampling_interval_seconds=5.0,
                signal=SignalSpec(kind="enum_state", params={"values": ["a"]}),
            )

        with self.assertRaises(ValidationError):
            ChannelSpec(
                name="bad_num",
                value_type="numeric",
                sampling_interval_seconds=5.0,
                allowed_values=["a"],
                signal=SignalSpec(kind="constant", params={"baseline": 1.0}),
            )

    def test_boolean_and_enum_builtin_signals_and_streaming(self) -> None:
        registry = default_signal_registry()
        self.assertIn("boolean_state", registry.registered_kinds())
        self.assertIn("enum_state", registry.registered_kinds())

        bool_sig = BooleanStateSignal.from_params({"initial": False, "toggle_every_seconds": 10.0})
        rng = random.Random(1)
        self.assertEqual(
            [bool_sig.sample(_tick(elapsed=t, sequence=i + 1), rng) for i, t in enumerate([0.0, 5.0, 10.0, 20.0])],
            [False, False, True, False],
        )

        enum_sig = EnumStateSignal.from_params({"values": ["idle", "cooling", "defrost"], "mode": "cycle"})
        self.assertEqual(
            [enum_sig.sample(_tick(elapsed=i * 5.0, sequence=i + 1), rng) for i in range(4)],
            ["idle", "cooling", "defrost", "idle"],
        )

        catalog = ConfigCatalog(config_root=Path(__file__).resolve().parents[2] / "config")
        engine = SimulationEngine(catalog=catalog)
        fleet = FleetSpec(
            version="1.0",
            fleet_id="mixed",
            members=[FleetMemberSpec(profile_id="door_and_hvac", device_ids=["HVAC-01"])],
        )
        scenario = ScenarioSpec(
            version="1.0",
            scenario_id="mixed-run",
            seed=7,
            duration_seconds=30.0,
            start_time_utc="2026-01-01T00:00:00Z",
        )
        emissions = list(engine.stream(fleet=fleet, scenario=scenario, run_id="mixed-1"))
        door_values = [e.payload["value"] for e in emissions if e.channel == "door_open"]
        mode_values = [e.payload["value"] for e in emissions if e.channel == "compressor_mode"]
        self.assertTrue(all(isinstance(v, bool) for v in door_values))
        self.assertEqual(mode_values, ["idle", "cooling", "defrost", "idle"])
        self.assertEqual(emissions[0].payload["metadata"]["profile_id"], "door_and_hvac")
        self.assertEqual(emissions[0].payload["metadata"]["sequence"], 1)


if __name__ == "__main__":
    unittest.main()
