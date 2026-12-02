from __future__ import annotations

import random
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from simulator.encoders.base import CanonicalPayloadEncoder
from simulator.engine.simulator import SimulationEngine
from simulator.faults.builtins import default_fault_registry
from simulator.signals.builtins import default_signal_registry
from telemetry_core.config.loader import ConfigCatalog
from telemetry_core.config.models import (
    ChannelSpec,
    DeviceProfile,
    FaultSpec,
    FleetMemberSpec,
    FleetSpec,
    ScenarioSpec,
    SignalSpec,
)
from telemetry_core.contracts.telemetry import ScheduledEmission, TelemetryReading, TickContext


class _StepProxyParams(BaseModel):
    start: float
    increment: float


class _StepProxySignal:
    def __init__(self, params: _StepProxyParams) -> None:
        self._params = params

    @classmethod
    def from_params(cls, raw: dict[str, Any]) -> _StepProxySignal:
        return cls(_StepProxyParams(**raw))

    def sample(self, context: TickContext, rng: random.Random) -> float:
        return self._params.start + (self._params.increment * (context.sequence - 1))


class _TagFault:
    @classmethod
    def from_spec(cls, spec: FaultSpec) -> _TagFault:
        return cls()

    def apply(
        self,
        emissions: list[ScheduledEmission],
        context: TickContext,
        rng: random.Random,
    ) -> list[ScheduledEmission]:
        return [
            item.model_copy(update={"payload": {**item.payload, "custom_tag": f"seq-{context.sequence}"}})
            for item in emissions
        ]


class _CompactVendorEncoder:
    def encode(self, reading: TelemetryReading) -> dict[str, Any]:
        return {
            "id": reading.device_id,
            "k": reading.channel,
            "v": reading.value,
            "u": reading.unit,
            "t": reading.timestamp,
        }


def _write_profile(root: Path, profile: DeviceProfile) -> None:
    profiles_dir = root / "profiles"
    profiles_dir.mkdir(parents=True, exist_ok=True)
    (profiles_dir / f"{profile.profile_id}.json").write_text(profile.model_dump_json(), encoding="utf-8")


class TestDependencyInjectionPlugins(unittest.TestCase):
    def test_custom_signal_fault_encoder_and_canonical_subclass(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            root = Path(tmp_dir)
            _write_profile(
                root,
                DeviceProfile(
                    version="1.0",
                    profile_id="proxy_sensor",
                    channels=[
                        ChannelSpec(
                            name="pressure",
                            unit="bar",
                            sampling_interval_seconds=2.0,
                            valid_min=0.0,
                            valid_max=100.0,
                            signal=SignalSpec(
                                kind="step_proxy",
                                params={"start": 10.0, "increment": 2.5},
                            ),
                        )
                    ],
                ),
            )

            signal_registry = default_signal_registry()
            signal_registry.register("step_proxy", _StepProxySignal.from_params)

            fault_registry = default_fault_registry()
            fault_registry.register("tag_payload", _TagFault.from_spec)

            engine = SimulationEngine(
                catalog=ConfigCatalog(config_root=root),
                signal_registry=signal_registry,
                fault_registry=fault_registry,
                encoder=_CompactVendorEncoder(),
            )

            fleet = FleetSpec(
                version="1.0",
                fleet_id="proxy-fleet",
                members=[FleetMemberSpec(profile_id="proxy_sensor", device_prefix="pump", count=1)],
            )
            scenario = ScenarioSpec(
                version="1.0",
                scenario_id="proxy-run",
                seed=11,
                duration_seconds=4.0,
                start_time_utc=datetime(2026, 1, 1, tzinfo=timezone.utc),
                faults=[
                    FaultSpec(
                        kind="excursion",
                        channel="pressure",
                        start_offset_seconds=2.0,
                        end_offset_seconds=6.0,
                        params={"delta": 5.0},
                    ),
                    FaultSpec(
                        kind="tag_payload",
                        channel="pressure",
                        start_offset_seconds=2.0,
                        end_offset_seconds=6.0,
                    ),
                ],
            )

            emissions = list(engine.stream(fleet, scenario, run_id="di-run"))
            self.assertEqual([item.payload["v"] for item in emissions], [10.0, 17.5, 20.0])
            self.assertNotIn("custom_tag", emissions[0].payload)
            self.assertEqual(emissions[1].payload["custom_tag"], "seq-2")
            self.assertEqual(emissions[2].payload["custom_tag"], "seq-3")
            self.assertEqual(emissions[0].payload["id"], "pump-01")

        class _StampedCanonicalEncoder(CanonicalPayloadEncoder):
            def encode(self, reading: TelemetryReading) -> dict[str, Any]:
                return {**super().encode(reading), "schema": "v1"}

        config_root = Path(__file__).resolve().parents[2] / "config"
        sub_engine = SimulationEngine(
            catalog=ConfigCatalog(config_root=config_root),
            encoder=_StampedCanonicalEncoder(),
        )
        sub_emissions = list(
            sub_engine.stream_by_id("cold_storage_pilot", "cold_storage_excursion", run_id="sub-enc")
        )
        self.assertTrue(all(item.payload.get("schema") == "v1" for item in sub_emissions))

    def test_non_numeric_fault_exclusion_and_high_precision_latch(self) -> None:
        class _ImuVectorSignal:
            def sample(self, context: TickContext, rng: random.Random) -> list[float]:
                return [0.0123456, -0.0234567, 9.80665]

        class _DoorStateSignal:
            def sample(self, context: TickContext, rng: random.Random) -> bool:
                return context.sequence % 2 == 0

        with tempfile.TemporaryDirectory() as tmp_dir:
            root = Path(tmp_dir)
            _write_profile(
                root,
                DeviceProfile(
                    version="1.0",
                    profile_id="imu_node",
                    channels=[
                        ChannelSpec(
                            name="accel",
                            unit="m/s2",
                            sampling_interval_seconds=1.0,
                            precision=None,
                            signal=SignalSpec(kind="imu_vec"),
                        ),
                        ChannelSpec(
                            name="door_open",
                            unit="state",
                            sampling_interval_seconds=1.0,
                            signal=SignalSpec(kind="door_bool"),
                        ),
                        ChannelSpec(
                            name="leak_a",
                            unit="A",
                            sampling_interval_seconds=1.0,
                            precision=None,
                            signal=SignalSpec(kind="constant", params={"baseline": 0.0000125}),
                        ),
                    ],
                ),
            )

            signals = default_signal_registry()
            signals.register("imu_vec", lambda params: _ImuVectorSignal())
            signals.register("door_bool", lambda params: _DoorStateSignal())

            engine = SimulationEngine(
                catalog=ConfigCatalog(config_root=root),
                signal_registry=signals,
            )
            fleet = FleetSpec(
                version="1.0",
                fleet_id="imu-fleet",
                members=[FleetMemberSpec(profile_id="imu_node", device_ids=["IMU-01"])],
            )
            scenario = ScenarioSpec(
                version="1.0",
                scenario_id="vec-run",
                seed=3,
                duration_seconds=2.0,
                start_time_utc=datetime(2026, 1, 1, tzinfo=timezone.utc),
                faults=[
                    FaultSpec(
                        kind="excursion",
                        start_offset_seconds=0.0,
                        end_offset_seconds=2.0,
                        params={"delta": 0.000005},
                    ),
                    FaultSpec(
                        kind="stuck_sensor",
                        channel="leak_a",
                        start_offset_seconds=2.0,
                        end_offset_seconds=2.0,
                    ),
                ],
            )
            emissions = list(engine.stream(fleet, scenario, run_id="vec-run"))

            accel_vals = [e.payload["value"] for e in emissions if e.channel == "accel"]
            door_vals = [e.payload["value"] for e in emissions if e.channel == "door_open"]
            leak_vals = [e.payload["value"] for e in emissions if e.channel == "leak_a"]

            self.assertEqual(accel_vals[0], [0.0123456, -0.0234567, 9.80665])
            self.assertEqual(door_vals, [False, True, False])
            self.assertTrue(all(type(v) is bool for v in door_vals))
            self.assertAlmostEqual(leak_vals[0], 0.0000175, places=7)
            self.assertAlmostEqual(leak_vals[2], 0.0000175, places=7)


if __name__ == "__main__":
    unittest.main()
