from __future__ import annotations

import random
import unittest
from pathlib import Path

from pydantic import ValidationError

from simulator.faults.builtins import default_fault_registry
from simulator.signals.builtins import default_signal_registry
from telemetry_core.config.loader import ConfigCatalog
from telemetry_core.config.models import (
    ChannelSpec,
    DeviceProfile,
    FaultSpec,
    FleetMemberSpec,
    FleetSpec,
    SignalSpec,
)
from telemetry_core.contracts.telemetry import ScheduledEmission, TickContext


class TestSignalsAndFaults(unittest.TestCase):
    def _context(
        self,
        elapsed_seconds: float = 30.0,
        previous_value: float | None = 4.2,
        device_id: str = "cold-unit-01",
        channel: str = "temperature",
    ) -> TickContext:
        return TickContext(
            run_id="run-1",
            device_id=device_id,
            profile_id="cold_storage",
            channel=channel,
            elapsed_seconds=elapsed_seconds,
            sequence=7,
            previous_value=previous_value,
            metadata={"zone": "chilled-1"},
        )

    def _emission(self, value: float = 4.0, emit_at_seconds: float = 30.0) -> ScheduledEmission:
        return ScheduledEmission(
            emit_at_seconds=emit_at_seconds,
            device_id="cold-unit-01",
            channel="temperature",
            sequence=7,
            payload={
                "event_id": "evt-001",
                "device_id": "cold-unit-01",
                "profile_id": "cold_storage",
                "channel": "temperature",
                "value": value,
                "unit": "degC",
                "timestamp": "2026-01-01T00:00:30Z",
                "sequence": 7,
                "metadata": {"zone": "chilled-1"},
            },
        )

    def test_signal_math_and_random_walk_state(self) -> None:
        registry = default_signal_registry()
        sine = registry.build(
            SignalSpec(
                kind="sine",
                params={"baseline": 10.0, "amplitude": 2.0, "period_seconds": 100.0, "noise_sigma": 0.0},
            )
        )
        rng = random.Random(1)
        self.assertAlmostEqual(sine.sample(self._context(0.0), rng), 10.0, places=6)
        self.assertAlmostEqual(sine.sample(self._context(25.0), rng), 12.0, places=6)
        self.assertAlmostEqual(sine.sample(self._context(75.0), rng), 8.0, places=6)

        walk = registry.build(
            SignalSpec(kind="random_walk", params={"baseline": 5.0, "step_sigma": 0.5, "noise_sigma": 0.0})
        )
        walk_rng = random.Random(7)
        samples = [walk.sample(self._context(float(i)), walk_rng) for i in range(5)]
        self.assertEqual(len(set(samples)), 5)
        self.assertNotAlmostEqual(samples[-1], 5.0, places=4)

    def test_config_and_param_validation_guards(self) -> None:
        signals = default_signal_registry()
        faults = default_fault_registry()

        with self.assertRaises(ValidationError):
            signals.build(SignalSpec(kind="sine", params={"baseline": 1.0, "period_seconds": -5.0}))
        with self.assertRaises(ValidationError):
            signals.build(SignalSpec(kind="constant", params={"baseline": 1.0, "noize_sigma": 0.1}))
        with self.assertRaises(ValidationError):
            faults.compile(
                FaultSpec(
                    kind="duplicate_burst",
                    start_offset_seconds=0.0,
                    end_offset_seconds=10.0,
                    params={"duplicate_count": 1},
                )
            )
        with self.assertRaises(ValidationError):
            ChannelSpec(
                name="rf",
                unit="Hz",
                sampling_interval_seconds=1e-7,
                valid_min=0.0,
                valid_max=10.0,
                signal=SignalSpec(kind="constant", params={"baseline": 1.0}),
            )
        with self.assertRaises(ValidationError):
            DeviceProfile(
                version="1.0",
                profile_id="dup_ch",
                channels=[
                    ChannelSpec(name="temp", unit="degC", sampling_interval_seconds=1.0, signal=SignalSpec(kind="constant", params={"baseline": 1.0})),
                    ChannelSpec(name="temp", unit="degC", sampling_interval_seconds=1.0, signal=SignalSpec(kind="constant", params={"baseline": 2.0})),
                ],
            )
        with self.assertRaises(ValidationError):
            FleetMemberSpec(profile_id="cold_storage", device_prefix="cold", device_ids=["SN-1"])
        with self.assertRaises(ValidationError):
            FleetMemberSpec(profile_id="cold_storage", count=2, device_ids=["SN-1"])
        with self.assertRaises(ValidationError):
            FleetSpec(
                version="1.0",
                fleet_id="dup-fleet",
                members=[
                    FleetMemberSpec(profile_id="cold_storage", device_prefix="unit", count=1),
                    FleetMemberSpec(profile_id="cold_storage", device_ids=["unit-01"]),
                ],
            )

        catalog = ConfigCatalog(config_root=Path(__file__).resolve().parents[2] / "config")
        with self.assertRaises(ValueError):
            catalog.get_profile("../fleets/cold_storage_pilot")

    def test_fault_window_and_target_filtering(self) -> None:
        registry = default_fault_registry()
        windowed = registry.compile(
            FaultSpec(
                kind="excursion",
                device_id="cold-unit-01",
                channel="temperature",
                start_offset_seconds=10.0,
                end_offset_seconds=25.0,
                params={"delta": 5.0},
            )
        )
        self.assertTrue(windowed.matches(self._context(10.0)))
        self.assertTrue(windowed.matches(self._context(20.0)))
        self.assertFalse(windowed.matches(self._context(25.0)))
        self.assertFalse(windowed.matches(self._context(15.0, device_id="cold-unit-02")))
        self.assertFalse(windowed.matches(self._context(15.0, channel="humidity")))

        point = registry.compile(
            FaultSpec(
                kind="spike",
                channel="temperature",
                start_offset_seconds=15.0,
                end_offset_seconds=15.0,
                params={"delta": 5.0},
            )
        )
        self.assertTrue(point.matches(self._context(15.0)))
        self.assertFalse(point.matches(self._context(20.0)))

    def test_spike_single_shot_and_probability_gating(self) -> None:
        registry = default_fault_registry()
        single = registry.compile(
            FaultSpec(
                kind="spike",
                channel="temperature",
                start_offset_seconds=20.0,
                end_offset_seconds=60.0,
                params={"delta": 15.0},
            )
        )
        rng = random.Random(5)
        first = single.injector.apply([self._emission(4.0, 25.0)], self._context(25.0), rng)
        second = single.injector.apply([self._emission(4.0, 30.0)], self._context(30.0), rng)
        self.assertEqual(first[0].payload["value"], 19.0)
        self.assertEqual(second[0].payload["value"], 4.0)

        prob_single = registry.compile(
            FaultSpec(
                kind="spike",
                channel="temperature",
                start_offset_seconds=0.0,
                end_offset_seconds=100.0,
                params={"delta": 10.0, "single_shot": True, "probability": 0.2},
            )
        )
        prob_rng = random.Random(42)
        fired_steps = [
            step
            for step in range(20)
            if prob_single.injector.apply(
                [self._emission(4.0, float(step * 5))],
                self._context(float(step * 5)),
                prob_rng,
            )[0].payload["value"]
            == 14.0
        ]
        self.assertEqual(len(fired_steps), 1)
        self.assertGreater(fired_steps[0], 0)

        prob_repeat = registry.compile(
            FaultSpec(
                kind="spike",
                channel="temperature",
                start_offset_seconds=0.0,
                end_offset_seconds=100.0,
                params={"delta": 10.0, "single_shot": False, "probability": 0.35},
            )
        )
        repeat_rng = random.Random(9)
        repeat_hits = sum(
            1
            for step in range(30)
            if prob_repeat.injector.apply(
                [self._emission(4.0, float(step * 5))],
                self._context(float(step * 5)),
                repeat_rng,
            )[0].payload["value"]
            == 14.0
        )
        self.assertGreater(repeat_hits, 0)
        self.assertLess(repeat_hits, 30)

    def test_stuck_sensor_latches_previous_or_initial_value(self) -> None:
        registry = default_fault_registry()
        stuck = registry.compile(
            FaultSpec(
                kind="stuck_sensor",
                channel="temperature",
                start_offset_seconds=20.0,
                end_offset_seconds=60.0,
            )
        )
        rng = random.Random(3)
        first = stuck.injector.apply([self._emission(8.5, 30.0)], self._context(30.0, previous_value=4.2), rng)
        second = stuck.injector.apply([self._emission(9.9, 35.0)], self._context(35.0, previous_value=8.5), rng)
        self.assertEqual(first[0].payload["value"], 4.2)
        self.assertEqual(second[0].payload["value"], 4.2)

        stuck_first_tick = registry.compile(
            FaultSpec(
                kind="stuck_sensor",
                channel="temperature",
                start_offset_seconds=0.0,
                end_offset_seconds=10.0,
            )
        )
        init_out = stuck_first_tick.injector.apply(
            [self._emission(6.5, 0.0)],
            self._context(0.0, previous_value=None),
            rng,
        )
        next_out = stuck_first_tick.injector.apply(
            [self._emission(9.0, 5.0)],
            self._context(5.0, previous_value=6.5),
            rng,
        )
        self.assertEqual(init_out[0].payload["value"], 6.5)
        self.assertEqual(next_out[0].payload["value"], 6.5)


if __name__ == "__main__":
    unittest.main()
