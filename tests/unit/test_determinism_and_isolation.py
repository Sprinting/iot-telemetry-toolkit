from __future__ import annotations

import unittest
from datetime import datetime, timezone
from pathlib import Path

from simulator.engine.simulator import SimulationEngine
from telemetry_core.config.loader import ConfigCatalog
from telemetry_core.config.models import FaultSpec, FleetMemberSpec, FleetSpec, ScenarioSpec


class TestDeterminismAndEngineFaults(unittest.TestCase):
    def setUp(self) -> None:
        config_root = Path(__file__).resolve().parents[2] / "config"
        self.catalog = ConfigCatalog(config_root=config_root)
        self.engine = SimulationEngine(catalog=self.catalog)

    def _assert_single_vs_double_isolated(
        self,
        scenario: ScenarioSpec,
        run_id: str,
    ) -> tuple[list, list]:
        single_fleet = FleetSpec(
            version="1.0",
            fleet_id="single",
            members=[FleetMemberSpec(profile_id="cold_storage", device_prefix="cold-unit", count=1)],
        )
        double_fleet = FleetSpec(
            version="1.0",
            fleet_id="double",
            members=[FleetMemberSpec(profile_id="cold_storage", device_prefix="cold-unit", count=2)],
        )
        single_stream = list(self.engine.stream(single_fleet, scenario, run_id=run_id))
        double_all = list(self.engine.stream(double_fleet, scenario, run_id=run_id))
        double_unit_01 = [item for item in double_all if item.device_id == "cold-unit-01"]
        self.assertEqual(single_stream, double_unit_01)
        return single_stream, double_all

    def test_seed_determinism_and_sensitivity(self) -> None:
        first = list(
            self.engine.stream_by_id(
                fleet_id="cold_storage_pilot",
                scenario_id="cold_storage_excursion",
                run_id="replay-01",
                seed=42,
            )
        )
        second = list(
            self.engine.stream_by_id(
                fleet_id="cold_storage_pilot",
                scenario_id="cold_storage_excursion",
                run_id="replay-01",
                seed=42,
            )
        )
        different_seed = list(
            self.engine.stream_by_id(
                fleet_id="cold_storage_pilot",
                scenario_id="cold_storage_excursion",
                run_id="replay-01",
                seed=43,
            )
        )
        self.assertEqual(first, second)
        self.assertNotEqual(
            [e.payload["value"] for e in first],
            [e.payload["value"] for e in different_seed],
        )

    def test_per_device_and_probabilistic_fault_rng_isolation(self) -> None:
        base_scenario = self.catalog.get_scenario("cold_storage_excursion")
        self._assert_single_vs_double_isolated(base_scenario, run_id="iso-base")

        prob_scenario = ScenarioSpec(
            version="1.0",
            scenario_id="prob-spike",
            seed=17,
            duration_seconds=60.0,
            start_time_utc=datetime(2026, 1, 1, tzinfo=timezone.utc),
            faults=[
                FaultSpec(
                    kind="spike",
                    channel="temperature",
                    start_offset_seconds=0.0,
                    end_offset_seconds=60.0,
                    params={"delta": 10.0, "single_shot": False, "probability": 0.4},
                )
            ],
        )
        unit_01_stream, double_all = self._assert_single_vs_double_isolated(prob_scenario, run_id="iso-fault")
        spiked_01 = [e for e in unit_01_stream if e.channel == "temperature" and e.payload["value"] > 10.0]
        spiked_02 = [
            e
            for e in double_all
            if e.device_id == "cold-unit-02" and e.channel == "temperature" and e.payload["value"] > 10.0
        ]
        self.assertGreater(len(spiked_01), 0)
        self.assertNotEqual(
            [e.sequence for e in spiked_01],
            [e.sequence for e in spiked_02],
        )

    def test_engine_fault_composition_is_order_sensitive(self) -> None:
        fleet = self.catalog.get_fleet("cold_storage_pilot")
        origin = datetime(2026, 1, 1, tzinfo=timezone.utc)
        excursion = FaultSpec(
            kind="excursion",
            channel="temperature",
            start_offset_seconds=5.0,
            end_offset_seconds=15.0,
            params={"delta": 10.0},
        )
        stuck = FaultSpec(
            kind="stuck_sensor",
            channel="temperature",
            start_offset_seconds=5.0,
            end_offset_seconds=15.0,
        )

        stuck_then_excursion = ScenarioSpec(
            version="1.0",
            scenario_id="order-a",
            seed=42,
            duration_seconds=10.0,
            start_time_utc=origin,
            faults=[stuck, excursion],
        )
        excursion_then_stuck = ScenarioSpec(
            version="1.0",
            scenario_id="order-b",
            seed=42,
            duration_seconds=10.0,
            start_time_utc=origin,
            faults=[excursion, stuck],
        )

        vals_a = [
            e.payload["value"]
            for e in self.engine.stream(fleet, stuck_then_excursion, run_id="ord")
            if e.channel == "temperature"
        ]
        vals_b = [
            e.payload["value"]
            for e in self.engine.stream(fleet, excursion_then_stuck, run_id="ord")
            if e.channel == "temperature"
        ]
        self.assertAlmostEqual(vals_a[1] - vals_b[1], 10.0, places=3)

    def test_engine_dropout_duplicate_and_malformed_faults(self) -> None:
        fleet = FleetSpec(
            version="1.0",
            fleet_id="oem-serials",
            members=[FleetMemberSpec(profile_id="cold_storage", device_ids=["SN-9001"])],
        )
        scenario = ScenarioSpec(
            version="1.0",
            scenario_id="combined-faults",
            seed=99,
            duration_seconds=25.0,
            start_time_utc=datetime(2026, 1, 1, tzinfo=timezone.utc),
            faults=[
                FaultSpec(
                    kind="duplicate_burst",
                    channel="temperature",
                    start_offset_seconds=5.0,
                    end_offset_seconds=10.0,
                    params={"duplicate_count": 3},
                ),
                FaultSpec(
                    kind="dropout",
                    channel="temperature",
                    start_offset_seconds=10.0,
                    end_offset_seconds=15.0,
                ),
                FaultSpec(
                    kind="malformed_payload",
                    channel="temperature",
                    start_offset_seconds=15.0,
                    end_offset_seconds=20.0,
                    params={"corrupt_field": "value", "corrupt_value": "sensor_err"},
                ),
                FaultSpec(
                    kind="stuck_sensor",
                    channel="temperature",
                    start_offset_seconds=20.0,
                    end_offset_seconds=25.0,
                ),
            ],
        )
        temp_events = [
            e for e in self.engine.stream(fleet, scenario, run_id="combo") if e.channel == "temperature"
        ]
        self.assertTrue(all(e.device_id == "SN-9001" for e in temp_events))

        dups = [e for e in temp_events if e.emit_at_seconds == 5.0]
        self.assertEqual(len(dups), 3)
        dups[0].payload["metadata"]["facility"] = "mutated"
        self.assertNotEqual(dups[1].payload["metadata"].get("facility"), "mutated")

        self.assertEqual([e for e in temp_events if e.emit_at_seconds == 10.0], [])

        malformed = [e for e in temp_events if e.emit_at_seconds == 15.0]
        self.assertEqual(len(malformed), 1)
        self.assertEqual(malformed[0].payload["value"], "sensor_err")

        stuck = [e for e in temp_events if e.emit_at_seconds == 20.0]
        self.assertEqual(len(stuck), 1)
        self.assertEqual(stuck[0].payload["value"], dups[0].payload["value"])

    def test_out_of_order_midstream_interleave_and_tail_flush(self) -> None:
        fleet = self.catalog.get_fleet("cold_storage_pilot")
        scenario = ScenarioSpec(
            version="1.0",
            scenario_id="ooo-interleave",
            seed=7,
            duration_seconds=20.0,
            start_time_utc=datetime(2026, 1, 1, tzinfo=timezone.utc),
            faults=[
                FaultSpec(
                    kind="out_of_order",
                    channel="temperature",
                    start_offset_seconds=5.0,
                    end_offset_seconds=10.0,
                    params={"delay_seconds": 7.0},
                ),
                FaultSpec(
                    kind="out_of_order",
                    channel="temperature",
                    start_offset_seconds=15.0,
                    end_offset_seconds=20.0,
                    params={"delay_seconds": 15.0},
                ),
            ],
        )
        temp_events = [
            e for e in self.engine.stream(fleet, scenario, run_id="ooo-run") if e.channel == "temperature"
        ]
        self.assertEqual([e.emit_at_seconds for e in temp_events], [0.0, 10.0, 12.0, 20.0, 30.0])
        self.assertEqual([e.sequence for e in temp_events], [1, 3, 2, 5, 4])


if __name__ == "__main__":
    unittest.main()
