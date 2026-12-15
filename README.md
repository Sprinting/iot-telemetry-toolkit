# IoT Telemetry Toolkit

Configurable Python toolkit for simulating IoT sensor fleets, replaying telemetry fixtures, ingesting HTTP and MQTT streams through a shared validation/normalization/alerting pipeline, and monitoring live results in a browser dashboard.

## Quick Start (Docker Compose)

Start Mosquitto, Ingestion (`:8001`), Simulator (`:8000`), and Live Dashboard (`:8080`):

```bash
docker compose up --build
```

Trigger a mixed-fleet simulation over HTTP into the ingestion service:

```bash
curl -X POST http://localhost:8000/v1/runs   -H "Content-Type: application/json"   -d '{
    "fleet_id": "mixed_warehouse",
    "scenario_id": "cold_storage_excursion",
    "sink": {
      "kind": "http",
      "endpoint_url": "http://ingestion:8001/v1/telemetry"
    }
  }'
```

Open `http://localhost:8080` to inspect live readings, quality flags, device liveness, and alerts.

## Running Fixture Replay & CI Assertions

Run an isolated HTTP or MQTT replay with a controllable clock and pass/fail exit code:

```bash
PYTHONPATH=packages:services:tools python3 -m replay.cli   --fixture fixtures/sample_telemetry.json   --assertion cold_storage_replay   --transport http   --json-out replay_report.json
```

Replay vendor JSONL payloads over MQTT:

```bash
PYTHONPATH=packages:services:tools python3 -m replay.cli   --fixture fixtures/vendor_payloads.jsonl   --assertion vendor_replay   --transport mqtt
```

## Onboarding a New Sensor Type (Configuration Only)

1. Add a profile YAML under `config/profiles/<sensor_name>.yaml` declaring its channels, `value_type` (`numeric`, `boolean`, or `enum`), canonical `unit` (listed in `config/policies/units.yaml`), sampling interval, valid bounds, and baseline signal.
2. Reference the new `profile_id` in a fleet under `config/fleets/` or a vendor mapping under `config/sources/`.
3. Add threshold or staleness rules for the new channels in `config/policies/`.
4. Restart the stack (or reload the catalog). The ingestion API, rules engine, Replay CLI, and dashboard (`GET /v1/profiles`) pick up the new channels and units automatically with zero source code changes.

## Running Tests

```bash
PYTHONPATH=packages:services:tools python3 -m unittest discover -s tests -v
```
