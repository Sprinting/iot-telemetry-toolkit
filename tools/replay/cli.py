from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from replay.assertions.evaluator import format_text_report
from replay.fixtures import load_fixture
from replay.runner import ReplayRunner
from telemetry_core.config.loader import ConfigCatalog


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="telemetry-replay")
    parser.add_argument("--fixture", required=True, type=Path)
    parser.add_argument("--assertion", required=True)
    parser.add_argument("--config-root", type=Path, default=Path("config"))
    parser.add_argument("--policy", default=None)
    parser.add_argument("--fleet", default=None)
    parser.add_argument("--transport", choices=("http", "mqtt"), default="http")
    parser.add_argument("--target-url", default=None)
    parser.add_argument("--mqtt-host", default=None)
    parser.add_argument("--mqtt-port", type=int, default=1883)
    parser.add_argument("--json-out", type=Path, default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    catalog = ConfigCatalog(config_root=args.config_root)
    assertion_spec = catalog.get_assertion(args.assertion)
    entries = load_fixture(args.fixture)
    runner = ReplayRunner(
        config_root=args.config_root,
        policy_id=args.policy,
        fleet_id=args.fleet,
        target_url=args.target_url,
        mqtt_host=args.mqtt_host,
        mqtt_port=args.mqtt_port,
    )
    report = runner.run(entries=entries, assertion=assertion_spec, transport=args.transport)
    print(format_text_report(report))
    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(report.model_dump(mode="json"), indent=2), encoding="utf-8")
    return 0 if report.passed else 1


if __name__ == "__main__":
    sys.exit(main())
