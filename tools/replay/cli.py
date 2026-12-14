from __future__ import annotations

import argparse
import sys
from pathlib import Path

from replay.fixtures import load_fixture
from replay.runner import ReplayRunner
from telemetry_core.config.loader import ConfigCatalog


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="telemetry-replay")
    parser.add_argument("--fixture", required=True, type=Path)
    parser.add_argument("--assertion", required=True)
    parser.add_argument("--config-root", type=Path, default=Path("config"))
    parser.add_argument("--target-url", default="http://localhost:8001")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    catalog = ConfigCatalog(config_root=args.config_root)
    assertion = catalog.get_assertion(args.assertion)
    entries = load_fixture(args.fixture)
    runner = ReplayRunner(target_url=args.target_url)
    result = runner.run(entries=entries, assertion=assertion)
    status_label = "PASS" if result.passed else "FAIL"
    print(f"{status_label}: accepted={result.accepted}")
    for failure in result.failures:
        print(f" - {failure}")
    return 0 if result.passed else 1


if __name__ == "__main__":
    sys.exit(main())
