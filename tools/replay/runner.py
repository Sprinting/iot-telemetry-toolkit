from __future__ import annotations

import json
from urllib.request import Request, urlopen

from replay.fixtures import FixtureEntry
from telemetry_core.config.models import AssertionSpec


class SimpleReplayResult:
    def __init__(self, passed: bool, accepted: int, failures: list[str]) -> None:
        self.passed = passed
        self.accepted = accepted
        self.failures = failures


class ReplayRunner:
    def __init__(self, target_url: str = "http://localhost:8001") -> None:
        self.target_url = target_url.rstrip("/")

    def run(self, entries: list[FixtureEntry], assertion: AssertionSpec) -> SimpleReplayResult:
        accepted = 0
        for entry in entries:
            url = f"{self.target_url}/v1/telemetry"
            if entry.source_id:
                url = f"{url}?source_id={entry.source_id}"
            body = json.dumps(entry.payload).encode("utf-8")
            req = Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
            with urlopen(req, timeout=10) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                accepted += int(data.get("accepted", 0))
        failures: list[str] = []
        if accepted < assertion.min_accepted:
            failures.append(f"accepted {accepted} < {assertion.min_accepted}")
        return SimpleReplayResult(passed=not failures, accepted=accepted, failures=failures)
