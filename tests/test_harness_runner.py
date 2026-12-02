"""Run a Harness scenario against the Coordinator and verify the JSON report."""

import asyncio
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from shutil import copyfile
from types import SimpleNamespace

import httpx
import pytest

from coordinator.app import create_app
from coordinator.monitor import run_monitor_tick
from coordinator.scheduler import run_matching
from coordinator.settings import load_settings
from harness import runner
from harness.client import CoordinatorClient

SCENARIOS = Path(__file__).resolve().parents[1] / "harness" / "scenarios"


@pytest.mark.parametrize("status_unavailable", [False, True], ids=["normal", "status-unavailable"])
def test_run_normal_scenario_writes_report(tmp_path, monkeypatch, status_unavailable):
    scenario = tmp_path / "normal.yaml"
    copyfile(SCENARIOS / scenario.name, scenario)
    copyfile(SCENARIOS / "shared.yaml", tmp_path / "shared.yaml")

    async def run():
        now = datetime(2026, 1, 1, tzinfo=timezone.utc)
        settings = load_settings().model_copy(
            update={"scheduler_interval_seconds": 3600, "monitor_interval_seconds": 3600}
        )
        app = create_app(clock=lambda: now, settings=settings)
        transport = httpx.ASGITransport(app=app)

        async def send(request):
            if status_unavailable and request.url.path == "/status":
                raise httpx.ConnectError("final status unavailable", request=request)
            return await transport.handle_async_request(request)

        async def advance_clock(seconds):
            # Drive the real background checks at each scenario tick.
            nonlocal now
            now += timedelta(seconds=seconds)
            await run_monitor_tick(app.state.store, now, settings)
            await run_matching(now, app.state.store, settings)

        async with app.router.lifespan_context(app):
            async with CoordinatorClient(
                "http://test", transport=httpx.MockTransport(send)
            ) as client:
                monkeypatch.setattr(runner, "CoordinatorClient", lambda **_: client)
                monkeypatch.setattr(runner, "asyncio", SimpleNamespace(sleep=advance_clock))
                results = await runner.run_scenario(scenario)
                assert client.http.is_closed
                return results

    results = asyncio.run(run())
    report = json.loads((tmp_path / "normal_report.json").read_text(encoding="utf-8"))

    assert report["scenario"] == "normal"
    assert report["results"] == results
    events = report["events"]
    assert (
        sum(event["event"] == "reported" and event["outcome"] == "SUCCESS" for event in events) == 4
    )
    assert not any(event["event"] in ("request_failed", "network_error") for event in events)
    state = report["final_state"]
    if status_unavailable:
        assert state == {"error": "ConnectError: final status unavailable"}
    else:
        assert report["summary"]["FAIL"] == 0
        assert len(state["jobs"]) == len(state["leases"]) == 4
        assert all(
            job["status"] == "COMPLETED" and job["attempt_count"] == 1
            for job in state["jobs"].values()
        )
        assert all(
            lease["status"] == "RELEASED" and lease["outcome"] == "SUCCESS"
            for lease in state["leases"].values()
        )
        assert {name: provider["status"] for name, provider in state["providers"].items()} == {
            "node-a100-1": "ACTIVE",
            "node-3090-1": "ACTIVE",
        }


@pytest.mark.parametrize(
    "args, expected",
    [
        ([], "harness/scenarios/default.yaml"),
        (["harness/scenarios/normal.yaml"], "harness/scenarios/normal.yaml"),
    ],
)
def test_main_selects_scenario(monkeypatch, args, expected):
    paths = []

    async def run_scenario(config_path):
        paths.append(config_path)

    monkeypatch.setattr(runner.sys, "argv", ["harness.runner", *args])
    monkeypatch.setattr(runner, "run_scenario", run_scenario)

    runner.main()

    assert paths == [expected]
