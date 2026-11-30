# Federated Compute Coordinator Scheduling

The Coordinator schedules jobs on providers that match their GPU model, VRAM,
runtime, and service tier. Providers register, send heartbeats, and use leases
to accept and report work. When a provider drops out, the Coordinator can
revoke its lease and retry the job on another eligible provider.

The local demo uses simulated providers and runs on a CPU. The Coordinator
keeps state in memory. Run one server process and restart it between scenarios
to clear jobs, leases, and providers from the previous run.

## Start the Coordinator

From the root of a fresh checkout, open a terminal. Use Python 3.11, the version
CI uses. The Windows demo also works with Python 3.14.

The built-in scenarios need port `8000` and the default API key `test-key`.
Leave `COORDINATOR_API_KEY` unset for the demo.

**Windows PowerShell**

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m uvicorn coordinator.app:app --host 127.0.0.1 --port 8000
```

**macOS or Linux**

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m uvicorn coordinator.app:app --host 127.0.0.1 --port 8000
```

Wait for Uvicorn to print `Application startup complete`. Optionally, open
[Swagger UI](http://127.0.0.1:8000/docs), select **Authorize**, and enter
`test-key`. Run `GET /status` to see that the fresh Coordinator has no records.

## Run the Normal scenario

Keep the server running. From the repository root in a second terminal, run
the normal scenario.

**Windows PowerShell**

```powershell
.\.venv\Scripts\python.exe -m harness.runner harness/scenarios/normal.yaml
```

**macOS or Linux**

```bash
.venv/bin/python -m harness.runner harness/scenarios/normal.yaml
```

The run takes about 45 seconds and writes `harness/scenarios/normal_report.json`.
Open the report and verify the recorded final state.

| Report field | Expected result |
| --- | --- |
| `final_state.jobs` | Four jobs, each with `status` set to `COMPLETED` and `attempt_count` equal to `1`. |
| `final_state.leases` | Four leases, each with `status` set to `RELEASED` and `outcome` set to `SUCCESS`. |
| `final_state.providers` | Two providers with `status` set to `ACTIVE` in the report snapshot. |

The Normal scenario has no dedicated Harness checks, so the printed summary
shows `0 PASS, 0 FAIL, 0 NOT_IMPLEMENTED`. Use the report fields above to verify
the run. You can look up the reported job IDs with `GET /jobs/{job_id}` in
Swagger UI. When done, press **Ctrl+C** in the server terminal.

## Try recovery

To see recovery, restart the Coordinator and replace `normal.yaml` in the
same command with `disappear.yaml`. In the new report, `node-vanishes` is
`STALE`, its lease is `REVOKED` with reason `PROVIDER_STALE`, and both
jobs finish. The retried job has `attempt_count: 2`.

See the [scenario files](harness/scenarios/) for other inputs.

## Configuration and tests

- The server reads its scheduling interval, timeouts, and retry limits at
  startup. [Coordinator configuration](config/coordinator.yaml).
- Each scenario configures providers and job requirements. The shared
  settings supply the default provider timing.
  [Harness defaults](harness/scenarios/shared.yaml).
- For a standalone Coordinator, set `COORDINATOR_API_KEY` before startup.
  API clients send the configured key in the `X-API-Key` header. The built-in
  Harness uses `test-key` for local scenarios.
- Run `python -m pytest tests/ -q` with the project's virtual environment
  interpreter. The test suite starts its own application instances.

The scheduler assigns work, and the monitor handles provider and lease
deadlines. [API routes](coordinator/api/), [scheduler](coordinator/scheduler.py),
and [monitor](coordinator/monitor.py).

For local Git checks, run `python -m pre_commit install` once with the virtual
environment interpreter. Run `python -m pre_commit run --all-files` to run
the configured hooks manually.
