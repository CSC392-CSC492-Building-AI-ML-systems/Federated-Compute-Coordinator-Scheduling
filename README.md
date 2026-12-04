# Federated Compute Coordinator Scheduling

The Coordinator schedules jobs on providers that match their GPU model, VRAM,
runtime, and service tier. Providers register, send heartbeats, and use leases
to accept and report work. When a provider drops out, the Coordinator can
revoke its lease and retry the job on another eligible provider.

The demo runs on a CPU with simulated providers.

## Quick start

Use Python 3.11, the version used in CI. Check with `python --version` on
Windows or `python3 --version` on macOS and Linux. Run the commands from the
root of the checkout, where `requirements.txt` is located.

### Start the Coordinator

In the first terminal, install dependencies and start the server on port
`8000`, which the Harness uses.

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

Wait for Uvicorn to print `Application startup complete`. You can check that
the server is ready on the [status endpoint](http://127.0.0.1:8000/status) or
try the API in [Swagger UI](http://127.0.0.1:8000/docs).

### Run the Normal scenario

Keep the server running. Open a second terminal in the repository root and
run Normal, the smoke test with two providers and four jobs.

**Windows PowerShell**

```powershell
.\.venv\Scripts\python.exe -m harness.runner harness/scenarios/normal.yaml
```

**macOS or Linux**

```bash
.venv/bin/python -m harness.runner harness/scenarios/normal.yaml
```

### Verify the result

The run takes about 45 seconds and prints the path to its report. Open
`harness/scenarios/normal_report.json` and check the final state.

| Report field | Expected result |
| --- | --- |
| `final_state.jobs` | Four jobs, each with `status` set to `COMPLETED` and `attempt_count` equal to `1`. |
| `final_state.leases` | Four leases, each with `status` set to `RELEASED` and `outcome` set to `SUCCESS`. |
| `final_state.providers` | Two providers with `status` set to `ACTIVE` in the report snapshot. |

Check `summary` for any failed checks or errors. Use the job and lease records
above to confirm completion, even when the command exits successfully. You
can also look up a reported job ID with `GET /jobs/{job_id}` in Swagger UI.

## Try another scenario

The Coordinator keeps state in memory. Stop it with **Ctrl+C** and restart it
before each scenario to clear the previous jobs, leases, and providers.
Replace `normal.yaml` in the same command with one of these files.

- `default.yaml` runs the combined demo with simulated heartbeat loss and
  capability mismatch. Check `default_report.json` to see which jobs
  completed and which needed a retry.
- `disappear.yaml` isolates heartbeat recovery. Expect `node-vanishes` to
  become `STALE`, its lease to be `REVOKED` with reason `PROVIDER_STALE`,
  and both jobs to complete. The retried job has `attempt_count` equal to `2`.

See the [scenario files](harness/scenarios/) for other inputs.

## See it in the browser

The visual demo shows jobs moving between the queue, the Coordinator, and three
simulated providers. It runs the Coordinator and Harness code from this
repository in one process, so you do not need to start the server on port
`8000`. Install the dependencies as in the [quick start](#start-the-coordinator),
then run this command from the repository root.

> **AI disclosure:** The visualization (the code in `demo/`) was generated with
> AI, using Claude Code. The states and events it shows come from running this
> repository's Coordinator and Harness.

**Windows PowerShell**

```powershell
.\.venv\Scripts\python.exe -m demo.server
```

**macOS or Linux**

```bash
.venv/bin/python -m demo.server
```

Open <http://localhost:8050>. The label under the title should start with `Live`.

- **Play tour** runs a scripted scenario that takes about one minute at 1×
  speed: a burst of jobs, rejected offers, a provider crash and retry, a drain,
  and a recovery. Use **Pause** and the speed buttons to control it, or click a
  section on the timeline to jump to it.
- **Inject a fault** applies a failure, such as a disconnect, a full disk, or a
  drain, to the provider you pick. The event log shows how the Coordinator
  responds.
- **Metrics** shows GPU utilization, queue depth, scheduling latency,
  throughput, and reliability counts.

Press **Ctrl+C** in the terminal to stop the demo.

### Play the recorded tour without a server

Open `demo/index.html` directly in a browser and press **Play tour**. The page
plays `demo/tour.js`, a recording of the same tour. Fault injection needs the
live server.

To create the recording, or refresh it after changing the Coordinator, Harness,
or demo code, run this command from the repository root and reload the page.

**Windows PowerShell**

```powershell
.\.venv\Scripts\python.exe -m demo.record
```

**macOS or Linux**

```bash
.venv/bin/python -m demo.record
```

## Configuration and tests

- The server reads its scheduling interval, timeouts, and retry limits at
  startup. [Coordinator configuration](config/coordinator.yaml).
- Each scenario configures providers and job requirements. The shared
  settings supply the default provider timing.
  [Harness defaults](harness/scenarios/shared.yaml).
- Run `.\.venv\Scripts\python.exe -m pytest tests/ -q` on Windows or
  `.venv/bin/python -m pytest tests/ -q` on macOS and Linux. The test suite
  starts its own application instances.

The scheduler assigns work, and the monitor handles provider and lease
deadlines. [API routes](coordinator/api/), [scheduler](coordinator/scheduler.py),
and [monitor](coordinator/monitor.py).

For local Git checks, run `python -m pre_commit install` once with the virtual
environment interpreter. Run `python -m pre_commit run --all-files` to run
the configured hooks manually.
