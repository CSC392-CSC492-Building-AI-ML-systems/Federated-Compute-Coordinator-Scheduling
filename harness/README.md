# Fake Provider Harness

Runs simulated providers and jobs against the coordinator to test how it handles a variety of scenarios, which can be found in `harness/scenarios`.
During each scenario, each provider either behaves normally or fails in a specific way (such as going silent while holding a lease, being unable to finish a job within the grace period while draining, or lying about its VRAM), and the harness then checks that the coordinator handled each failure correctly.

To run a scenario, follow the setup described in the [root README](../README.md), and then run `.venv/bin/python -m harness.runner harness/scenarios/<name>.yaml` (or `.\.venv\Scripts\python.exe -m harness.runner harness/scenarios/<name>.yaml` on Windows). The results of every scenario's tests can be found in [RESULTS.md](RESULTS.md).
