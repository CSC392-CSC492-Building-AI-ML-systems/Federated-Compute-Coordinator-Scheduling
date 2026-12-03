# Harness test results

Results of running the harness scenarios against the coordinator to test it.
Each scenario uses the fake providers from its own YAML file in `harness/scenarios/`, submits the jobs from the same file, lets the run play out (which takes ~45 seconds), and then finally reads the coordinator's final state and runs checks on what the coordinator did throughout the scenario.

## How to reproduce

1. Start a fresh coordinator: `.venv/bin/python -m uvicorn coordinator.app:app --port 8000`
2. Run a scenario: `.venv/bin/python -m harness.runner harness/scenarios/<name>.yaml`
3. The checks print at the end, and the full report (checks, final state,
   event log) is written to `harness/scenarios/<name>_report.json`.

Use a fresh coordinator for each scenario (CTRL + C, then restart), in order to avoid leftover providers, jobs, etc.


## Note

Every scenario also runs two contract invariants: no job ever has two live
leases at once, and no job goes over `max_attempts`.

## Results (Simplified)
| Scenario | Failure simulated | Coordinator response | Checks |
| --- | --- | --- | --- |
| disappear | Provider stops heartbeating mid-job | Marks the provider as STALE, revokes the lease, then requeues the job (retryable failure) | 5/5 pass |
| drain_meets_grace | Provider drains, finishes within grace (6 seconds here) | Lets the job finish, then marks the provider as DRAINED | 6/6 pass |
| drain_misses_grace | Provider drains, misses grace (set to 1 second here) | Reclaims the lease at the deadline, then requeues the job | 6/6 pass |
| reject_lease | Provider rejects offers (busy) | Reoffers the job elsewhere, no retry attempt used | 15/15 pass |
| capability_lie | Provider says it has more VRAM than it has in reality | Excludes it from being re-offered the job, retries with another provider | 16/16 pass |
| upload_fail | Job runs but artifact upload fails | Retries the job, provider not excluded | 8/8 pass |
| disk_full | Disk fills up mid-job | Retries the job, the provider without disk space isn’t reoffered that job | 7/7 pass |
| clock_skew | Provider clocks off by +1 hour, −1 hour and −10 seconds | Ignores provider time and it does not go STALE | 14/14 pass |
| default | disappear + capability_lie together, 5 providers | Both failures are handled in the same run | 19/19 pass |
| normal | None (baseline) | All jobs are completed in the first try | 2/2 pass |
| queue_timeout | Job no provider can run | Fails it with QUEUE_TIMEOUT, the rest of the jobs remain unaffected | 2/2 pass |

**Total: 100 checks, 100 pass, 0 fail.**

## Results by scenario (Detailed)

### disappear
**Setup:** Two providers, `node-normal` (A100) and `node-vanishes` (RTX3090), with 2 jobs.
`node-vanishes` sends 2 heartbeats, then goes silent while it is still holding a lease.
**Expected:** The coordinator marks `node-vanishes` as STALE once the heartbeat
timeout passes, revokes its lease (PROVIDER_STALE), then requeues the job so that
another provider can finish it.
**Observed:** `node-vanishes` ended as STALE and its lease was revoked with
PROVIDER_STALE. The job was then requeued and finished by `node-normal` on its
second attempt, and both jobs were completed.

### drain_meets_grace
**Setup:** `node-drains` starts draining 2 seconds into a 5 second job, with a
grace period of 6 seconds (so the remaining 3 seconds of work fit inside it).
**Expected:** The job finishes within the grace period and the lease is released
with SUCCESS. The provider then gets no new offers and ends as DRAINED.
**Observed:** The lease was released with SUCCESS, the job was completed on its
first attempt, and `node-drains` ended as DRAINED. Its next heartbeat after the
drain was refused with a 409, which is expected since it is no longer active.

### drain_misses_grace
**Setup:** The same as above, but with a grace period of only 1 second, so 3
seconds of work are still left when the grace period runs out.
**Expected:** The coordinator reclaims the lease at the deadline, then requeues
the job so that another provider can finish it. A late report from the drained
provider is rejected.
**Observed:** The lease was revoked with DRAIN_RECLAIM, and the job was completed
by `node-normal` on its second attempt. `node-drains` ended as DRAINED, and its
late requests were rejected by the coordinator.

### reject_lease
**Setup:** `node-rejector` (T4) refuses every offer it receives with LOCAL_BUSY,
with 3 jobs in total.
**Expected:** The lease is marked as REJECTED and the job stays in the queue
without using up an attempt. The rejector is not offered that job again, so
another provider runs it instead.
**Observed:** 2 leases were rejected (LOCAL_BUSY), and the rejector was added to
each of those jobs' `rejected_provider_ids` so it was never re-offered them. The
`attempt_count` of each job stayed at 1, and all 3 jobs were completed by `node-normal`.

### capability_lie
**Setup:** `node-liar` advertises 32 GB of VRAM but only has 6 GB in reality,
and the jobs need 16 GB.
**Expected:** The liar reports CAPABILITY_MISMATCH once it receives a job it
cannot run, then gets excluded from that job, which is retried on an honest provider.
**Observed:** 2 leases were released with FAILURE (CAPABILITY_MISMATCH), and the
liar was never re-offered those jobs. Both jobs were completed by `node-normal`
on their second attempt. The liar itself stayed ACTIVE, since the exclusion only
applies to the specific job it failed.

### upload_fail
**Setup:** 4 providers and 6 jobs that need artifacts, where two of the providers
fail the artifact upload on their first job only.
**Expected:** ARTIFACT_UPLOAD_FAILED is a retryable failure (likely a temporary
network issue), so the job is requeued and the provider is not excluded from it.
**Observed:** 2 leases failed with ARTIFACT_UPLOAD_FAILED, and both jobs were
completed on their second attempt without the failing providers being excluded.
The cuda11 job could only run on `node-t4-upload-fail`, so it was retried on the
same provider and succeeded. All 6 jobs were completed.

### disk_full
**Setup:** 4 providers and 6 jobs, where two of the providers run out of disk
space 2 seconds into their first job.
**Expected:** DISK_FULL requeues the job, then excludes the failing provider from
that specific job (but not from other jobs), since its disk would likely fail it again.
**Observed:** 2 leases failed with DISK_FULL, and each failing provider was
excluded from its job. Both jobs were then completed by another provider on their
second attempt. All 6 jobs were completed, and all providers stayed ACTIVE.

### clock_skew
**Setup:** 3 providers with clocks that are off by +1 hour, −1 hour and −10
seconds, plus 1 normal provider, with 7 jobs (some of which only fit the skewed providers).
**Expected:** The coordinator uses its own clock rather than the providers' clocks,
so none of the providers go STALE, and the skewed providers run their jobs normally.
**Observed:** All 4 providers stayed ACTIVE and no lease was revoked. All 7 jobs
were completed on their first attempt, including the ones that only the skewed
providers could run.

### default (combined)
**Setup:** 5 providers (two A100s, an RTX3090 that disappears, an RTX2060 that
lies about its VRAM, and an L4), with 7 jobs.
**Observed:** Both failures were handled in the same run. The disappearing
provider's job was revoked and requeued, and the liar's 2 jobs were retried on
other providers. The `pytorch2` job, which only `node-l4` could run, was also
completed by it. All 7 jobs were completed.

### normal / queue_timeout
`normal`: 2 healthy providers and 4 jobs, all of which were completed on their
first attempt.
`queue_timeout`: an 80 GB job that no provider can fit was never offered, then
ended as FAILED with QUEUE_TIMEOUT. The 2 other jobs were completed as normal.
These two scenarios only run the invariant checks, so the outcomes above come
from the report's final state rather than from a dedicated check.

## Notes and limitations
- Runs use real time (heartbeats every 1 second, 45 seconds per scenario), so the
  exact order of offers can differ between runs. The checks test the outcomes
  rather than the order.
- The `request_failed` events in the drain scenarios are expected, since they are
  the coordinator correctly refusing requests from a drained provider.
