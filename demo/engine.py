"""Demo engine: the real coordinator and the real harness providers on one virtual clock.

Nothing here re-implements coordinator rules. Each tick does what the runner and the
coordinator's background loops do, in one process and without waiting:

1. the harness FakeProviders tick (heartbeat, poll offers, accept/reject, renew, report),
   talking to the coordinator app over an in-process ASGI transport;
2. the coordinator monitor runs once (run_monitor_tick);
3. the coordinator scheduler runs once (run_matching).

After each phase the engine compares the Store with the previous phase and turns every
change into a log line, so the page shows what the coordinator actually decided.
"""

import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import yaml

from coordinator.app import create_app
from coordinator.models.job import JobStatus
from coordinator.models.lease import LeaseStatus
from coordinator.monitor import run_monitor_tick
from coordinator.scheduler import run_matching
from coordinator.settings import load_settings
from coordinator.store import Store
from harness.behaviors import (
    Behavior,
    CapabilityLie,
    ClockSkew,
    Disappear,
    DiskFull,
    RejectLease,
    UploadFail,
)
from harness.client import CoordinatorClient
from harness.provider import FakeProvider

START = datetime(2026, 1, 1, tzinfo=timezone.utc)
TOUR_LEN = 30
DRAIN_GRACE_SECONDS = 5
SEED = 20261130
SHARED = yaml.safe_load(
    (Path(__file__).resolve().parents[1] / "harness" / "scenarios" / "shared.yaml").read_text()
)

# provider_id, gpu_model, vram_mb, runtimes, accepted_tiers, harness duration_sec
NODES = [
    ("node-a100", "A100", 40960, ["cuda12", "cuda11", "pytorch2"], ["standard", "premium"], 4),
    ("node-3090", "RTX3090", 24576, ["cuda12", "pytorch2"], ["standard"], 5),
    ("node-t4", "T4", 16384, ["cuda12", "cuda11"], ["standard"], 5),
]
# weight, tier, required_vram_mb, required_runtime, gpu_models
JOB_KINDS = [
    (60, "standard", 8192, "cuda12", []),
    (15, "standard", 8192, "cuda11", []),
    (15, "standard", 16384, "pytorch2", []),
    (10, "premium", 32768, "cuda12", ["A100"]),
]
STEADY_RATE = 0.35  # chance of one new job per second

# The scripted tour: second -> actions. Captions live in the page.
TOUR = {
    7: [("burst", 6)],
    12: [("fault", "node-t4", "reject")],
    15: [("rate", 0.15), ("fault", "node-t4", "restore"), ("fault", "node-3090", "gone")],
    23: [("fault", "node-t4", "drain")],
    26: [("fault", "node-3090", "restore")],
}

FAULTS = ("gone", "skew", "reject", "lie", "disk", "upload", "drain", "restore")
LIVE = (LeaseStatus.OFFERED, LeaseStatus.ACTIVE)


class FaultError(ValueError):
    """A fault that does not apply to the provider's current state."""


class Engine:
    def __init__(self, tour: bool):
        self.tour = tour
        self.rng = random.Random(SEED)
        self.rate = STEADY_RATE
        self.t = 0
        self.now = START
        self.labels = {}  # job_id -> "j1", "j2", ... in submission order
        self.submitted_at = {}
        self.first_offer_at = {}
        self.completions = []
        self.fault = {}
        self.real_vram = {}
        self.events = []  # this tick only, with a phase for the page's animation
        self.log = []  # everything, newest last
        self.util_hist = []
        self.queue_hist = []
        self.rel = dict(retried=0, crashed=0, revoked=0, rejected=0, expired=0, failed=0)

    # ----- setup -----

    async def start(self):
        self.settings = load_settings()
        self.app = create_app(clock=lambda: self.now, settings=self.settings)
        # Set what the lifespan would set, but never enter it: its real-time
        # scheduler and monitor loops are replaced by the ticks below.
        self.store = Store()
        self.app.state.store = self.store
        self.app.state.clock = lambda: self.now
        self.app.state.settings = self.settings
        self.client = CoordinatorClient(
            "http://coordinator", api_key="demo", transport=httpx.ASGITransport(app=self.app)
        )
        self.providers = []
        for pid, gpu, vram, runtimes, tiers, duration in NODES:
            params = {**SHARED, "duration_sec": duration}
            self.providers.append(
                FakeProvider(self.client, pid, gpu, vram, runtimes, tiers, params=params)
            )
        for p in self.providers:
            await p.register(self.now)
            p.events.clear()
        self.label_of = {p.provider_id: f"Node {i + 1}" for i, p in enumerate(self.providers)}
        self.prev = self._snapshot()
        self._note(0, "info", f"{len(self.providers)} providers registered with the coordinator")
        self._sample()

    async def close(self):
        await self.client.close()

    # ----- one second -----

    async def tick(self):
        self.t += 1
        self.now = START + timedelta(seconds=self.t)
        self.events = []
        for action in TOUR.get(self.t, []) if self.tour else []:
            await self._tour_action(action)
        if self.rng.random() < self.rate:
            await self.submit()

        for p in self.providers:
            await p.tick(self.now)
            for e in p.events:
                self._harness_event(e)
            p.events.clear()
        self._diff(0.25)
        await run_monitor_tick(self.store, self.now, self.settings)
        self._diff(0.55)
        await run_matching(self.now, self.store, self.settings)
        self._diff(0.85)
        self._expire_one_shot_faults()
        self._sample()

    async def _tour_action(self, action):
        kind = action[0]
        if kind == "burst":
            await self.burst(action[1])
        elif kind == "fault":
            await self.apply_fault(action[1], action[2])
        elif kind == "rate":
            self.rate = action[1]

    # ----- workload -----

    async def submit(self):
        r = self.rng.random() * sum(k[0] for k in JOB_KINDS)
        for weight, tier, vram, runtime, gpus in JOB_KINDS:
            r -= weight
            if r < 0:
                break
        job = await self.client.submit_job(
            {
                "tier": tier,
                "required_vram_mb": vram,
                "required_runtime": runtime,
                "gpu_models": gpus,
            }
        )
        self.labels[job["job_id"]] = f"j{len(self.labels) + 1}"
        self.submitted_at[job["job_id"]] = self.t

    async def burst(self, n):
        for _ in range(n):
            await self.submit()
        self._note(0.1, "info", f"burst of {n} jobs submitted")

    # ----- faults: the harness behavior classes, swapped in at run time -----

    async def apply_fault(self, pid, fault):
        if fault not in FAULTS:
            raise FaultError(f"unknown fault {fault!r}")
        p = self._provider(pid)
        status = self.store.providers[pid].status.value
        name = self.label_of[pid]
        if fault == "restore":
            if self.fault.get(pid) in (None, "drain"):
                raise FaultError(
                    f"{name} has no fault to undo (a drain is final in the coordinator)"
                )
            p.behavior = Behavior(p.params)
            p.is_heartbeating = True
            self.fault[pid] = None
            self.real_vram.pop(pid, None)
            self._note(0.1, "ok", f"{name} restored to normal behavior")
            return
        if self.fault.get(pid) or status != "ACTIVE":
            raise FaultError(f"{name} already has a fault or is not ACTIVE; restore it first")
        self.fault[pid] = fault
        if fault == "drain":
            await p.drain(self.now, DRAIN_GRACE_SECONDS)
            for e in p.events:
                self._harness_event(e)
            p.events.clear()
            self._diff(0.1)
            return
        if fault == "gone":
            # Disappear goes silent once heartbeat_count reaches this number: right now.
            p.behavior = Disappear({"disappear_after_heartbeats": p.heartbeat_count})
            msg = "will crash and stop heartbeating"
        elif fault == "skew":
            p.behavior = ClockSkew({"skew_seconds": SHARED["skew_seconds"]})
            msg = "now sends heartbeats with its clock 1 h ahead"
        elif fault == "reject":
            p.behavior = RejectLease({"reject_reason": "LOCAL_BUSY"})
            msg = "now rejects every offer (LOCAL_BUSY)"
        elif fault == "lie":
            real = p.capabilities["vram_mb"] // 4
            self.real_vram[pid] = real
            p.behavior = CapabilityLie({"actual_vram_mb": real, "fail_after_sec": 1})
            msg = f"advertises {p.capabilities['vram_mb'] // 1024} GB but has {real // 1024} GB"
        elif fault == "disk":
            p.behavior = DiskFull({"fail_times": 1, "fail_after_sec": 2})
            msg = "will run out of disk 2 s into its next job"
        else:
            p.behavior = UploadFail({"fail_times": 1})
            msg = "will fail to upload its next result"
        self._note(0.1, "bad" if fault == "gone" else "warn", f"{name} {msg}")

    def _expire_one_shot_faults(self):
        """disk_full and upload_fail fire once (fail_times 1); then the node is healthy."""
        for p in self.providers:
            pid = p.provider_id
            if self.fault.get(pid) in ("disk", "upload") and p.behavior.failed_count >= 1:
                if p.lease_id is None:
                    p.behavior = Behavior(p.params)
                    self.fault[pid] = None

    # ----- turning Store changes into log lines -----

    def _snapshot(self):
        return {
            "leases": {
                lid: (x.status, x.reason, x.outcome, x.provider_id, x.job_id)
                for lid, x in self.store.leases.items()
            },
            "jobs": {jid: (j.status, j.attempt_count) for jid, j in self.store.jobs.items()},
            "providers": {pid: p.status for pid, p in self.store.providers.items()},
        }

    def _diff(self, phase):
        cur, prev = self._snapshot(), self.prev
        for pid, status in cur["providers"].items():
            old = prev["providers"].get(pid)
            if old == status:
                continue
            name = self.label_of[pid]
            if status.value == "STALE":
                hb = self.settings.heartbeat_timeout_seconds
                self._note(phase, "bad", f"{name}: no heartbeat for over {hb:g} s, marked STALE")
            elif status.value == "ACTIVE":
                self._note(phase, "ok", f"{name} heartbeat again, back to ACTIVE")
            elif status.value == "DRAINING":
                self._note(
                    phase, "warn", f"{name} DRAINING: no new offers, {DRAIN_GRACE_SECONDS} s grace"
                )
            elif status.value == "DRAINED":
                self._note(phase, "info", f"{name} DRAINED")

        for lid, (status, reason, outcome, pid, jid) in cur["leases"].items():
            old = prev["leases"].get(lid)
            if old is not None and old[0] == status:
                continue
            name, job = self.label_of[pid], self.labels.get(jid, "job")
            if old is None and status == LeaseStatus.OFFERED:
                self.first_offer_at.setdefault(jid, self.t)
                self._note(phase, "offer", f"offered {job} to {name}", ("hub", pid, "offer"))
            elif status == LeaseStatus.ACTIVE:
                attempt = self.store.jobs[jid].attempt_count
                self._note(phase, "ok", f"{name} accepted {job}, attempt {attempt}")
            elif status == LeaseStatus.REJECTED:
                self.rel["rejected"] += 1
                self._note(
                    phase,
                    "warn",
                    f"{name} rejected {job} ({reason}); excluded from {job}",
                    (pid, "queue", "warn"),
                )
            elif status == LeaseStatus.EXPIRED:
                self.rel["expired"] += 1
                self._note(
                    phase,
                    "warn" if reason == "OFFER_TIMEOUT" else "bad",
                    f"lease for {job} on {name} EXPIRED ({reason})",
                    (pid, "queue", "warn"),
                )
            elif status == LeaseStatus.REVOKED:
                self.rel["revoked"] += 1
                self._note(
                    phase,
                    "bad",
                    f"lease for {job} on {name} REVOKED ({reason})",
                    (pid, "queue", "bad"),
                )
            elif (
                status == LeaseStatus.RELEASED
                and outcome is not None
                and outcome.value == "SUCCESS"
            ):
                self.completions.append(self.t)
                self._note(phase, "ok", f"{name} reported {job} SUCCESS", (pid, "bin", "ok"))
            elif status == LeaseStatus.RELEASED:
                self.rel["crashed"] += 1
                excluded = pid in self.store.jobs[jid].rejected_provider_ids
                tail = f"; {name} excluded from {job}" if excluded else ""
                self._note(
                    phase,
                    "bad",
                    f"{name} reported {job} FAILURE ({reason}){tail}",
                    (pid, "queue", "bad"),
                )

        for jid, (status, attempts) in cur["jobs"].items():
            old = prev["jobs"].get(jid)
            if old is None or old[0] == status:
                continue
            job = self.labels.get(jid, "job")
            if status == JobStatus.QUEUED:
                self.rel["retried"] += 1
                self._note(
                    phase,
                    "warn",
                    f"{job} requeued for attempt {attempts + 1} of {self.settings.max_attempts}",
                )
            elif status == JobStatus.FAILED:
                self.rel["failed"] += 1
                why = self.store.jobs[jid].last_failure_reason
                self._note(phase, "bad", f"{job} FAILED ({why})")
        self.prev = cur

    def _harness_event(self, e):
        name = self.label_of[e["provider"]]
        if e["event"] == "went_silent":
            self._note(0.2, "bad", f"{name} went silent (harness stopped its heartbeats)")
        elif e["event"] == "request_failed":
            self._note(
                0.2,
                "info",
                f"coordinator refused a call from {name}: {e['http_status']} {e['code']}",
            )
        elif e["event"] == "lease_lost":
            self._note(0.2, "info", f"{name} learned its lease is gone (renew refused)")

    def _note(self, phase, kind, msg, fx=None):
        e = {"t": self.t, "phase": phase, "kind": kind, "msg": msg}
        if fx:
            e["fx"] = fx
        self.events.append(e)
        self.log.append(e)

    # ----- metrics and the frame the page draws -----

    def _sample(self):
        avail = [
            p for p in self.store.providers.values() if p.status.value in ("ACTIVE", "DRAINING")
        ]
        busy = {x.provider_id for x in self.store.leases.values() if x.status == LeaseStatus.ACTIVE}
        self.util_hist.append(
            sum(p.provider_id in busy for p in avail) / len(avail) if avail else 0
        )
        self.queue_hist.append(len(self._queued()))
        self.util_hist, self.queue_hist = self.util_hist[-45:], self.queue_hist[-45:]

    def _queued(self):
        return [
            j
            for j in self.store.jobs.values()
            if j.status == JobStatus.QUEUED and j.current_lease_id is None
        ]

    def _provider(self, pid):
        for p in self.providers:
            if p.provider_id == pid:
                return p
        raise FaultError(f"unknown provider {pid!r}")

    def _secs(self, dt):
        return None if dt is None else (dt - START).total_seconds()

    def frame(self, with_log=False):
        leases = self.store.leases.values()
        nodes = []
        for p in self.providers:
            pid = p.provider_id
            rec = self.store.providers[pid]
            live = next((x for x in leases if x.provider_id == pid and x.status in LIVE), None)
            lease = None
            if live:
                job = self.store.jobs[live.job_id]
                lease = {
                    "job": self.labels.get(live.job_id),
                    "status": live.status.value,
                    "attempt": job.attempt_count,
                }
                if (
                    live.status == LeaseStatus.ACTIVE
                    and p.lease_id == live.lease_id
                    and p.job_started_at
                ):
                    lease["start"] = self._secs(p.job_started_at)
                    lease["end"] = self._secs(p.job_finishes_at)
            nodes.append(
                {
                    "id": pid,
                    "label": self.label_of[pid],
                    "gpu": rec.capabilities.gpu_model,
                    "vram": rec.capabilities.vram_mb // 1024,
                    "real_vram": self.real_vram[pid] // 1024 if pid in self.real_vram else None,
                    "runtimes": rec.capabilities.runtimes,
                    "tiers": rec.accepted_tiers,
                    "status": rec.status.value,
                    "fault": self.fault.get(pid),
                    "last_hb": self._secs(rec.last_heartbeat_at),
                    "heartbeating": p.is_heartbeating,
                    "job_sec": p.job_duration_sec,
                    "lease": lease,
                }
            )
        queue = [
            {
                "id": self.labels.get(j.job_id),
                "vram": j.required_vram_mb // 1024,
                "tier": j.tier,
                "retry": j.attempt_count > 0,
            }
            for j in self._queued()
        ]
        jobs = list(self.store.jobs.values())
        done = sum(j.status == JobStatus.COMPLETED for j in jobs)
        failed = sum(j.status == JobStatus.FAILED for j in jobs)
        lat = sorted(
            self.first_offer_at[j] - self.submitted_at[j]
            for j in self.first_offer_at
            if self.first_offer_at[j] >= self.t - 20
        )
        pct = lambda q: lat[min(len(lat) - 1, int(q * len(lat)))] if lat else None  # noqa: E731
        f = {
            "source": "coordinator-demo",
            "t": self.t,
            "tour": self.tour,
            "tour_len": TOUR_LEN,
            "nodes": nodes,
            "queue": queue,
            "counts": {
                "queued": len(queue),
                "offered": sum(x.status == LeaseStatus.OFFERED for x in leases),
                "running": sum(x.status == LeaseStatus.ACTIVE for x in leases),
                "completed": done,
                "submitted": len(jobs),
            },
            "metrics": {
                "util": self.util_hist[-1] if self.util_hist else 0,
                "p50": pct(0.5),
                "p95": pct(0.95),
                "throughput": sum(c > self.t - 10 for c in self.completions) * 6,
                "success": done / (done + failed) if done + failed else None,
            },
            "rel": dict(self.rel),
            "hist": {"util": list(self.util_hist), "queue": list(self.queue_hist)},
            "config": {
                "heartbeat_timeout": self.settings.heartbeat_timeout_seconds,
                "offer_timeout": self.settings.offer_timeout_seconds,
                "max_attempts": self.settings.max_attempts,
                "queue_timeout": self.settings.queue_timeout_seconds,
                "lease_duration": self.settings.lease_duration_seconds,
            },
            "events": self.events,
        }
        if with_log:
            f["log"] = self.log[-80:]
        return f


async def new_engine(tour: bool, until: int = 0) -> Engine:
    """A fresh run, fast-forwarded to second `until` (the run is seeded, so this is
    exactly the state the run reaches by playing)."""
    engine = Engine(tour)
    await engine.start()
    for _ in range(until):
        await engine.tick()
    return engine
