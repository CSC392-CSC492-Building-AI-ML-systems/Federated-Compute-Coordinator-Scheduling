# Coordinator architecture skeleton

**This is a team design scaffold, not a working backend.** Business operations
raise `NotImplementedError`; model classes are placeholders. Function names
and signatures are examples to discuss, not a finalized API contract.

| Location | Responsibility |
| --- | --- |
| `app.py` | Assemble FastAPI and routers |
| `api/` | Handle HTTP input/output and call services |
| `services/` | Implement complete business operations |
| `policies/` | Decide matching, retry, and health rules |
| `models/` | Define data fields and states |
| `store.py` | Own shared data and locking |
| `scheduler.py` | Match waiting jobs to providers |
| `monitor.py` | Handle timeouts and background checks |

Normal flow: **API → Service → Store**. Services and background workers use
policies to make decisions. An update involving a Job, Lease, and Provider
should share one atomic boundary; the team will implement that boundary.

Start reading with `api/providers.py` and `services/provider_service.py`.
Leave business rules, data fields, authentication, and lifecycle details for
team implementation. No business endpoints or background loops are wired yet.

```powershell
python -m pip install -r requirements.txt
python -m pytest tests/ -v
uvicorn coordinator.app:app --reload
```

Open [Swagger UI](http://127.0.0.1:8000/docs), select **Authorize**, and enter
`test-key` for the local demo. Try `GET /status` to see counts by state.
On a fresh start, all counts are zero.

For a standalone deployment, set `COORDINATOR_API_KEY` before startup.
Clients send the configured key in the `X-API-Key` header.

CI runs skeleton import/layout checks and pre-commit style checks when a PR opens, reopens, or receives commits.
A green check means the scaffold is intact, **not that backend features work**.
Add behavior tests as the team implements each feature.

Before committing, install the local Git hook once:

```powershell
python -m pre_commit install
```

After that, `git commit` automatically runs basic file checks plus Ruff's
style, import-order, and formatting checks. Use `python -m pre_commit run
--all-files` to run the same checks manually.

`docs/`, `ANALYSIS.md`, and `harness/` are earlier design/reference material;
they do not describe implemented functionality in this scaffold. The old
implementation and its tests were archived outside the project before removal.
