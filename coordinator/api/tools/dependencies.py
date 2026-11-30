"""Shared FastAPI dependencies: hand the Store, the settings and the current time to routes.

Why this file exists (it is not in the original scaffold layout):
- Routes need to pass "the one Store" to services, but must not create it themselves.
  If each route did `Store()`, every request would get its own empty Store.
- The app creates one Store at startup and keeps it on app.state; these functions
  just fetch it. Routes still never read or write Store data: they only pass the
  object to a service. So the flow stays API -> Service -> Store.
- Tests build a new app per test (create_app), so each test gets a fresh Store and
  a fixed clock without touching global state.
"""

from datetime import datetime
from secrets import compare_digest
from typing import Optional

from fastapi import Depends, Request, Security
from fastapi.security import APIKeyHeader

from coordinator.api.tools.errors import ApiError
from coordinator.settings import Settings
from coordinator.store import Store

api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


# These are async on purpose.
# FastAPI sends a plain def dependency to a worker thread and back on every request.
# These only read app.state, read the clock, or compare the key.


async def get_store(request: Request) -> Store:
    # The app owns one Store (created in its lifespan). Reading it from app.state
    # lets each test app get a fresh, isolated Store.
    return request.app.state.store


async def get_settings(request: Request) -> Settings:
    # create_app loads the settings once. A test app can pass its own.
    # Routes hand services only the numbers they need, not the whole Settings.
    return request.app.state.settings


async def require_api_key(
    api_key: Optional[str] = Security(api_key_header),
    settings: Settings = Depends(get_settings),
) -> None:
    if api_key is None or not compare_digest(
        api_key.encode(), settings.api_key.get_secret_value().encode()
    ):
        raise ApiError(401, "INVALID_API_KEY", "Missing or invalid X-API-Key")


async def get_received_at(request: Request) -> datetime:
    # Resolved before the handler runs, so the time is taken when the request
    # arrives, not after waiting for the Store lock.
    return request.app.state.clock()
