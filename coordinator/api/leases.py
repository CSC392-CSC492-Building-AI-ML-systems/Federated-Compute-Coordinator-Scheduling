"""Leases HTTP routes: validate input, call services, return responses."""

from datetime import datetime

from fastapi import APIRouter, Depends

from coordinator.api.tools.dependencies import get_received_at, get_settings, get_store
from coordinator.api.tools.errors import ApiError
from coordinator.models.lease import (
    AcceptResponse,
    Lease,
    LeaseActionRequest,
    ProviderLeaseOffersResponse,
    RejectRequest,
    RejectResponse,
    RenewRequest,
    RenewResponse,
    ReportRequest,
    ReportResponse,
    StartedResponse,
)
from coordinator.services.lease_service import (
    DrainDeadlinePassed,
    InvalidJobState,
    InvalidLeaseState,
    LeaseExpired,
    LeaseNotCurrent,
    LeaseNotFound,
    LeaseProviderMismatch,
    OfferExpired,
    ProviderNotActive,
    ProviderNotFound,
    accept_lease,
    get_lease,
    get_provider_lease_offers,
    mark_lease_started,
    reject_lease,
    renew_lease,
    report_lease,
)
from coordinator.settings import Settings
from coordinator.store import Store

router = APIRouter()


@router.get(
    "/providers/{provider_id}/lease-offers",
    status_code=200,
    response_model=ProviderLeaseOffersResponse,
    responses={
        200: {
            "content": {
                "application/json": {
                    "example": {
                        "offers": [
                            {
                                "lease": {
                                    "lease_id": "lease-1",
                                    "job_id": "job-1",
                                    "provider_id": "provider-a",
                                    "status": "OFFERED",
                                    "offer_deadline": "2026-09-28T12:00:05Z",
                                    "created_at": "2026-09-28T12:00:00Z",
                                },
                                "requirements": {
                                    "required_vram_mb": 24576,
                                    "gpu_models": ["RTX4090"],
                                    "required_runtime": "cuda12",
                                    "tier": "tier1",
                                },
                            }
                        ]
                    }
                }
            }
        }
    },
)
async def get_lease_offers(
    provider_id: str,
    store: Store = Depends(get_store),
    received_at: datetime = Depends(get_received_at),
):
    """List a Provider's unexpired offers.

    Each item in `offers` contains its `lease` and job `requirements`.
    Lease fields that have yet to be set are returned as `null`.
    """
    try:
        return await get_provider_lease_offers(store, provider_id, received_at)
    except ProviderNotFound as exc:
        raise ApiError(404, "PROVIDER_NOT_FOUND", str(exc)) from exc


@router.post(
    "/leases/{lease_id}/reject",
    status_code=200,
    response_model=RejectResponse,
)
async def reject_lease_endpoint(
    lease_id: str,
    request: RejectRequest,
    store: Store = Depends(get_store),
    received_at: datetime = Depends(get_received_at),
):
    try:
        return await reject_lease(store, lease_id, request, now=received_at)
    except LeaseNotFound as e:
        raise ApiError(404, "LEASE_NOT_FOUND", str(e)) from e
    except LeaseProviderMismatch as e:
        raise ApiError(403, "LEASE_PROVIDER_MISMATCH", str(e)) from e
    except InvalidLeaseState as e:
        raise ApiError(409, "INVALID_LEASE_STATE", str(e)) from e
    except OfferExpired as e:
        raise ApiError(409, "OFFER_EXPIRED", str(e)) from e


@router.get("/leases/{lease_id}", status_code=200, response_model=Lease)
async def get_lease_endpoint(lease_id: str, store: Store = Depends(get_store)):
    """Endpoint to read one Lease, whatever its status."""
    # 1, lease found -> 200 with the full Lease record
    # 2, lease not found -> 404 LEASE_NOT_FOUND, same code as the reject route
    try:
        return await get_lease(store, lease_id)
    except LeaseNotFound as exc:
        raise ApiError(404, "LEASE_NOT_FOUND", str(exc)) from exc


@router.post("/leases/{lease_id}/accept", status_code=200, response_model=AcceptResponse)
async def accept_lease_endpoint(
    lease_id: str,
    request: LeaseActionRequest,
    store: Store = Depends(get_store),
    received_at: datetime = Depends(get_received_at),
    settings: Settings = Depends(get_settings),
):
    """Endpoint for a Provider to accept an offered Lease."""
    try:
        return await accept_lease(
            store, lease_id, request, received_at, settings.lease_duration_seconds
        )
    except LeaseNotFound as exc:
        raise ApiError(404, "LEASE_NOT_FOUND", str(exc)) from exc
    except LeaseProviderMismatch as exc:
        # 403 matches the reject route. The team may switch both to 409.
        raise ApiError(403, "LEASE_PROVIDER_MISMATCH", str(exc)) from exc
    except InvalidLeaseState as exc:
        raise ApiError(409, "INVALID_LEASE_STATE", str(exc)) from exc
    except OfferExpired as exc:
        raise ApiError(409, "OFFER_EXPIRED", str(exc)) from exc
    except ProviderNotActive as exc:
        raise ApiError(409, "PROVIDER_NOT_ACTIVE", str(exc)) from exc
    except LeaseNotCurrent as exc:
        raise ApiError(409, "LEASE_NOT_CURRENT", str(exc)) from exc


@router.post("/leases/{lease_id}/started", status_code=200, response_model=StartedResponse)
async def mark_lease_started_endpoint(
    lease_id: str,
    request: LeaseActionRequest,
    store: Store = Depends(get_store),
    received_at: datetime = Depends(get_received_at),
):
    """Endpoint for a Provider to confirm that its accepted Job is running."""
    try:
        return await mark_lease_started(store, lease_id, request, received_at)
    except LeaseNotFound as exc:
        raise ApiError(404, "LEASE_NOT_FOUND", str(exc)) from exc
    except LeaseProviderMismatch as exc:
        # 403 matches the reject route. The team may switch both to 409.
        raise ApiError(403, "LEASE_PROVIDER_MISMATCH", str(exc)) from exc
    except InvalidLeaseState as exc:
        raise ApiError(409, "INVALID_LEASE_STATE", str(exc)) from exc
    except LeaseExpired as exc:
        raise ApiError(409, "LEASE_EXPIRED", str(exc)) from exc
    except DrainDeadlinePassed as exc:
        raise ApiError(409, "DRAIN_DEADLINE_PASSED", str(exc)) from exc
    except ProviderNotActive as exc:
        raise ApiError(409, "PROVIDER_NOT_ACTIVE", str(exc)) from exc
    except LeaseNotCurrent as exc:
        raise ApiError(409, "LEASE_NOT_CURRENT", str(exc)) from exc
    except InvalidJobState as exc:
        raise ApiError(409, "INVALID_JOB_STATE", str(exc)) from exc


@router.post("/leases/{lease_id}/renew", status_code=200, response_model=RenewResponse)
async def renew_lease_endpoint(
    lease_id: str,
    request: RenewRequest,
    store: Store = Depends(get_store),
    received_at: datetime = Depends(get_received_at),
    settings: Settings = Depends(get_settings),
):
    """Endpoint for a Provider to get more time for its running Job."""
    try:
        return await renew_lease(
            store, lease_id, request, received_at, settings.max_lease_remaining_seconds
        )
    except LeaseNotFound as exc:
        raise ApiError(404, "LEASE_NOT_FOUND", str(exc)) from exc
    except LeaseProviderMismatch as exc:
        # 403 matches the reject route. The team may switch both to 409.
        raise ApiError(403, "LEASE_PROVIDER_MISMATCH", str(exc)) from exc
    except InvalidLeaseState as exc:
        raise ApiError(409, "INVALID_LEASE_STATE", str(exc)) from exc
    except LeaseExpired as exc:
        raise ApiError(409, "LEASE_EXPIRED", str(exc)) from exc
    except ProviderNotActive as exc:
        raise ApiError(409, "PROVIDER_NOT_ACTIVE", str(exc)) from exc
    except LeaseNotCurrent as exc:
        raise ApiError(409, "LEASE_NOT_CURRENT", str(exc)) from exc
    except InvalidJobState as exc:
        raise ApiError(409, "INVALID_JOB_STATE", str(exc)) from exc
    except DrainDeadlinePassed as exc:
        raise ApiError(409, "DRAIN_DEADLINE_PASSED", str(exc)) from exc


@router.post("/leases/{lease_id}/report", status_code=200, response_model=ReportResponse)
async def report_lease_endpoint(
    lease_id: str,
    request: ReportRequest,
    store: Store = Depends(get_store),
    received_at: datetime = Depends(get_received_at),
    settings: Settings = Depends(get_settings),
):
    """Endpoint for a Provider to report how its Job ended."""
    try:
        return await report_lease(store, lease_id, request, received_at, settings.max_attempts)
    except LeaseNotFound as exc:
        raise ApiError(404, "LEASE_NOT_FOUND", str(exc)) from exc
    except LeaseProviderMismatch as exc:
        # 403 matches the reject route. The team may switch both to 409.
        raise ApiError(403, "LEASE_PROVIDER_MISMATCH", str(exc)) from exc
    except InvalidLeaseState as exc:
        raise ApiError(409, "INVALID_LEASE_STATE", str(exc)) from exc
    except LeaseExpired as exc:
        raise ApiError(409, "LEASE_EXPIRED", str(exc)) from exc
    except DrainDeadlinePassed as exc:
        raise ApiError(409, "DRAIN_DEADLINE_PASSED", str(exc)) from exc
    except ProviderNotActive as exc:
        raise ApiError(409, "PROVIDER_NOT_ACTIVE", str(exc)) from exc
    except LeaseNotCurrent as exc:
        raise ApiError(409, "LEASE_NOT_CURRENT", str(exc)) from exc
    except InvalidJobState as exc:
        raise ApiError(409, "INVALID_JOB_STATE", str(exc)) from exc
