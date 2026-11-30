"""Decide how a failed attempt should be retried."""

from enum import Enum
from typing import Optional

from coordinator.models.job import Job
from coordinator.models.lease import FailureReason, InternalReason


class RetryAction(str, Enum):
    RETRY_ANY = "RETRY_ANY"
    RETRY_ELSEWHERE = "RETRY_ELSEWHERE"
    FAIL = "FAIL"


_FAILURE_ACTIONS = {
    FailureReason.CAPABILITY_MISMATCH.value: RetryAction.RETRY_ELSEWHERE,
    FailureReason.DISK_FULL.value: RetryAction.RETRY_ELSEWHERE,
    InternalReason.EXECUTION_TIMEOUT.value: RetryAction.RETRY_ELSEWHERE,
}


def failure_action(reason: Optional[str]) -> RetryAction:
    return _FAILURE_ACTIONS.get(reason or "", RetryAction.RETRY_ANY)


def should_retry(job: Job, reason: Optional[str], max_attempts: int) -> bool:
    return job.attempt_count < max_attempts and failure_action(reason) is not RetryAction.FAIL
