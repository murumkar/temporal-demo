"""Data types shared by the workflow, activities, worker and CLI.

Everything here is a plain dataclass so Temporal's default JSON converter can
serialize it, and so the event history stays readable in the Temporal UI.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

from temporalio.common import SearchAttributeKey

TASK_QUEUE = "env-provisioning"

# Custom search attributes, so support and on-call can answer
# "what happened to environment X?" from the Temporal UI or CLI.
# Register them on the dev server with --search-attribute (see README).
SA_ENV_ID = SearchAttributeKey.for_keyword("EnvId")
SA_TEAM = SearchAttributeKey.for_keyword("Team")
SA_STAGE = SearchAttributeKey.for_keyword("ProvisionStage")
SEARCH_ATTRIBUTES = [SA_ENV_ID, SA_TEAM, SA_STAGE]


def workflow_id_for(env_id: str) -> str:
    """The environment ID *is* the idempotency key: one workflow per env."""
    return f"env-{env_id}"


# --- Workflow input / output -------------------------------------------------


@dataclass
class EnvRequest:
    env_id: str
    team: str
    requested_by: str
    size: str = "small"  # small | medium | large
    # Durations are inputs so the demo can run in seconds and production in days.
    approval_timeout_seconds: int = 24 * 3600
    db_poll_interval_seconds: int = 5
    db_max_wait_seconds: int = 30 * 60
    cleanup_wait_seconds: int = 7 * 24 * 3600  # how long to wait for an operator


@dataclass
class ApprovalDecision:
    approved: bool
    approver: str
    comment: str = ""


@dataclass
class OperatorAction:
    """Sent by an operator when cleanup could not finish on its own."""

    action: str  # "retry_cleanup" | "abandon"
    operator: str
    comment: str = ""


@dataclass
class StepRecord:
    name: str
    state: str  # pending | running | done | failed | compensated | compensation_failed
    resource_id: str = ""
    detail: str = ""


@dataclass
class EnvStatus:
    env_id: str
    status: str  # see Status below
    stage: str
    steps: list[StepRecord] = field(default_factory=list)
    plan: Optional["Plan"] = None
    approval: Optional[ApprovalDecision] = None
    error: str = ""
    orphaned_resources: list[str] = field(default_factory=list)
    endpoint: str = ""


@dataclass
class ProvisionResult:
    env_id: str
    status: str
    endpoint: str = ""
    error: str = ""
    orphaned_resources: list[str] = field(default_factory=list)


class Status:
    VALIDATING = "VALIDATING"
    AWAITING_APPROVAL = "AWAITING_APPROVAL"
    PROVISIONING = "PROVISIONING"
    VERIFYING = "VERIFYING"
    READY = "READY"
    REJECTED = "REJECTED"
    EXPIRED = "APPROVAL_EXPIRED"
    COMPENSATING = "COMPENSATING"
    ROLLED_BACK = "ROLLED_BACK"
    NEEDS_ATTENTION = "NEEDS_ATTENTION"
    ABANDONED = "ABANDONED_WITH_ORPHANS"


# --- Activity inputs / outputs -----------------------------------------------


@dataclass
class Plan:
    env_id: str
    resources: list[str]
    estimated_monthly_cost_usd: float


@dataclass
class ResourceRef:
    """What a create step returns. `adopted` is True when the resource already
    existed with our tags and matching spec (a safe retry or a resubmission)."""

    kind: str
    resource_id: str
    adopted: bool = False
    attributes: dict = field(default_factory=dict)


@dataclass
class StepInput:
    env_id: str
    team: str
    size: str = "small"
    depends_on: dict = field(default_factory=dict)  # e.g. {"vpc_id": "..."}


@dataclass
class DatabaseStatus:
    resource_id: str
    state: str  # creating | available | failed
    endpoint: str = ""


@dataclass
class VerifyResult:
    healthy: bool
    endpoint: str
    checks: list[str] = field(default_factory=list)
