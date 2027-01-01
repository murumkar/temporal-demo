"""Activities: the only code that touches the outside world.

Design rules (each one maps to a question the panel will ask):
  * Every create is idempotent (find-or-create by deterministic name + tags),
    so a retry after an ambiguous timeout adopts the resource instead of
    creating a duplicate.
  * Every delete is idempotent ("delete if it exists"), so compensation is
    safe to retry and safe to re-run.
  * Errors are classified once, here: transient -> retry; permanent ->
    ApplicationError(non_retryable=True) so the workflow stops retrying and
    starts compensating.
  * Activities are synchronous (boto3 is), run in a thread pool by the worker.
"""

from __future__ import annotations

import functools
import re
import time
from typing import Callable, TypeVar

from temporalio import activity
from temporalio.exceptions import ApplicationError

from .cloud import Cloud, PermanentCloudError, TransientCloudError
from .cloud.fake import COST_PER_MONTH
from .models import (DatabaseStatus, EnvRequest, Plan, ResourceRef, StepInput,
                     VerifyResult)

T = TypeVar("T")

ENV_ID_PATTERN = re.compile(r"^[a-z0-9][a-z0-9-]{2,29}$")
HEALTH_CHECKS = ["db_connect", "secret_readable", "namespace_ready",
                 "lb_healthy", "dns_resolves", "smoke_request"]


def classify_errors(fn: Callable[..., T]) -> Callable[..., T]:
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except PermanentCloudError as e:
            # Non-retryable: retrying a quota or config error just burns time.
            raise ApplicationError(e.message, type=e.code, non_retryable=True) from e
        except TransientCloudError:
            raise  # plain exception -> Temporal retries per the retry policy
    return wrapper


def _ref(kind: str, result: dict) -> ResourceRef:
    attrs = {k: v for k, v in result.items() if k not in ("resource_id", "adopted")}
    if result.get("adopted"):
        activity.logger.info("%s %s already existed with our tags: adopted",
                             kind, result["resource_id"])
    return ResourceRef(kind=kind, resource_id=result["resource_id"],
                       adopted=bool(result.get("adopted")), attributes=attrs)


class ProvisioningActivities:
    def __init__(self, cloud: Cloud):
        self.cloud = cloud

    # ----------------------------------------------------------- validation

    @activity.defn
    @classify_errors
    def validate_request(self, req: EnvRequest) -> None:
        if not ENV_ID_PATTERN.match(req.env_id):
            raise PermanentCloudError("InvalidRequest", f"bad env_id {req.env_id!r}")
        if req.size not in COST_PER_MONTH:
            raise PermanentCloudError("InvalidRequest", f"unknown size {req.size!r}")

    @activity.defn
    @classify_errors
    def plan_environment(self, req: EnvRequest) -> Plan:
        costs = COST_PER_MONTH[req.size]
        return Plan(env_id=req.env_id, resources=list(costs),
                    estimated_monthly_cost_usd=float(sum(costs.values())))

    # --------------------------------------------------------------- network

    @activity.defn
    @classify_errors
    def create_network(self, inp: StepInput) -> ResourceRef:
        return _ref("network", self.cloud.create_network(inp.env_id, inp.team, inp.size))

    @activity.defn
    @classify_errors
    def delete_network(self, env_id: str) -> None:
        self.cloud.delete_network(env_id)

    # -------------------------------------------------------------- database

    @activity.defn
    @classify_errors
    def start_database(self, inp: StepInput) -> ResourceRef:
        """Kick off creation and return. The workflow polls with durable timers,
        so no worker slot is held for the 10-20 minutes a real DB takes."""
        return _ref("database", self.cloud.create_database(
            inp.env_id, inp.team, inp.size, inp.depends_on["vpc_id"]))

    @activity.defn
    @classify_errors
    def get_database_status(self, env_id: str) -> DatabaseStatus:
        r = self.cloud.get_database(env_id)
        return DatabaseStatus(resource_id=r["resource_id"], state=r["state"],
                              endpoint=r["endpoint"])

    @activity.defn
    @classify_errors
    def delete_database(self, env_id: str) -> None:
        self.cloud.delete_database(env_id)

    # -------------------------------------------------------------------- IAM

    @activity.defn
    @classify_errors
    def create_iam(self, inp: StepInput) -> ResourceRef:
        return _ref("iam", self.cloud.create_iam(inp.env_id, inp.team))

    @activity.defn
    @classify_errors
    def delete_iam(self, env_id: str) -> None:
        self.cloud.delete_iam(env_id)

    # ------------------------------------------------------- Secrets Manager

    @activity.defn
    @classify_errors
    def create_secrets(self, inp: StepInput) -> ResourceRef:
        return _ref("secrets", self.cloud.create_secrets(
            inp.env_id, inp.team,
            inp.depends_on["db_endpoint"],
            inp.depends_on["role_arn"]))

    @activity.defn
    @classify_errors
    def delete_secrets(self, env_id: str) -> None:
        self.cloud.delete_secrets(env_id)

    # ------------------------------------------------------------- namespace

    @activity.defn
    @classify_errors
    def create_namespace(self, inp: StepInput) -> ResourceRef:
        return _ref("namespace", self.cloud.create_namespace(inp.env_id, inp.team))

    @activity.defn
    @classify_errors
    def delete_namespace(self, env_id: str) -> None:
        self.cloud.delete_namespace(env_id)

    # ------------------------------------------------------ mesh / LB, DNS

    @activity.defn
    @classify_errors
    def register_ingress(self, inp: StepInput) -> ResourceRef:
        return _ref("ingress", self.cloud.register_ingress(inp.env_id, inp.team))

    @activity.defn
    @classify_errors
    def deregister_ingress(self, env_id: str) -> None:
        self.cloud.deregister_ingress(env_id)

    @activity.defn
    @classify_errors
    def create_dns(self, inp: StepInput) -> ResourceRef:
        return _ref("dns", self.cloud.create_dns(inp.env_id, inp.team))

    @activity.defn
    @classify_errors
    def delete_dns(self, env_id: str) -> None:
        self.cloud.delete_dns(env_id)

    # --------------------------------------------------------- observability

    @activity.defn
    @classify_errors
    def register_observability(self, inp: StepInput) -> ResourceRef:
        return _ref("observability", self.cloud.register_observability(inp.env_id, inp.team))

    @activity.defn
    @classify_errors
    def deregister_observability(self, env_id: str) -> None:
        self.cloud.deregister_observability(env_id)

    # ---------------------------------------------------------------- verify

    @activity.defn
    @classify_errors
    def verify_environment(self, inp: StepInput) -> VerifyResult:
        """Runs health checks one by one, heartbeating progress. If the worker
        dies mid-way, the retry resumes from the last completed check
        (heartbeat details) instead of starting over."""
        info = activity.info()
        done: list[str] = list(info.heartbeat_details[0]) if info.heartbeat_details else []
        if done:
            activity.logger.info("Resuming verification after %s", done)
        for check in HEALTH_CHECKS:
            if check in done:
                continue
            if not self.cloud.health_check(inp.env_id, check):
                raise TransientCloudError(f"health check {check} not passing yet")
            done.append(check)
            activity.heartbeat(done)
        return VerifyResult(healthy=True,
                            endpoint=f"https://{inp.env_id}.envs.northwind.internal",
                            checks=done)

    # ---------------------------------------------------------------- notify

    @activity.defn
    def notify(self, message: str) -> None:
        # In production: Slack / email / the portal. Here: the worker log.
        activity.logger.info("NOTIFY: %s", message)
        time.sleep(0.1)

    def all(self) -> list:
        return [getattr(self, n) for n in dir(self)
                if hasattr(getattr(self, n), "__temporal_activity_definition")]
