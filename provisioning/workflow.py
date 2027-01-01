"""ProvisionEnvironmentWorkflow: request -> approval -> resources -> verified.

Happy path
  validate -> plan (cost estimate) -> wait for approval (durable, days if needed)
  -> network -> [database (start + poll) || IAM & secrets] -> K8s namespace
  -> mesh/LB registration -> DNS -> observability -> verify -> READY

Failure path (saga)
  Each step registers its undo action BEFORE it runs. Undo actions are
  idempotent deletes, so registering early is harmless when nothing was
  created -- and it covers the nasty case where a create succeeded but the
  response was lost. On a non-retryable failure (or retries exhausted, or
  cancellation) the undo actions run in reverse order. If an undo action
  keeps failing, the workflow does not give up silently: it moves to
  NEEDS_ATTENTION, lists the orphaned resources, and waits for an operator.

Idempotency across requests
  Workflow ID = env-<env_id>. Submitting the same env_id while a run is in
  flight attaches to that run (WorkflowIDConflictPolicy.USE_EXISTING in the
  client). After a run has finished, a new run may start; every create is
  find-or-create, so anything left behind is adopted, not duplicated.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any, Callable

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError

with workflow.unsafe.imports_passed_through():
    from .activities import ProvisioningActivities as A
    from .models import (SA_STAGE, ApprovalDecision, EnvRequest, EnvStatus,
                         OperatorAction, Plan, ProvisionResult, ResourceRef,
                         Status, StepInput, StepRecord)

# Retry transient cloud errors with backoff; stop immediately on errors that
# retrying cannot fix. (Short limits so the demo runs in seconds; in
# production the attempts / intervals would be larger, per step.)
STEP_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=10),
    maximum_attempts=5,
    non_retryable_error_types=["InvalidRequest", "ResourceConflict",
                               "QuotaExceeded", "InvalidConfiguration"],
)
UNDO_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=10),
    maximum_attempts=5,
)
STEP_TIMEOUT = timedelta(seconds=60)


@workflow.defn
class ProvisionEnvironmentWorkflow:
    def __init__(self) -> None:
        self._req: EnvRequest | None = None
        self._status = Status.VALIDATING
        self._stage = "validate"
        self._steps: dict[str, StepRecord] = {}
        self._undo: list[tuple[str, Callable]] = []  # (step name, undo activity)
        self._plan: Plan | None = None
        self._decision: ApprovalDecision | None = None
        self._operator: OperatorAction | None = None
        self._error = ""
        self._orphans: list[str] = []
        self._endpoint = ""

    # =================================================================== run

    @workflow.run
    async def run(self, req: EnvRequest) -> ProvisionResult:
        self._req = req
        self._set(Status.VALIDATING, "validate")
        await self._call(A.validate_request, req)
        self._plan = await self._call(A.plan_environment, req)

        # ---- Approval gate: after the plan, before any money is spent.
        self._set(Status.AWAITING_APPROVAL, "approval")
        await self._call(A.notify, f"[{req.env_id}] approval needed: {len(self._plan.resources)} "
                                   f"resources, ~${self._plan.estimated_monthly_cost_usd:.0f}/month")
        try:
            await workflow.wait_condition(
                lambda: self._decision is not None,
                timeout=timedelta(seconds=req.approval_timeout_seconds))
        except asyncio.TimeoutError:
            self._set(Status.EXPIRED, "approval")
            await self._call(A.notify, f"[{req.env_id}] approval expired; nothing was created")
            return self._result()
        assert self._decision is not None
        if not self._decision.approved:
            self._set(Status.REJECTED, "approval")
            await self._call(A.notify, f"[{req.env_id}] rejected by {self._decision.approver}")
            return self._result()

        # ---- Provision; on any failure, compensate.
        try:
            await self._provision(req)
        except asyncio.CancelledError:
            self._error = "workflow cancelled"
            await self._roll_back(req)  # clean up even when cancelled ...
            raise                       # ... then report the cancellation
        except (ActivityError, ApplicationError) as err:
            self._error = _describe(err)
            await self._roll_back(req)  # always raises
        self._set(Status.READY, "done")
        await self._call(A.notify, f"[{req.env_id}] READY at {self._endpoint}")
        return self._result()

    async def _provision(self, req: EnvRequest) -> None:
        base = StepInput(env_id=req.env_id, team=req.team, size=req.size)
        self._set(Status.PROVISIONING, "network")
        net = await self._step("network", A.create_network, A.delete_network, base)
        vpc = StepInput(**{**base.__dict__, "depends_on": {"vpc_id": net.attributes["vpc_id"]}})

        # Database and IAM both only need the network — run them in parallel.
        self._set(Status.PROVISIONING, "database+iam")
        db_ref, iam_ref = await asyncio.gather(
            self._database(req, vpc),
            self._step("iam", A.create_iam, A.delete_iam, base),
            return_exceptions=True)
        for r in (db_ref, iam_ref):
            if isinstance(r, BaseException):
                raise r

        # Secrets needs the DB endpoint (connection string) and the IAM role ARN
        # (to scope the resource policy). It runs after both complete.
        self._set(Status.PROVISIONING, "secrets")
        secrets_inp = StepInput(**{**base.__dict__, "depends_on": {
            "db_endpoint": db_ref.attributes.get("endpoint", ""),
            "role_arn": iam_ref.attributes.get("role_arn", ""),
        }})
        await self._step("secrets", A.create_secrets, A.delete_secrets, secrets_inp)

        for name, do, undo in [
            ("namespace", A.create_namespace, A.delete_namespace),
            ("ingress", A.register_ingress, A.deregister_ingress),
            ("dns", A.create_dns, A.delete_dns),
            ("observability", A.register_observability, A.deregister_observability),
        ]:
            self._set(Status.PROVISIONING, name)
            await self._step(name, do, undo, base)

        self._set(Status.VERIFYING, "verify")
        self._steps["verify"] = StepRecord("verify", "running")
        result = await workflow.execute_activity_method(
            A.verify_environment, base, start_to_close_timeout=timedelta(minutes=5),
            heartbeat_timeout=timedelta(seconds=10), retry_policy=STEP_RETRY)
        self._steps["verify"].state = "done"
        self._steps["verify"].detail = ", ".join(result.checks)
        self._endpoint = result.endpoint

    # ================================================================= steps

    async def _step(self, name: str, do: Callable, undo: Callable,
                    inp: StepInput) -> ResourceRef:
        rec = self._steps[name] = StepRecord(name, "running")
        # Register the undo BEFORE the create: deletes are idempotent, and a
        # create whose response is lost may still have created something.
        self._undo.append((name, undo))
        try:
            ref: ResourceRef = await workflow.execute_activity_method(
                do, inp, start_to_close_timeout=STEP_TIMEOUT, retry_policy=STEP_RETRY)
        except ActivityError as e:
            rec.state, rec.detail = "failed", _describe(e)
            raise
        rec.state, rec.resource_id = "done", ref.resource_id
        rec.detail = "adopted existing" if ref.adopted else "created"
        return ref

    async def _database(self, req: EnvRequest, inp: StepInput) -> ResourceRef:
        """Long-running resource: start it, then poll with durable timers.
        A worker restart in the middle is a non-event -- the timer and the
        loop position live in the event history, not in worker memory."""
        rec = self._steps["database"] = StepRecord("database", "running")
        self._undo.append(("database", A.delete_database))
        try:
            ref: ResourceRef = await workflow.execute_activity_method(
                A.start_database, inp, start_to_close_timeout=STEP_TIMEOUT,
                retry_policy=STEP_RETRY)
            rec.resource_id = ref.resource_id
            deadline = workflow.now() + timedelta(seconds=req.db_max_wait_seconds)
            while True:
                st = await workflow.execute_activity_method(
                    A.get_database_status, req.env_id,
                    start_to_close_timeout=timedelta(seconds=30), retry_policy=STEP_RETRY)
                rec.detail = st.state
                if st.state == "available":
                    rec.state = "done"
                    rec.detail = "adopted existing" if ref.adopted else "available"
                    return ref
                if st.state == "failed":
                    raise ApplicationError("database entered failed state",
                                           type="DatabaseFailed", non_retryable=True)
                if workflow.now() >= deadline:
                    raise ApplicationError("database not available in time",
                                           type="DatabaseTimeout", non_retryable=True)
                await workflow.sleep(timedelta(seconds=req.db_poll_interval_seconds))
        except (ActivityError, ApplicationError) as e:
            rec.state, rec.detail = "failed", _describe(e)
            raise

    # ========================================================== compensation

    async def _roll_back(self, req: EnvRequest) -> None:
        self._set(Status.COMPENSATING, "rollback")
        await self._call(A.notify, f"[{req.env_id}] provisioning failed ({self._error}); "
                                   f"rolling back {len(self._undo)} steps")
        pending = list(reversed(self._undo))  # reverse dependency order
        while True:
            failed: list[tuple[str, Callable]] = []
            for name, undo in pending:
                rec = self._steps.setdefault(name, StepRecord(name, "pending"))
                try:
                    await workflow.execute_activity_method(
                        undo, req.env_id, start_to_close_timeout=STEP_TIMEOUT,
                        retry_policy=UNDO_RETRY)
                    # Keep "failed" on the step that broke; mark the rest undone.
                    if rec.state != "failed":
                        rec.state = "compensated"
                except ActivityError as e:
                    rec.state, rec.detail = "compensation_failed", _describe(e)
                    failed.append((name, undo))
            if not failed:
                self._set(Status.ROLLED_BACK, "rollback")
                await self._call(A.notify, f"[{req.env_id}] rolled back cleanly")
                raise ApplicationError(
                    f"Provisioning failed and was rolled back: {self._error}",
                    type="ProvisioningFailed", non_retryable=True)

            # Never fail silently with resources left behind.
            self._orphans = [n for n, _ in failed]
            # Reset operator BEFORE setting NEEDS_ATTENTION so an update that
            # arrives during A.notify is not overwritten after the fact.
            self._operator = None
            self._set(Status.NEEDS_ATTENTION, "rollback")
            await self._call(A.notify, f"[{req.env_id}] cleanup incomplete, operator needed: "
                                       f"{self._orphans}")
            try:
                await workflow.wait_condition(
                    lambda: self._operator is not None,
                    timeout=timedelta(seconds=req.cleanup_wait_seconds))
            except asyncio.TimeoutError:
                pass
            if self._operator and self._operator.action == "retry_cleanup":
                self._set(Status.COMPENSATING, "rollback")
                pending = failed
                continue
            self._set(Status.ABANDONED, "rollback")
            raise ApplicationError(
                f"Provisioning failed; resources left for manual cleanup: {self._orphans}",
                type="ProvisioningFailedWithOrphans", non_retryable=True)

    # ======================================================= updates / query

    @workflow.update
    def decide(self, decision: ApprovalDecision) -> str:
        """Approve or reject. An Update (not a Signal) so the approver gets an
        immediate answer -- including a rejection if it is too late."""
        self._decision = decision
        return f"{'approved' if decision.approved else 'rejected'} by {decision.approver}"

    @decide.validator
    def _validate_decide(self, decision: ApprovalDecision) -> None:
        if self._status != Status.AWAITING_APPROVAL:
            raise ValueError(f"not awaiting approval (status is {self._status})")
        if not decision.approver:
            raise ValueError("approver is required for the audit trail")

    @workflow.update
    def resolve_cleanup(self, action: OperatorAction) -> str:
        self._operator = action
        return f"{action.action} by {action.operator}"

    @resolve_cleanup.validator
    def _validate_resolve(self, action: OperatorAction) -> None:
        if self._status != Status.NEEDS_ATTENTION:
            raise ValueError(f"no cleanup pending (status is {self._status})")
        if action.action not in ("retry_cleanup", "abandon"):
            raise ValueError("action must be retry_cleanup or abandon")

    @workflow.query
    def status(self) -> EnvStatus:
        """What the portal / on-call sees for 'what happened to env X?'."""
        return EnvStatus(
            env_id=self._req.env_id if self._req else "", status=self._status,
            stage=self._stage, steps=list(self._steps.values()), plan=self._plan,
            approval=self._decision, error=self._error,
            orphaned_resources=self._orphans, endpoint=self._endpoint)

    # =============================================================== helpers

    def _set(self, status: str, stage: str) -> None:
        self._status, self._stage = status, stage
        workflow.upsert_search_attributes([SA_STAGE.value_set(status)])
        workflow.logger.info("status=%s stage=%s", status, stage)

    async def _call(self, fn: Callable, arg: Any) -> Any:
        return await workflow.execute_activity_method(
            fn, arg, start_to_close_timeout=STEP_TIMEOUT, retry_policy=STEP_RETRY)

    def _result(self) -> ProvisionResult:
        return ProvisionResult(env_id=self._req.env_id if self._req else "",
                               status=self._status, endpoint=self._endpoint,
                               error=self._error, orphaned_resources=self._orphans)


def _describe(err: BaseException) -> str:
    cause = err.cause if isinstance(err, ActivityError) and err.cause else err
    kind = getattr(cause, "type", None) or type(cause).__name__
    message = getattr(cause, "message", None) or str(cause)
    return f"{kind}: {message}"
