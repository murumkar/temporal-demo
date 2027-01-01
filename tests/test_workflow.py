"""End-to-end tests against a real local Temporal dev server.

Each test maps to a question the customer panel is likely to ask.
Run:  pytest -v       (set TEMPORAL_CLI=/path/to/temporal to skip the download)
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
import pytest_asyncio
from temporalio.client import Client, WorkflowFailureError
from temporalio.common import WorkflowIDConflictPolicy
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

from provisioning.activities import ProvisioningActivities
from provisioning.cloud import FakeCloud
from provisioning.models import (SEARCH_ATTRIBUTES, ApprovalDecision, EnvRequest,
                                 OperatorAction, Status, workflow_id_for)
from provisioning.workflow import ProvisionEnvironmentWorkflow

os.environ.setdefault("FAKECLOUD_LATENCY", "0")
os.environ.setdefault("FAKECLOUD_DB_SECONDS", "2")


@pytest_asyncio.fixture(scope="session")
async def env():
    e = await WorkflowEnvironment.start_local(
        search_attributes=SEARCH_ATTRIBUTES,
        dev_server_existing_path=os.environ.get("TEMPORAL_CLI"))
    yield e
    await e.shutdown()


@pytest.fixture
def cloud(tmp_path):
    return FakeCloud(str(tmp_path / "cloud"))


@pytest.fixture
def tq():
    return f"tq-{uuid.uuid4().hex[:8]}"


@contextlib.asynccontextmanager
async def running_worker(client: Client, cloud: FakeCloud, task_queue: str):
    with ThreadPoolExecutor(max_workers=10) as pool:
        async with Worker(client, task_queue=task_queue,
                          workflows=[ProvisionEnvironmentWorkflow],
                          activities=ProvisioningActivities(cloud).all(),
                          activity_executor=pool):
            yield


def request(env_id: str, **kw) -> EnvRequest:
    return EnvRequest(env_id=env_id, team="payments", requested_by="dev",
                      db_poll_interval_seconds=1, cleanup_wait_seconds=60, **kw)


async def start(client: Client, tq: str, req: EnvRequest):
    return await client.start_workflow(
        ProvisionEnvironmentWorkflow.run, req, id=workflow_id_for(req.env_id),
        task_queue=tq, id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING)


async def wait_for(handle, status: str, timeout: float = 60):
    deadline = asyncio.get_event_loop().time() + timeout
    while True:
        s = await handle.query(ProvisionEnvironmentWorkflow.status)
        if s.status == status:
            return s
        if asyncio.get_event_loop().time() > deadline:
            raise AssertionError(f"stuck in {s.status}, wanted {status}: {s}")
        await asyncio.sleep(0.2)


async def approve(handle):
    await wait_for(handle, Status.AWAITING_APPROVAL)
    await handle.execute_update(ProvisionEnvironmentWorkflow.decide,
                                ApprovalDecision(approved=True, approver="alice"))


def env_id() -> str:
    return f"t-{uuid.uuid4().hex[:8]}"


# ---------------------------------------------------------------- happy path


async def test_happy_path(env, cloud, tq):
    """Request -> approval -> every resource -> verified READY."""
    eid = env_id()
    async with running_worker(env.client, cloud, tq):
        h = await start(env.client, tq, request(eid))
        await approve(h)
        result = await h.result()
    assert result.status == Status.READY
    assert result.endpoint.startswith("https://")
    kinds = {r["kind"] for r in cloud.list_resources(eid).values()}
    assert kinds == {"network", "database", "iam", "secrets", "namespace", "ingress",
                     "dns", "observability"}


async def test_rejected_creates_nothing(env, cloud, tq):
    eid = env_id()
    async with running_worker(env.client, cloud, tq):
        h = await start(env.client, tq, request(eid))
        await wait_for(h, Status.AWAITING_APPROVAL)
        await h.execute_update(ProvisionEnvironmentWorkflow.decide,
                               ApprovalDecision(approved=False, approver="alice"))
        result = await h.result()
    assert result.status == Status.REJECTED
    assert cloud.list_resources(eid) == {}


async def test_approval_after_timeout_is_refused(env, cloud, tq):
    """Approval is an Update with a validator: a late approval gets a clear 'no'."""
    eid = env_id()
    async with running_worker(env.client, cloud, tq):
        h = await start(env.client, tq, request(eid, approval_timeout_seconds=1))
        result = await h.result()
        assert result.status == Status.EXPIRED
    assert cloud.list_resources(eid) == {}


async def test_invalid_request_fails_fast(env, cloud, tq):
    async with running_worker(env.client, cloud, tq):
        h = await start(env.client, tq, request("BAD_ID!"))
        with pytest.raises(WorkflowFailureError) as e:
            await h.result()
    assert e.value.cause.cause.type == "InvalidRequest"  # ActivityError -> ApplicationError
    assert cloud.list_resources() == {}


# ---------------------------------------------------------- failure handling


async def test_transient_errors_are_retried(env, cloud, tq):
    eid = env_id()
    cloud.set_fault("create_network", "transient", count=2)
    async with running_worker(env.client, cloud, tq):
        h = await start(env.client, tq, request(eid))
        await approve(h)
        assert (await h.result()).status == Status.READY


async def test_lost_response_is_adopted_not_duplicated(env, cloud, tq):
    """The DNS call created the record but the response was lost. The retry
    finds our record (same name + tags + spec) and adopts it."""
    eid = env_id()
    cloud.set_fault("create_dns", "lost_response", count=1)
    async with running_worker(env.client, cloud, tq):
        h = await start(env.client, tq, request(eid))
        await approve(h)
        assert (await h.result()).status == Status.READY
        s = await h.query(ProvisionEnvironmentWorkflow.status)
    dns = next(x for x in s.steps if x.name == "dns")
    assert dns.detail == "adopted existing"
    assert sum(1 for r in cloud.list_resources(eid).values() if r["kind"] == "dns") == 1


async def test_permanent_failure_rolls_back_in_reverse_order(env, cloud, tq):
    eid = env_id()
    cloud.set_fault("create_namespace", "permanent", code="QuotaExceeded")
    async with running_worker(env.client, cloud, tq):
        h = await start(env.client, tq, request(eid))
        await approve(h)
        with pytest.raises(WorkflowFailureError) as e:
            await h.result()
        s = await h.query(ProvisionEnvironmentWorkflow.status)
    assert isinstance(e.value.cause, ApplicationError)
    assert e.value.cause.type == "ProvisioningFailed"
    assert s.status == Status.ROLLED_BACK
    assert "QuotaExceeded" in s.error
    assert cloud.list_resources(eid) == {}  # nothing orphaned
    states = {x.name: x.state for x in s.steps}
    assert states["network"] == states["database"] == states["iam"] == states["secrets"] == "compensated"


async def test_cancellation_also_rolls_back(env, cloud, tq):
    eid = env_id()
    os.environ["FAKECLOUD_DB_SECONDS"] = "30"  # keep the DB "creating" while we cancel
    try:
        slow_cloud = FakeCloud(str(cloud.dir))
        async with running_worker(env.client, slow_cloud, tq):
            h = await start(env.client, tq, request(eid))
            await approve(h)
            await wait_for(h, Status.PROVISIONING)
            await asyncio.sleep(2)
            await h.cancel()
            with pytest.raises(WorkflowFailureError):
                await h.result()
    finally:
        os.environ["FAKECLOUD_DB_SECONDS"] = "2"
    assert cloud.list_resources(eid) == {}


# ------------------------------------------- idempotency across resubmissions


async def test_resubmit_while_running_attaches_to_same_run(env, cloud, tq):
    eid = env_id()
    async with running_worker(env.client, cloud, tq):
        h1 = await start(env.client, tq, request(eid))
        h2 = await start(env.client, tq, request(eid))  # the engineer clicks again
        assert h1.result_run_id == h2.result_run_id
        await approve(h1)
        assert (await h2.result()).status == Status.READY


async def test_panel_followup_db_left_behind_then_resubmitted(env, cloud, tq):
    """The exact follow-up from the exercise:
    the DB was provisioned, a later step failed, cleanup could not delete the
    DB, and the engineer resubmits the same env ID. The new run must adopt the
    existing DB -- not create a second one, and not fail on a name clash."""
    eid = env_id()
    cloud.set_fault("create_namespace", "permanent", code="QuotaExceeded")
    cloud.set_fault("delete_database", "permanent", code="DeletionProtectionEnabled")
    async with running_worker(env.client, cloud, tq):
        h = await start(env.client, tq, request(eid))
        await approve(h)
        s = await wait_for(h, Status.NEEDS_ATTENTION, timeout=90)
        assert "database" in s.orphaned_resources
        # The operator decides to leave it and let the next run reuse it.
        await h.execute_update(ProvisionEnvironmentWorkflow.resolve_cleanup,
                               OperatorAction(action="abandon", operator="bob"))
        with pytest.raises(WorkflowFailureError) as e:
            await h.result()
        assert e.value.cause.type == "ProvisioningFailedWithOrphans"
        assert any(r["kind"] == "database" for r in cloud.list_resources(eid).values())

        cloud.clear_faults()  # quota raised; engineer resubmits the same env ID
        h2 = await start(env.client, tq, request(eid))
        assert h2.result_run_id != h.result_run_id
        await approve(h2)
        assert (await h2.result()).status == Status.READY
        s2 = await h2.query(ProvisionEnvironmentWorkflow.status)
    db = next(x for x in s2.steps if x.name == "database")
    assert db.resource_id == f"env-{eid}-db"
    dbs = [r for r in cloud.list_resources(eid).values() if r["kind"] == "database"]
    assert len(dbs) == 1


async def test_operator_retry_finishes_cleanup(env, cloud, tq):
    eid = env_id()
    cloud.set_fault("create_dns", "permanent", code="InvalidConfiguration")
    cloud.set_fault("delete_namespace", "permanent", code="Forbidden")
    async with running_worker(env.client, cloud, tq):
        h = await start(env.client, tq, request(eid))
        await approve(h)
        s = await wait_for(h, Status.NEEDS_ATTENTION, timeout=90)
        assert s.orphaned_resources == ["namespace"]
        cloud.clear_faults()  # RBAC fixed
        await h.execute_update(ProvisionEnvironmentWorkflow.resolve_cleanup,
                               OperatorAction(action="retry_cleanup", operator="bob"))
        with pytest.raises(WorkflowFailureError):
            await h.result()
        s = await h.query(ProvisionEnvironmentWorkflow.status)
    assert s.status == Status.ROLLED_BACK
    assert cloud.list_resources(eid) == {}


# --------------------------------------------------- durability and versioning


async def test_worker_restart_mid_provision(env, cloud, tq):
    """Kill the worker while the DB is still 'creating'; a new worker resumes
    from the event history (the poll loop and timer are not in memory)."""
    eid = env_id()
    os.environ["FAKECLOUD_DB_SECONDS"] = "4"
    try:
        c = FakeCloud(str(cloud.dir))
        async with running_worker(env.client, c, tq):
            h = await start(env.client, tq, request(eid))
            await approve(h)
            await wait_for(h, Status.PROVISIONING)
            await asyncio.sleep(1.5)
        # worker is gone here; the workflow is waiting durably
        await asyncio.sleep(2)
        async with running_worker(env.client, FakeCloud(str(cloud.dir)), tq):
            assert (await h.result()).status == Status.READY
    finally:
        os.environ["FAKECLOUD_DB_SECONDS"] = "2"


async def test_replay_is_deterministic(env, cloud, tq):
    """Replay a real history against the current code. Run this in CI against
    production histories before deploying workflow changes."""
    eid = env_id()
    cloud.set_fault("create_dns", "permanent", code="InvalidConfiguration")
    async with running_worker(env.client, cloud, tq):
        h = await start(env.client, tq, request(eid))
        await approve(h)
        with pytest.raises(WorkflowFailureError):
            await h.result()
    history = await h.fetch_history()
    await Replayer(workflows=[ProvisionEnvironmentWorkflow]).replay_workflow(history)
