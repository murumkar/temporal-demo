"""Demo CLI: the stand-in for Northwind's developer portal and ops tooling.

    python cli.py submit  dev-42 --team payments
    python cli.py approve dev-42 --by alice
    python cli.py reject  dev-42 --by alice --reason "use a shared env"
    python cli.py status  dev-42 [--watch]
    python cli.py cleanup dev-42 --action retry_cleanup --by bob
    python cli.py fault   create_namespace permanent --code QuotaExceeded
    python cli.py fault   create_dns lost_response
    python cli.py fault   --clear
    python cli.py cloud   [--env dev-42]          # what exists in the (fake) cloud
    python cli.py reset                           # wipe the fake cloud
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys

from temporalio.client import Client, WorkflowUpdateFailedError
from temporalio.common import (SearchAttributePair, TypedSearchAttributes,
                               WorkflowIDConflictPolicy, WorkflowIDReusePolicy)
from temporalio.service import RPCError

from provisioning.cloud import FakeCloud
from provisioning.models import (SA_ENV_ID, SA_STAGE, SA_TEAM, TASK_QUEUE,
                                 ApprovalDecision, EnvRequest, EnvStatus,
                                 OperatorAction, workflow_id_for)
from provisioning.workflow import ProvisionEnvironmentWorkflow

ICON = {"done": "✅", "running": "⏳", "failed": "❌", "compensated": "↩️ ",
        "compensation_failed": "⚠️ ", "pending": "·"}


async def connect() -> Client:
    return await Client.connect(os.environ.get("TEMPORAL_ADDRESS", "localhost:7233"))


async def submit(args) -> None:
    client = await connect()
    wf_id = workflow_id_for(args.env_id)
    req = EnvRequest(env_id=args.env_id, team=args.team, requested_by=args.by,
                     size=args.size, approval_timeout_seconds=args.approval_timeout,
                     db_poll_interval_seconds=args.poll)
    try:
        existing = await client.get_workflow_handle(wf_id).describe()
        running = existing.status is not None and existing.status.name == "RUNNING"
    except RPCError:
        running = False
    handle = await client.start_workflow(
        ProvisionEnvironmentWorkflow.run, req, id=wf_id, task_queue=TASK_QUEUE,
        # Same env_id while a run is in flight -> attach to it, never a second run.
        id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
        # After a run has finished (e.g. failed and rolled back), allow a new one.
        id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE,
        search_attributes=TypedSearchAttributes([
            SearchAttributePair(SA_ENV_ID, args.env_id),
            SearchAttributePair(SA_TEAM, args.team),
            SearchAttributePair(SA_STAGE, "SUBMITTED")]))
    if running:
        print(f"⚠️  {args.env_id} is already being provisioned; attached to the existing run "
              f"(run {handle.result_run_id}). No new resources will be requested.")
    else:
        print(f"Submitted {args.env_id}: workflow {wf_id}, run {handle.result_run_id}")


async def decide(args, approved: bool) -> None:
    client = await connect()
    handle = client.get_workflow_handle(workflow_id_for(args.env_id))
    try:
        msg = await handle.execute_update(
            ProvisionEnvironmentWorkflow.decide,
            ApprovalDecision(approved=approved, approver=args.by, comment=args.reason))
        print(f"✅ {msg}")
    except WorkflowUpdateFailedError as e:
        print(f"❌ refused: {e.cause}")


async def cleanup(args) -> None:
    client = await connect()
    handle = client.get_workflow_handle(workflow_id_for(args.env_id))
    try:
        msg = await handle.execute_update(
            ProvisionEnvironmentWorkflow.resolve_cleanup,
            OperatorAction(action=args.action, operator=args.by))
        print(f"✅ {msg}")
    except WorkflowUpdateFailedError as e:
        print(f"❌ refused: {e.cause}")


def render(s: EnvStatus) -> str:
    lines = [f"env {s.env_id}: {s.status}  (stage: {s.stage})"]
    if s.plan:
        lines.append(f"  plan: {len(s.plan.resources)} resources, "
                     f"~${s.plan.estimated_monthly_cost_usd:.0f}/month")
    if s.approval:
        lines.append(f"  approval: {'approved' if s.approval.approved else 'rejected'} "
                     f"by {s.approval.approver}")
    for st in s.steps:
        detail = f" - {st.detail}" if st.detail else ""
        lines.append(f"  {ICON.get(st.state, '?')} {st.name:<14} {st.state}{detail}")
    if s.error:
        lines.append(f"  error: {s.error}")
    if s.orphaned_resources:
        lines.append(f"  orphaned (needs operator): {s.orphaned_resources}")
    if s.endpoint:
        lines.append(f"  endpoint: {s.endpoint}")
    return "\n".join(lines)


async def status(args) -> None:
    client = await connect()
    handle = client.get_workflow_handle(workflow_id_for(args.env_id))
    last = None
    while True:
        try:
            s = await handle.query(ProvisionEnvironmentWorkflow.status)
        except RPCError as e:
            print(f"no provisioning workflow for {args.env_id}: {e.message}")
            return
        out = render(s)
        if out != last:
            print(("\n" if last else "") + out, flush=True)
            last = out
        if not args.watch or s.status in ("READY", "REJECTED", "APPROVAL_EXPIRED",
                                          "ROLLED_BACK", "ABANDONED_WITH_ORPHANS"):
            return
        await asyncio.sleep(1)


def fault(args) -> None:
    cloud = FakeCloud()
    if args.clear:
        cloud.clear_faults()
        print("faults cleared")
        return
    cloud.set_fault(args.op, args.mode, args.count, args.code)
    print(f"fault set: {args.op} -> {args.mode}"
          + (f" x{args.count}" if args.mode != "permanent" else ""))


def show_cloud(args) -> None:
    res = FakeCloud().list_resources(args.env)
    if not res:
        print("(no resources)")
    for name, r in sorted(res.items()):
        print(f"  {r['kind']:<14} {name:<26} tags={json.dumps(r['tags'])}")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("submit")
    s.add_argument("env_id")
    s.add_argument("--team", default="payments")
    s.add_argument("--by", default="dev@northwind.example")
    s.add_argument("--size", default="small", choices=["small", "medium", "large"])
    s.add_argument("--approval-timeout", type=int, default=24 * 3600)
    s.add_argument("--poll", type=int, default=3, help="DB poll interval (s)")

    for name in ("approve", "reject"):
        d = sub.add_parser(name)
        d.add_argument("env_id")
        d.add_argument("--by", required=True)
        d.add_argument("--reason", default="")

    st = sub.add_parser("status")
    st.add_argument("env_id")
    st.add_argument("--watch", action="store_true")

    c = sub.add_parser("cleanup")
    c.add_argument("env_id")
    c.add_argument("--action", required=True, choices=["retry_cleanup", "abandon"])
    c.add_argument("--by", required=True)

    f = sub.add_parser("fault")
    f.add_argument("op", nargs="?")
    f.add_argument("mode", nargs="?", choices=["transient", "permanent", "lost_response"])
    f.add_argument("--count", type=int, default=1)
    f.add_argument("--code", default="")
    f.add_argument("--clear", action="store_true")

    cl = sub.add_parser("cloud")
    cl.add_argument("--env")
    sub.add_parser("reset")

    args = p.parse_args()
    if args.cmd == "submit":
        asyncio.run(submit(args))
    elif args.cmd in ("approve", "reject"):
        asyncio.run(decide(args, approved=args.cmd == "approve"))
    elif args.cmd == "status":
        asyncio.run(status(args))
    elif args.cmd == "cleanup":
        asyncio.run(cleanup(args))
    elif args.cmd == "fault":
        if not args.clear and not (args.op and args.mode):
            sys.exit("usage: cli.py fault <op> <mode> | --clear")
        fault(args)
    elif args.cmd == "cloud":
        show_cloud(args)
    elif args.cmd == "reset":
        FakeCloud().reset()
        print("fake cloud reset")


if __name__ == "__main__":
    main()
