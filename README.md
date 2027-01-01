# Temporal Demo: Self-Service Environment Provisioning

A working prototype for **Scenario 3 (DevOps Use Case)** from the Temporal Solutions Architect exercise.

**Customer**: Northwind Systems — a mid-sized eng org where self-service environment provisioning runs on brittle scripts and manual runbooks. Partial failures leave orphaned cloud resources; there is no reliable answer to "what happened to env X?"

---

## Workflow: Happy Path

```
Developer / Portal
       │  submit(env_id, team, size)
       ▼
  ┌─────────────────────────────────────────────────────────────┐
  │  ProvisionEnvironmentWorkflow                               │
  │                                                             │
  │  [1] VALIDATING     validate request (env_id format, size)  │
  │         │                                                   │
  │  [2] AWAITING       generate cost plan → notify approver    │
  │      APPROVAL  ◄──── approver sends approve / reject        │
  │         │            (durable timer; nothing created yet)   │
  │         │ approved                                          │
  │  [3] PROVISIONING                                           │
  │      │                                                      │
  │      ├─ network      VPC + subnets + security group         │
  │      │      │                                               │
  │      │   ┌──┴──────────────────┐                           │
  │      │   │                     │  (parallel — both need     │
  │      ├─ database*          IAM + policy    the network,    │
  │      │   └── polls every 30s   (app role)  no ordering     │
  │      │        until "available"             between them)  │
  │      │                         │                           │
  │      │   └─────────────────────┘                           │
  │      │                                                      │
  │      ├─ secrets      DB credentials in Secrets Manager     │
  │      │               (needs DB endpoint + IAM role ARN)    │
  │      │                                                      │
  │      ├─ namespace    Kubernetes namespace                   │
  │      ├─ ingress      Istio VirtualService route on          │
  │      │               shared ALB → this namespace            │
  │      ├─ dns          DNS record → shared ALB hostname       │
  │      └─ observability  Grafana dashboard registration       │
  │                                                             │
  │  [4] VERIFYING      6 health checks with heartbeating       │
  │         │           (db_connect, secret_readable,           │
  │         │            namespace_ready, lb_healthy,           │
  │         │            dns_resolves, smoke_request)           │
  │         ▼                                                   │
  │      ✅ READY        endpoint returned to developer         │
  └─────────────────────────────────────────────────────────────┘

* Database is async: workflow starts creation, then polls with durable
  workflow.sleep timers — no worker thread held, survives restarts.
```

**System boundaries:** cloud control plane (AWS/GCP/Azure), Kubernetes API, DNS, Secrets Manager, and observability registration are all called via Activities. The workflow itself contains only orchestration logic.

---

## What the Developer Gets

Once the workflow reaches READY, the provisioned environment is immediately
usable. The developer deploys their application into the namespace and traffic
flows through the shared ALB:

```
Developer's laptop / CI pipeline
        │
        │  https://dev-42.envs.northwind.internal/api
        ▼
   Shared ALB  (one per cluster, already exists)
        │  host-based routing rule added by ingress step:
        │  dev-42.envs.northwind.internal → namespace env-dev-42
        ▼
   Istio VirtualService  (registered during provisioning)
        │
        ▼
   Kubernetes namespace: env-dev-42
        ├─ checkout-service Pod  ← deployed by payments team
        └─ Postgres (env-dev-42-db.internal:5432, credentials in Secrets Manager)
```

The ingress step adds a **host-based routing rule** to the shared ALB so that
`dev-42.envs.northwind.internal` reaches this namespace. Without it the namespace
exists but is unreachable from outside the cluster.

---

## Workflow: Failure Path

### Level 1 — A provisioning step fails (clean rollback)

```
  PROVISIONING
  ├─ network      ✅  vpc-dev-42, subnet-a, subnet-b
  ├─ database     ✅  dev-42-db.internal:5432
  ├─ iam          ✅  arn:aws:iam::…:role/env-dev-42-app
  ├─ secrets      ✅  arn:aws:secretsmanager:…:secret:env-dev-42/db
  ├─ namespace    ✅  env-dev-42
  └─ ingress      ❌  AccessDenied  (no permission to register route on ALB)
                       non-retryable → stop immediately, start compensating
         │
         ▼
  COMPENSATING  — undo in reverse dependency order
  ├─ namespace    ↩  deleted
  ├─ secrets      ↩  deleted
  ├─ iam          ↩  deleted
  ├─ database     ↩  deleted
  └─ network      ↩  deleted  (network last: DB must be gone first)
         │
         ▼
  ✅ ROLLED_BACK  — cloud is empty, nothing orphaned
```

Three things make this safe:

- **Undo registered before the create.** If a create succeeds but the response is lost (the ambiguous timeout), the undo still runs and find-or-deletes idempotently.
- **Every delete is idempotent.** Running rollback twice is harmless.
- **Dependency order enforced.** Network is deleted last because it still contains the DB's subnet. Temporal's event history guarantees ordering across worker restarts.

### Level 2 — Cleanup itself fails (escalation)

```
  COMPENSATING  — ingress deregistration blocked by RBAC
  ├─ namespace    ↩  deleted
  ├─ secrets      ↩  deleted
  ├─ iam          ↩  deleted
  ├─ database     ↩  deleted
  ├─ ingress      ❌  Forbidden  → added to orphan list
  └─ network      ↩  deleted
         │
         ▼
  NEEDS_ATTENTION  — workflow pauses, lists orphaned resources,
                     waits for an operator (default: up to 7 days)
         │
         ├── operator sends retry_cleanup  (after fixing RBAC)
         │         │
         │         ▼
         │   COMPENSATING  — retries only the failed steps
         │         │
         │         ▼
         │   ✅ ROLLED_BACK
         │
         └── operator sends abandon  (or timer expires)
                   │
                   ▼
             ABANDONED_WITH_ORPHANS  — documented, never silent
```

The workflow never drops resources without a record. `workflow.query` always shows which resources need manual cleanup.

### Idempotency across resubmissions (panel follow-up)

```
Run 1:  network ✅  database ✅  namespace ❌  → ABANDONED_WITH_ORPHANS
        (DB delete also blocked; orphaned DB stays in cloud)

Run 2 (same env-id submitted by engineer):
        network  → find-or-create by tag → ADOPTED  (same VPC ID)
        database → find-or-create by tag → ADOPTED  (no duplicate, no extra cost)
        namespace → succeeds (quota raised)
        …
        ✅ READY  — status shows "database: adopted existing"
```

---

## Architecture

```
Developer / Portal
       │  submit / approve / status / cleanup
       ▼
  Temporal Server  ◄──  Worker (Python)
       │                      │
       │               ProvisionEnvironmentWorkflow
       │                 │  calls Activities:
       │                 ├─ Cloud (AWS or FakeCloud)
       │                 ├─ Kubernetes (simulated)
       │                 └─ DNS / Observability (simulated)
       │
       └── Event history (durable state — survives worker restarts)
```

The workflow is the **single source of truth** for where an environment is in its lifecycle. Cloud resources are provisioned via activities; retries, timeouts, and compensation are handled by Temporal.

---

## Key Design Decisions

### 1. Idempotency via deterministic naming + tags
Every `create_*` activity does **find-or-create**: it derives a deterministic resource name from the env ID, checks whether the resource already exists with our tags and matching spec, and adopts it if so. This means a retry after an ambiguous timeout (the cloud called succeeded but the response was lost) produces the same result, not a duplicate.

### 2. Saga / compensation registered before the create
The undo action for each step is pushed onto `self._undo` **before** the create activity runs. If the create succeeds but the response is lost, the undo will still run on rollback and find-or-delete the resource idempotently.

### 3. Error classification at the activity boundary
Activities raise either `TransientCloudError` (Temporal retries per the retry policy) or `PermanentCloudError` (converted to `ApplicationError(non_retryable=True)` so the workflow stops retrying and starts compensating). This keeps error-handling logic out of the workflow and in one place.

### 4. Durable polling for long-running resources
Database creation takes minutes in a real cloud. Instead of blocking a worker thread, the workflow starts creation then **polls with durable `workflow.sleep` timers**. A worker restart mid-poll is a non-event — the event history replays the loop position.

### 5. Human approval as a durable Update
Approval uses `workflow.update` (not a signal): the approver gets a synchronous ACK or a validator-driven rejection ("too late — already expired"). The approval window is a first-class durable timer, not a cron check.

### 6. Rollback with NEEDS_ATTENTION escalation
If cleanup fails (e.g., RBAC prevents deleting a namespace), the workflow does not give up silently. It moves to `NEEDS_ATTENTION`, lists the orphaned resources, and waits for an operator to either `retry_cleanup` or `abandon`. If the operator never responds, the workflow records the orphans and exits with `ABANDONED_WITH_ORPHANS` — never silently dropping resources.

---

## Cloud Provider Comparison

This demo uses **AWS** (real VPC/IAM via boto3) or a **local fake** (file-backed, fault-injectable). The same workflow pattern applies across clouds:

| Resource | AWS | GCP | Azure |
|---|---|---|---|
| Network | VPC + subnets + SG | VPC + firewall rules | VNet + NSG |
| Database | RDS (async create, waiter) | Cloud SQL | Azure SQL |
| IAM | IAM Role + policy | Service Account + binding | Managed Identity + RBAC |
| Namespace | EKS namespace | GKE namespace | AKS namespace |
| Secrets | Secrets Manager | Secret Manager | Key Vault |
| DNS | Route53 | Cloud DNS | Azure DNS |
| Observability | CloudWatch + Grafana | Cloud Monitoring | Azure Monitor |

**Key insight**: the cloud provider is just an Activity implementation detail. The workflow DAG, retry policies, compensation order, and approval gate are identical regardless of cloud. Swapping providers means writing a new `Cloud` class — the workflow is untouched.

---

## Phased Adoption for Northwind

Northwind doesn't need a big-bang rewrite. A recommended path:

1. **Week 1-2**: Wire Temporal alongside the existing scripts. Run Temporal in parallel, compare results.
2. **Week 3-4**: Route one team's environments through Temporal. Keep existing scripts as fallback.
3. **Month 2**: Decommission the scripts for provisioned teams. Add approval gate and observability.
4. **Month 3+**: Extend to other environments (staging, perf). Add versioning strategy for in-flight workflows.

---

## Assumptions & Open Questions

**Assumptions made:**
- Kubernetes namespace = one environment (one team, one cluster)
- Approval is a simple approve/reject (no tiered approvals)
- Database is Postgres on managed cloud service (async create + poll)
- Observability = Prometheus/Grafana registration

**Would validate before production:**
- What is the actual DB provisioning time? (affects `db_max_wait_seconds`)
- Is there a preferred approval UI / Slack bot integration?
- What's the RBAC model for namespace/IAM cleanup? (affects NEEDS_ATTENTION handling)
- Do we need multi-region from day one?

---

## Setup

```bash
# 1. Python environment
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 2. Temporal CLI (dev server + UI)
# macOS:
brew install temporal
# or: https://github.com/temporalio/cli/releases

# 3. Start the dev server (keep this running)
./scripts/dev-server.sh
# UI: http://localhost:8233
```

---

## Demo: Happy Path

Open two terminals.

**Terminal 1 — start the worker:**
```bash
source .venv/bin/activate
python worker.py
```

**Terminal 2 — run the workflow:**
```bash
source .venv/bin/activate

# Submit a provisioning request
python cli.py submit dev-42 --team payments --by alice@northwind.example

# Watch status (live poll)
python cli.py status dev-42 --watch &

# Approve the plan
python cli.py approve dev-42 --by alice

# Wait for READY, then inspect the cloud
python cli.py cloud --env dev-42
```

---

## Demo: Failure Path (Access Denied + Clean Rollback)

```bash
# Inject a permanent fault: service account has no permission to register
# a route on the shared ALB (a common first-time IAM misconfiguration)
python cli.py fault register_ingress permanent --code AccessDenied

# Submit a new env
python cli.py submit dev-99 --team platform --by bob@northwind.example
python cli.py approve dev-99 --by bob

# Watch it fail and roll back cleanly
python cli.py status dev-99 --watch

# Cloud should be empty after rollback
python cli.py cloud --env dev-99
```

---

## Demo: Panel Follow-Up — "DB Left Behind, Engineer Resubmits"

This directly addresses the exercise follow-up: *"The database was provisioned successfully, a later step failed, cleanup left the DB behind, and the engineer re-submitted."*

```bash
# Reset state from previous runs
python cli.py reset

# 1. Set faults: ingress registration fails (provisioning), DB cleanup is blocked
python cli.py fault register_ingress permanent --code AccessDenied
python cli.py fault delete_database permanent --code DeletionProtectionEnabled

# 2. Submit and approve
python cli.py submit dev-55 --team payments --by carol
python cli.py approve dev-55 --by carol

# 3. Watch: will reach NEEDS_ATTENTION (DB orphaned, cleanup blocked)
python cli.py status dev-55 --watch

# 4. Operator abandons cleanup (lets the DB stay)
python cli.py cleanup dev-55 --action abandon --by ops-bob

# 5. See orphaned DB in cloud
python cli.py cloud --env dev-55

# 6. Clear faults (AccessDenied fixed, DeletionProtectionEnabled removed)
python cli.py fault --clear

# 7. Engineer resubmits THE SAME env ID
python cli.py submit dev-55 --team payments --by carol
python cli.py approve dev-55 --by carol

# 8. Second run ADOPTS the existing DB — no duplicate, no name clash
python cli.py status dev-55 --watch
python cli.py cloud --env dev-55
```

The second run's status output shows `database: adopted existing`.

---

## Demo: Worker Restart Mid-Provision

```bash
# Submit and approve a new env
python cli.py submit dev-77 --team platform --by dan
python cli.py approve dev-77 --by dan

# Kill the worker while the DB is "creating" (Ctrl-C in Terminal 1)
# The workflow continues waiting durably on Temporal's server

# Start the worker again
python worker.py

# The workflow resumes exactly where it left off
python cli.py status dev-77 --watch
```

---

## Demo: Real AWS (Optional)

```bash
# Requires: AWS credentials + AWS_REGION set
export CLOUD_PROVIDER=aws
export AWS_REGION=us-west-2
# AWS_PROFILE or AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY

python worker.py
# Activities will create a real VPC, subnets, SG, and IAM role in your account
# (tagged ManagedBy=temporal-demo for easy cleanup)
```

Resources created: VPC, 2 subnets, security group, IAM role (all free-tier).
After the demo: `python cli.py cloud --env <id>` to list; `cli.py reset` does not clean AWS resources — delete them manually or via the AWS console (filter by tag `ManagedBy=temporal-demo`).

---

## Tests

```bash
# Unit tests (no Temporal server needed, uses moto for AWS mocks)
pytest tests/test_aws_cloud.py -v

# End-to-end workflow tests (downloads + starts a local Temporal server)
pytest tests/test_workflow.py -v
```

The workflow tests cover:
- Happy path (all resources provisioned → READY)
- Approval rejection, approval timeout
- Transient errors retried automatically
- Lost response → resource adopted, not duplicated (idempotency)
- Permanent failure → saga rollback in reverse dependency order
- Workflow cancellation → clean rollback
- Double-submit while running → attaches to same run
- **Panel follow-up**: DB left behind → resubmit adopts existing DB (ingress re-registered)
- Worker restart mid-provision → resumes from event history
- Replay determinism (CI guard before deploying workflow changes)

---

## Repository Structure

```
provisioning/
  workflow.py     # ProvisionEnvironmentWorkflow — the entire state machine
  activities.py   # All cloud interactions; error classification lives here
  models.py       # Shared dataclasses: EnvRequest, EnvStatus, Status, etc.
  cloud/
    base.py       # Cloud protocol + error types
    fake.py       # File-backed fake with fault injection
    aws.py        # Real AWS (boto3) for VPC/IAM; simulated for the rest
worker.py         # Temporal worker entry point
cli.py            # Developer portal CLI: submit, approve, status, fault, cloud
scripts/
  dev-server.sh   # Start local Temporal dev server with correct search attributes
tests/
  test_workflow.py    # End-to-end workflow tests
  test_aws_cloud.py   # AWS provider unit tests (moto)
```
