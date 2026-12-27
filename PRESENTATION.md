# Slide Deck Outline — 5 Slides

---

## Slide 1: Clarifying Questions + Problem Restatement

**Before presenting, ask the panel:**

1. How many environments get provisioned per day? (scale the solution)
2. Who is the approver — a person, a Slack command, a ticket system?
3. What's your current definition of "done"? Is it "resources created" or "smoke test passed"?
4. What's the blast radius when an environment is left half-provisioned today?
5. Do you have visibility into *why* a provisioning attempt failed 3 hours ago?

**Restatement of the customer problem:**

> Northwind's self-service provisioning runs on scripts and runbooks. When one step fails, resources stay behind and nobody knows why or who owns cleanup. The result: ghost environments, surprise $400/month database bills, and engineers manually SSHing in to figure out what happened. The core issue isn't the cloud APIs — it's the lack of durable, observable orchestration.

---

## Slide 2: Why This Is a Temporal-Shaped Problem

**The pattern that makes this hard:**

```
validate → plan → WAIT for human → provision 8 resources (some take minutes)
       → WAIT for database → verify → READY
            ↕ if any step fails: COMPENSATE in reverse order
```

This is not a job queue problem. It is not a cron job problem.
It is a **long-running, multi-step, side-effecting process** that must:
- Survive worker restarts at any point
- Not duplicate cloud resources on retry
- Run human approval as a first-class operation
- Clean up its own mess on failure, in dependency order

**What Temporal gives you:**

| Problem | Temporal's answer |
|---|---|
| "Worker died mid-provision" | Event history replays from last checkpoint |
| "Did my DB create call succeed?" | Find-or-create; adopt if our tags match |
| "What happened to env-42?" | `workflow.query` — always live state |
| "RBAC blocked cleanup" | `NEEDS_ATTENTION` — wait, don't silently abandon |
| "Approve with an audit trail" | `workflow.update` with validator + approver required |

---

## Slide 3: Workflow Diagram

```
                        ┌──────────────────────────────────────────────┐
Request ─► validate ─► plan ─► AWAITING_APPROVAL ◄── approve / reject
                                      │
                                      ▼ (approved)
                              PROVISIONING
                              ┌──────────────────────┐
                              │  network (VPC/SG)    │
                              │       ↓              │
                              │  ┌────┴─────┐        │
                              │  │  DB*  IAM│        │  * polls with
                              │  └────┬─────┘        │    durable timers
                              │  namespace            │
                              │  mesh / LB            │
                              │  DNS                  │
                              │  observability        │
                              └──────────────────────┘
                                      ↓
                              VERIFYING (health checks + heartbeat)
                                      ↓
                                   READY ✅

If any step fails:
  COMPENSATING → delete in reverse dependency order
      ↓ if cleanup also fails
  NEEDS_ATTENTION → wait for operator (retry_cleanup | abandon)
      ↓ no response
  ABANDONED_WITH_ORPHANS (never silent)
```

**System boundaries:**
- Cloud control plane (AWS / GCP / Azure) — Activities
- Kubernetes API — Activities
- DNS, Secrets Manager, Observability — Activities
- Human approver — Temporal Update
- Temporal Server — durable state, timers, retries

---

## Slide 4: Failure Handling, Idempotency, Observability

**Idempotency — "did my call succeed?"**
Every `create_*` does **find-or-create** by deterministic name + tags.
A retry after a lost response adopts the existing resource rather than creating a duplicate.

**Retry classification — one place, one decision:**
```python
except PermanentCloudError as e:   # quota, bad config → non_retryable=True
    raise ApplicationError(e.message, type=e.code, non_retryable=True) from e
except TransientCloudError:
    raise  # Temporal retries per retry policy (backoff, max 5 attempts)
```

**Compensation order:**
Undo actions are registered **before** each create. Rollback runs in reverse registration order. Network is deleted last, after all resources it contains are gone.

**Observability:**
- Temporal UI: full execution history, every activity, every retry, every timer
- `workflow.query`: live status page for support/on-call ("what is env-42 doing right now?")
- Custom search attributes (`EnvId`, `Team`, `ProvisionStage`): filterable in Temporal UI
- Worker logs + notify activity → Slack/portal (pluggable)

**Versioning for in-flight workflows:**
Use `workflow.patched("my-change")` to introduce branching logic. Existing runs follow the old path; new runs take the new path. No forced migrations.

---

## Slide 5: Next Steps, Assumptions, Closing

**What we built:**
- One workflow, one happy path, one failure path
- 13 automated tests (including the panel follow-up scenario)
- Real AWS integration (VPC, IAM) + injectable fault simulation
- CLI that stands in for Northwind's developer portal

**Recommended first step for Northwind:**
Run Temporal **alongside** the existing scripts for 2 weeks. Same environment requests, compare outputs. Zero migration risk.

**What I'd validate before production:**
1. Approval UX — Slack bot vs portal vs ticket
2. RBAC model — who can delete what, and what happens when they can't
3. Database provisioning SLA — real times vs our simulated 20-minute wait
4. Worker hosting — Temporal Cloud (managed) vs self-hosted on EKS

**Assumptions stated:**
- One K8s namespace = one environment
- Postgres on managed cloud (async create + poll pattern)
- Simple approve/reject (no tiered approval)
- Observability = Prometheus/Grafana registration

**Open questions for the customer:**
- Do you want rollback to be automatic, or do you prefer human approval before destroying resources?
- What's your current on-call escalation path for orphaned resources?
- Do multiple teams share one Kubernetes cluster, or is there one cluster per team?
