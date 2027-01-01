"""A small, file-backed fake cloud.

State lives in $FAKECLOUD_DIR/state.json (default ./.fakecloud) so that the
worker, the CLI and the tests all see the same "cloud", and so the state
survives a worker being killed mid-provision -- just like a real cloud.

Faults are read from $FAKECLOUD_DIR/faults.json on every call, so they can be
injected while a workflow is running (see `python cli.py fault ...`):

    {"create_network": {"mode": "permanent", "code": "QuotaExceeded"}}
    {"create_database": {"mode": "transient", "count": 2}}
    {"create_dns": {"mode": "lost_response", "count": 1}}

Modes:
  transient      raise a retryable error `count` times, then succeed
  permanent      raise a non-retryable error until the fault is cleared
  lost_response  perform the operation, then raise a retryable error `count`
                 times -- the classic "did my call succeed?" ambiguity
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import time
from pathlib import Path
from typing import Any, Iterator

from .base import PermanentCloudError, ResourceConflict, TransientCloudError

MANAGED_BY = "temporal-demo"

COST_PER_MONTH = {  # rough, illustrative list prices for the plan step
    "small": {"network": 0, "database": 30, "iam": 0, "secrets": 1, "namespace": 20,
              "ingress": 18, "dns": 1, "observability": 10},
    "medium": {"network": 35, "database": 140, "iam": 0, "secrets": 1, "namespace": 80,
               "ingress": 18, "dns": 1, "observability": 25},
    "large": {"network": 70, "database": 560, "iam": 0, "secrets": 2, "namespace": 320,
              "ingress": 36, "dns": 1, "observability": 60},
}


class FakeCloud:
    def __init__(self, state_dir: str | None = None):
        self.dir = Path(state_dir or os.environ.get("FAKECLOUD_DIR", ".fakecloud"))
        self.dir.mkdir(parents=True, exist_ok=True)
        self.state_path = self.dir / "state.json"
        self.faults_path = self.dir / "faults.json"
        self.lock_path = self.dir / ".lock"
        self.latency = float(os.environ.get("FAKECLOUD_LATENCY", "0.5"))
        self.db_create_seconds = float(os.environ.get("FAKECLOUD_DB_SECONDS", "20"))

    # ------------------------------------------------------------------ storage

    @contextlib.contextmanager
    def _locked(self) -> Iterator[dict]:
        with open(self.lock_path, "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            state = json.loads(self.state_path.read_text()) if self.state_path.exists() else {}
            yield state
            tmp = self.state_path.with_suffix(".tmp")
            tmp.write_text(json.dumps(state, indent=2, sort_keys=True))
            tmp.replace(self.state_path)

    def _fault(self, op: str) -> dict | None:
        """Return the fault for `op`, consuming one use of counted faults."""
        with open(self.lock_path, "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if not self.faults_path.exists():
                return None
            faults = json.loads(self.faults_path.read_text() or "{}")
            fault = faults.get(op)
            if not fault:
                return None
            if fault["mode"] in ("transient", "lost_response"):
                fault["count"] = fault.get("count", 1) - 1
                if fault["count"] <= 0:
                    faults.pop(op)
                self.faults_path.write_text(json.dumps(faults, indent=2))
            return fault

    def _before(self, op: str) -> dict | None:
        time.sleep(self.latency)
        fault = self._fault(op)
        if fault and fault["mode"] == "transient":
            raise TransientCloudError(f"{op}: simulated throttling / timeout")
        if fault and fault["mode"] == "permanent":
            raise PermanentCloudError(fault.get("code", "InvalidConfiguration"),
                                      f"{op}: simulated permanent failure")
        return fault

    @staticmethod
    def _after(op: str, fault: dict | None) -> None:
        if fault and fault["mode"] == "lost_response":
            raise TransientCloudError(
                f"{op}: request timed out after the cloud may have acted (lost response)")

    # ---------------------------------------------------------- generic helpers

    def _create(self, op: str, kind: str, name: str, env_id: str, team: str,
                spec: dict, attributes: dict) -> dict:
        """Find-or-create by deterministic name. Adopt only if it is ours and
        the spec matches; otherwise refuse rather than silently clobbering."""
        fault = self._before(op)
        with self._locked() as state:
            existing = state.get(name)
            if existing:
                tags = existing["tags"]
                if tags.get("EnvId") != env_id or tags.get("ManagedBy") != MANAGED_BY:
                    raise ResourceConflict(f"{name} exists but belongs to {tags}")
                if existing["spec"] != spec:
                    raise ResourceConflict(
                        f"{name} exists with a different spec {existing['spec']} != {spec}")
                result = {"resource_id": name, "adopted": True, **existing["attributes"]}
            else:
                state[name] = {
                    "kind": kind,
                    "tags": {"EnvId": env_id, "Team": team, "ManagedBy": MANAGED_BY},
                    "spec": spec,
                    "attributes": attributes,
                    "created_at": time.time(),
                }
                result = {"resource_id": name, "adopted": False, **attributes}
        self._after(op, fault)
        return result

    def _delete(self, op: str, name: str, blocked_by: list[str] | None = None) -> None:
        fault = self._before(op)
        with self._locked() as state:
            for dep in blocked_by or []:
                if dep in state:
                    # Same behaviour as AWS DependencyViolation: deleting a VPC
                    # that still has a database in it fails.
                    raise TransientCloudError(
                        f"DependencyViolation: {name} is still used by {dep}")
            state.pop(name, None)  # idempotent: deleting nothing is fine
        self._after(op, fault)

    # ---------------------------------------------------------------- resources

    def create_network(self, env_id: str, team: str, size: str) -> dict:
        return self._create(
            "create_network", "network", f"env-{env_id}-vpc", env_id, team,
            spec={"cidr": "10.42.0.0/16", "subnets": 2},
            attributes={"vpc_id": f"vpc-{env_id}", "subnet_ids": [f"subnet-{env_id}-a",
                        f"subnet-{env_id}-b"], "security_group_id": f"sg-{env_id}"})

    def delete_network(self, env_id: str) -> None:
        self._delete("delete_network", f"env-{env_id}-vpc",
                     blocked_by=[f"env-{env_id}-db"])

    def create_database(self, env_id: str, team: str, size: str, vpc_id: str) -> dict:
        # Starts creation and returns immediately, like RDS CreateDBInstance.
        return self._create(
            "create_database", "database", f"env-{env_id}-db", env_id, team,
            spec={"engine": "postgres16", "size": size, "vpc_id": vpc_id},
            attributes={"endpoint": f"env-{env_id}-db.internal:5432"})

    def get_database(self, env_id: str) -> dict:
        self._before("get_database")
        with self._locked() as state:
            db = state.get(f"env-{env_id}-db")
            if not db:
                raise PermanentCloudError("DBInstanceNotFound", f"env-{env_id}-db")
            ready = time.time() - db["created_at"] >= self.db_create_seconds
            return {"resource_id": f"env-{env_id}-db",
                    "state": "available" if ready else "creating",
                    "endpoint": db["attributes"]["endpoint"]}

    def delete_database(self, env_id: str) -> None:
        self._delete("delete_database", f"env-{env_id}-db")

    def create_iam(self, env_id: str, team: str) -> dict:
        return self._create(
            "create_iam", "iam", f"env-{env_id}-app-role", env_id, team,
            spec={"policy": "app-default"},
            attributes={"role_arn": f"arn:aws:iam::123456789012:role/env-{env_id}-app"})

    def delete_iam(self, env_id: str) -> None:
        self._delete("delete_iam", f"env-{env_id}-app-role")

    def create_secrets(self, env_id: str, team: str, db_endpoint: str, role_arn: str) -> dict:
        return self._create(
            "create_secrets", "secrets", f"env-{env_id}-secret", env_id, team,
            spec={"db_endpoint": db_endpoint},
            attributes={"secret_arn": f"arn:aws:secretsmanager:us-west-2:123456789012:"
                                      f"secret:env-{env_id}/db"})

    def delete_secrets(self, env_id: str) -> None:
        self._delete("delete_secrets", f"env-{env_id}-secret")

    def create_namespace(self, env_id: str, team: str) -> dict:
        return self._create("create_namespace", "namespace", f"env-{env_id}-ns", env_id,
                            team, spec={"cluster": "shared-eks-1"},
                            attributes={"namespace": f"env-{env_id}"})

    def delete_namespace(self, env_id: str) -> None:
        self._delete("delete_namespace", f"env-{env_id}-ns")

    def register_ingress(self, env_id: str, team: str) -> dict:
        return self._create("register_ingress", "ingress", f"env-{env_id}-ingress", env_id,
                            team, spec={"mesh": "istio", "type": "VirtualService"},
                            attributes={"lb_hostname": f"shared-alb.envs.northwind.internal",
                                        "hostname": f"{env_id}.envs.northwind.internal"})

    def deregister_ingress(self, env_id: str) -> None:
        self._delete("deregister_ingress", f"env-{env_id}-ingress")

    def create_dns(self, env_id: str, team: str) -> dict:
        return self._create("create_dns", "dns", f"env-{env_id}-dns", env_id, team,
                            spec={"zone": "envs.northwind.internal"},
                            attributes={"fqdn": f"{env_id}.envs.northwind.internal"})

    def delete_dns(self, env_id: str) -> None:
        self._delete("delete_dns", f"env-{env_id}-dns")

    def register_observability(self, env_id: str, team: str) -> dict:
        return self._create("register_observability", "observability",
                            f"env-{env_id}-obs", env_id, team, spec={"stack": "prometheus"},
                            attributes={"dashboard": f"https://grafana.internal/d/env-{env_id}"})

    def deregister_observability(self, env_id: str) -> None:
        self._delete("deregister_observability", f"env-{env_id}-obs")

    def health_check(self, env_id: str, check: str) -> bool:
        self._before(f"health_check_{check}")
        return True

    # ------------------------------------------------------------- inspection

    def list_resources(self, env_id: str | None = None) -> dict[str, Any]:
        if not self.state_path.exists():
            return {}
        state = json.loads(self.state_path.read_text())
        return {k: v for k, v in state.items()
                if env_id is None or v["tags"].get("EnvId") == env_id}

    def reset(self) -> None:
        for p in (self.state_path, self.faults_path):
            p.unlink(missing_ok=True)

    def set_fault(self, op: str, mode: str, count: int = 1, code: str = "") -> None:
        with open(self.lock_path, "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            faults = json.loads(self.faults_path.read_text()) if self.faults_path.exists() else {}
            faults[op] = {"mode": mode, "count": count, **({"code": code} if code else {})}
            self.faults_path.write_text(json.dumps(faults, indent=2))

    def clear_faults(self) -> None:
        self.faults_path.unlink(missing_ok=True)
