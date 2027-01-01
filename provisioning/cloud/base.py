"""The cloud interface the activities call.

Two implementations:
  * FakeCloud (default): a local, file-backed simulation. Free, deterministic,
    and lets the demo inject faults on demand.
  * AwsCloud: real AWS calls for the networking and IAM layers (free resources),
    simulated for the expensive ones (database, cluster, DNS zone).

Errors are split the way a real cloud SDK's errors should be classified:
  * TransientCloudError  -> retry (throttling, timeouts, eventual consistency)
  * PermanentCloudError  -> do not retry (quota exceeded, invalid config)
  * ResourceConflict     -> do not retry (name taken by someone else / spec drift)
"""

from __future__ import annotations

from typing import Protocol


class TransientCloudError(Exception):
    """Safe to retry."""


class PermanentCloudError(Exception):
    """Retrying will not help. `code` mirrors cloud error codes."""

    def __init__(self, code: str, message: str):
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


class ResourceConflict(PermanentCloudError):
    def __init__(self, message: str):
        super().__init__("ResourceConflict", message)


class Cloud(Protocol):
    # Each create_* is idempotent: "find by deterministic name + tags, else create".
    # Each delete_* is idempotent: "delete if it exists".
    def create_network(self, env_id: str, team: str, size: str) -> dict: ...
    def delete_network(self, env_id: str) -> None: ...

    def create_database(self, env_id: str, team: str, size: str, vpc_id: str) -> dict: ...
    def get_database(self, env_id: str) -> dict: ...
    def delete_database(self, env_id: str) -> None: ...

    def create_iam(self, env_id: str, team: str) -> dict: ...
    def delete_iam(self, env_id: str) -> None: ...

    def create_secrets(self, env_id: str, team: str, db_endpoint: str, role_arn: str) -> dict: ...
    def delete_secrets(self, env_id: str) -> None: ...

    def create_namespace(self, env_id: str, team: str) -> dict: ...
    def delete_namespace(self, env_id: str) -> None: ...

    def register_ingress(self, env_id: str, team: str) -> dict: ...
    def deregister_ingress(self, env_id: str) -> None: ...

    def create_dns(self, env_id: str, team: str) -> dict: ...
    def delete_dns(self, env_id: str) -> None: ...

    def register_observability(self, env_id: str, team: str) -> dict: ...
    def deregister_observability(self, env_id: str) -> None: ...

    def health_check(self, env_id: str, check: str) -> bool: ...
