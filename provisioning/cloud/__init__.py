import os

from .base import Cloud, PermanentCloudError, ResourceConflict, TransientCloudError
from .fake import FakeCloud


def get_cloud() -> Cloud:
    """CLOUD_PROVIDER=fake (default) or aws."""
    provider = os.environ.get("CLOUD_PROVIDER", "fake").lower()
    if provider == "aws":
        from .aws import AwsCloud  # imported lazily so boto3 is optional for the fake

        return AwsCloud()
    return FakeCloud()


__all__ = ["Cloud", "FakeCloud", "get_cloud", "TransientCloudError",
           "PermanentCloudError", "ResourceConflict"]
