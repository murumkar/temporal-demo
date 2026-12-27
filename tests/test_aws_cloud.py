"""The real-AWS provider, tested against moto (a local AWS mock): no real calls,
no cost. Checks the property the whole design leans on -- creates are
find-or-create by tags, deletes are delete-if-exists."""

from __future__ import annotations

import json
import os

import boto3
import pytest
from moto import mock_aws

from provisioning.cloud.base import ResourceConflict, TransientCloudError


@pytest.fixture
def aws(tmp_path):
    os.environ.update(AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test",
                      AWS_REGION="us-west-2", AWS_DEFAULT_REGION="us-west-2",
                      FAKECLOUD_LATENCY="0")
    with mock_aws():
        from provisioning.cloud.aws import AwsCloud
        yield AwsCloud(str(tmp_path / "cloud"))


def test_create_network_is_idempotent(aws):
    first = aws.create_network("dev-1", "payments", "small")
    second = aws.create_network("dev-1", "payments", "small")  # a retry / resubmit
    assert not first["adopted"] and second["adopted"]
    assert first["vpc_id"] == second["vpc_id"]
    assert first["subnet_ids"] == second["subnet_ids"]
    assert first["security_group_id"] == second["security_group_id"]
    vpcs = aws.ec2.describe_vpcs(Filters=[{"Name": "tag:EnvId", "Values": ["dev-1"]}])
    assert len(vpcs["Vpcs"]) == 1


def test_delete_network_is_idempotent(aws):
    aws.create_network("dev-2", "payments", "small")
    aws.delete_network("dev-2")
    aws.delete_network("dev-2")  # second delete is a no-op, not an error
    assert aws._find_vpc("dev-2") is None


def test_network_delete_blocked_while_database_exists(aws):
    net = aws.create_network("dev-3", "payments", "small")
    aws.create_database("dev-3", "payments", "small", net["vpc_id"])  # simulated
    with pytest.raises(TransientCloudError, match="DependencyViolation"):
        aws.delete_network("dev-3")
    aws.delete_database("dev-3")
    aws.delete_network("dev-3")


def test_iam_role_adopted_or_refused(aws):
    first = aws.create_iam_and_secrets("dev-4", "payments")
    again = aws.create_iam_and_secrets("dev-4", "payments")
    assert not first["adopted"] and again["adopted"]

    # A role with our naming scheme that someone else owns must not be adopted.
    boto3.client("iam").create_role(
        RoleName="env-dev-5-app",
        AssumeRolePolicyDocument=json.dumps({"Version": "2012-10-17", "Statement": []}),
        Tags=[{"Key": "EnvId", "Value": "someone-else"}])
    with pytest.raises(ResourceConflict):
        aws.create_iam_and_secrets("dev-5", "payments")

    aws.delete_iam_and_secrets("dev-4")
    aws.delete_iam_and_secrets("dev-4")  # idempotent
