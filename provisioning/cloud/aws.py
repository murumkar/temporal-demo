"""Real AWS for the free resources, simulation for the paid ones.

Real (boto3):  VPC, 2 subnets, security group, IAM role   -> no hourly cost
Simulated:     database, secrets, K8s namespace, mesh/LB, DNS, observability

Enable with CLOUD_PROVIDER=aws plus normal AWS credentials (AWS_PROFILE or env
vars) and AWS_REGION. Every resource is tagged EnvId=<env> and
ManagedBy=temporal-demo, which is also how the code finds them again, so a
retried or resubmitted request adopts what already exists instead of
duplicating it. `python cli.py cloud --env <id>` lists what exists.

Note: CreateVpc has no idempotency token, so "find by tag, else create" is the
idempotency mechanism here. A crash between create and tag is avoided by
creating the tags in the same call (TagSpecifications).
"""

from __future__ import annotations

import json
import os

import boto3
from botocore.exceptions import ClientError

from .base import PermanentCloudError, ResourceConflict, TransientCloudError
from .fake import MANAGED_BY, FakeCloud

TRANSIENT_CODES = {
    "Throttling", "ThrottlingException", "RequestLimitExceeded", "RequestTimeout",
    "ServiceUnavailable", "InternalError", "DependencyViolation",
    "InvalidVpcID.NotFound", "InvalidSubnetID.NotFound",  # eventual consistency
}


def _classify(err: ClientError) -> Exception:
    code = err.response.get("Error", {}).get("Code", "Unknown")
    if code in TRANSIENT_CODES:
        return TransientCloudError(f"{code}: {err}")
    return PermanentCloudError(code, str(err))


def _tags(env_id: str, team: str, name: str) -> list[dict]:
    return [{"Key": "Name", "Value": name}, {"Key": "EnvId", "Value": env_id},
            {"Key": "Team", "Value": team or "unknown"},
            {"Key": "ManagedBy", "Value": MANAGED_BY}]


class AwsCloud(FakeCloud):
    def __init__(self, state_dir: str | None = None):
        super().__init__(state_dir)
        region = os.environ.get("AWS_REGION", "us-west-2")
        self.ec2 = boto3.client("ec2", region_name=region)
        self.iam = boto3.client("iam", region_name=region)

    # ---------------------------------------------------------------- network

    def _find_vpc(self, env_id: str) -> dict | None:
        vpcs = self.ec2.describe_vpcs(Filters=[
            {"Name": "tag:EnvId", "Values": [env_id]},
            {"Name": "tag:ManagedBy", "Values": [MANAGED_BY]}])["Vpcs"]
        if len(vpcs) > 1:
            raise ResourceConflict(f"{len(vpcs)} VPCs tagged for env {env_id}")
        return vpcs[0] if vpcs else None

    def create_network(self, env_id: str, team: str, size: str) -> dict:
        fault = self._before("create_network")
        try:
            adopted = True
            vpc = self._find_vpc(env_id)
            if not vpc:
                adopted = False
                vpc = self.ec2.create_vpc(
                    CidrBlock="10.42.0.0/16",
                    TagSpecifications=[{"ResourceType": "vpc",
                                        "Tags": _tags(env_id, team, f"env-{env_id}-vpc")}])["Vpc"]
                self.ec2.get_waiter("vpc_available").wait(VpcIds=[vpc["VpcId"]])
            vpc_id = vpc["VpcId"]

            azs = [z["ZoneName"] for z in self.ec2.describe_availability_zones(
                Filters=[{"Name": "state", "Values": ["available"]}])["AvailabilityZones"]][:2]
            subnet_ids = []
            for i, az in enumerate(azs):
                name = f"env-{env_id}-subnet-{i}"
                found = self.ec2.describe_subnets(Filters=[
                    {"Name": "vpc-id", "Values": [vpc_id]},
                    {"Name": "tag:Name", "Values": [name]}])["Subnets"]
                if found:
                    subnet_ids.append(found[0]["SubnetId"])
                else:
                    subnet_ids.append(self.ec2.create_subnet(
                        VpcId=vpc_id, CidrBlock=f"10.42.{i}.0/24", AvailabilityZone=az,
                        TagSpecifications=[{"ResourceType": "subnet",
                                            "Tags": _tags(env_id, team, name)}])["Subnet"]["SubnetId"])

            sg_name = f"env-{env_id}-sg"
            found = self.ec2.describe_security_groups(Filters=[
                {"Name": "vpc-id", "Values": [vpc_id]},
                {"Name": "group-name", "Values": [sg_name]}])["SecurityGroups"]
            sg_id = found[0]["GroupId"] if found else self.ec2.create_security_group(
                GroupName=sg_name, Description=f"App SG for env {env_id}", VpcId=vpc_id,
                TagSpecifications=[{"ResourceType": "security-group",
                                    "Tags": _tags(env_id, team, sg_name)}])["GroupId"]
        except ClientError as e:
            raise _classify(e) from e
        self._after("create_network", fault)
        return {"resource_id": vpc_id, "adopted": adopted, "vpc_id": vpc_id,
                "subnet_ids": subnet_ids, "security_group_id": sg_id}

    def delete_network(self, env_id: str) -> None:
        fault = self._before("delete_network")
        if f"env-{env_id}-db" in self.list_resources(env_id):  # simulated DB still there
            raise TransientCloudError(f"DependencyViolation: env-{env_id}-db still in VPC")
        try:
            vpc = self._find_vpc(env_id)
            if vpc:  # idempotent: nothing to delete is success
                vpc_id = vpc["VpcId"]
                for sg in self.ec2.describe_security_groups(
                        Filters=[{"Name": "vpc-id", "Values": [vpc_id]}])["SecurityGroups"]:
                    if sg["GroupName"] != "default":
                        self.ec2.delete_security_group(GroupId=sg["GroupId"])
                for sn in self.ec2.describe_subnets(
                        Filters=[{"Name": "vpc-id", "Values": [vpc_id]}])["Subnets"]:
                    self.ec2.delete_subnet(SubnetId=sn["SubnetId"])
                self.ec2.delete_vpc(VpcId=vpc_id)
        except ClientError as e:
            raise _classify(e) from e
        self._after("delete_network", fault)

    # -------------------------------------------------------------------- IAM

    def create_iam_and_secrets(self, env_id: str, team: str) -> dict:
        fault = self._before("create_iam_and_secrets")
        role_name = f"env-{env_id}-app"
        trust = {"Version": "2012-10-17", "Statement": [{
            "Effect": "Allow", "Principal": {"Service": "ec2.amazonaws.com"},
            "Action": "sts:AssumeRole"}]}
        try:
            try:
                role = self.iam.create_role(
                    RoleName=role_name, AssumeRolePolicyDocument=json.dumps(trust),
                    Tags=[t for t in _tags(env_id, team, role_name) if t["Key"] != "Name"])["Role"]
                adopted = False
            except ClientError as e:
                if e.response["Error"]["Code"] != "EntityAlreadyExists":
                    raise
                role = self.iam.get_role(RoleName=role_name)["Role"]
                tags = {t["Key"]: t["Value"] for t in role.get("Tags", [])}
                if tags.get("EnvId") != env_id or tags.get("ManagedBy") != MANAGED_BY:
                    raise ResourceConflict(f"IAM role {role_name} exists and is not ours")
                adopted = True
        except ClientError as e:
            raise _classify(e) from e
        self._after("create_iam_and_secrets", fault)
        return {"resource_id": role_name, "adopted": adopted, "role_arn": role["Arn"],
                # Secrets Manager costs money per secret, so it stays simulated.
                "secret_arn": f"(simulated) secret:env-{env_id}/db"}

    def delete_iam_and_secrets(self, env_id: str) -> None:
        fault = self._before("delete_iam_and_secrets")
        try:
            self.iam.delete_role(RoleName=f"env-{env_id}-app")
        except ClientError as e:
            if e.response["Error"]["Code"] != "NoSuchEntity":
                raise _classify(e) from e
        self._after("delete_iam_and_secrets", fault)
