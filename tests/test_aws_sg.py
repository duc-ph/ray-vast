import os

import boto3
import botocore.exceptions
import pytest
from moto import mock_aws

from ray_vast import aws_sg
from ray_vast.aws_sg import SecurityGroupRules, SgQuotaError


@pytest.fixture
def ec2():
    with mock_aws():
        yield boto3.client("ec2", region_name="us-west-2", config=aws_sg.ec2_client_config())


@pytest.fixture
def group_ids(ec2):
    """The 5 groups of a cluster, as `up` makes them."""
    return [ec2.create_security_group(GroupName=f"head-{i}", Description="test")["GroupId"] for i in range(5)]


def rules(ec2, group_ids):
    """(group index, cidr, description) for every rule in the groups."""
    groups = {g["GroupId"]: g for g in ec2.describe_security_groups(GroupIds=group_ids)["SecurityGroups"]}
    return sorted((i, r["CidrIp"], r.get("Description")) for i, gid in enumerate(group_ids) for p in groups[gid]["IpPermissions"]
                  for r in p["IpRanges"])


def add_rule(ec2, group_id, cidr, description, ports=(0, 65535)):
    ec2.authorize_security_group_ingress(GroupId=group_id, IpPermissions=[{
        "IpProtocol": "tcp", "FromPort": ports[0], "ToPort": ports[1], "IpRanges": [{"CidrIp": cidr, "Description": description}]}])


def failing_with(code, calls=None):
    """A stand-in for a boto3 call that fails with the AWS error `code`. `calls` gets the group of each call."""
    def fail(**kwargs):
        if calls is not None:
            calls.append(kwargs["GroupId"])
        raise botocore.exceptions.ClientError({"Error": {"Code": code, "Message": "x"}}, "op")
    return fail


def test_a_rule_goes_into_the_next_group_when_the_first_is_full_and_never_twice(ec2, group_ids):
    sg = SecurityGroupRules(ec2, group_ids, "c1")
    for n in range(60):  # the AWS limit for one group
        add_rule(ec2, group_ids[0], f"10.0.0.{n + 1}/32", "other")
    for _ in range(2):
        sg.allow_ip("192.0.2.4")
    assert [r for r in rules(ec2, group_ids) if r[2] != "other"] == [(1, "192.0.2.4/32", "ray-vast:c1")]


def test_revoke_removes_only_the_rules_of_this_cluster_from_the_groups_that_hold_them(ec2, group_ids):
    foreign = [(0, "192.0.2.9/32", "ray-vast:other"), (0, "198.51.100.9/32", "ssh")]
    add_rule(ec2, group_ids[0], "198.51.100.9/32", "ssh", ports=(22, 22))
    add_rule(ec2, group_ids[0], "192.0.2.9/32", "ray-vast:other")
    for i, cidr in ((0, "192.0.2.4/32"), (2, "192.0.2.5/32"), (4, "192.0.2.6/32")):
        add_rule(ec2, group_ids[i], cidr, "ray-vast:c1")
    sg = SecurityGroupRules(ec2, group_ids, "c1")
    for ip in ("192.0.2.5", "192.0.2.5", "192.0.2.9"):  # ours, a rule that is gone, a rule of another cluster
        sg.revoke_ip(ip)
    assert rules(ec2, group_ids) == [(0, "192.0.2.4/32", "ray-vast:c1"), *foreign, (4, "192.0.2.6/32", "ray-vast:c1")]
    for _ in range(2):  # the second call finds nothing
        sg.revoke_all()
        assert rules(ec2, group_ids) == foreign


def test_all_five_groups_full_raises_the_quota_error_that_names_the_quota(ec2, group_ids, monkeypatch):
    tried = []
    monkeypatch.setattr(ec2, "authorize_security_group_ingress", failing_with("RulesPerSecurityGroupLimitExceeded", tried))
    with pytest.raises(SgQuotaError, match="Service Quotas"):
        SecurityGroupRules(ec2, group_ids, "c1").allow_ip("192.0.2.4")
    assert tried == group_ids


def test_a_rule_that_another_call_added_or_removed_first_is_success(ec2, group_ids, monkeypatch):
    sg, tried = SecurityGroupRules(ec2, group_ids, "c1"), []
    sg.allow_ip("192.0.2.4")
    monkeypatch.setattr(ec2, "revoke_security_group_ingress", failing_with("InvalidPermission.NotFound"))
    sg.revoke_ip("192.0.2.4")
    monkeypatch.setattr(ec2, "authorize_security_group_ingress", failing_with("InvalidPermission.Duplicate", tried))
    sg.allow_ip("192.0.2.5")
    assert tried == group_ids[:1]


def test_other_aws_errors_are_raised(ec2, group_ids, monkeypatch):
    sg = SecurityGroupRules(ec2, group_ids, "c1")
    sg.allow_ip("192.0.2.4")
    monkeypatch.setattr(ec2, "authorize_security_group_ingress", failing_with("UnauthorizedOperation"))
    monkeypatch.setattr(ec2, "revoke_security_group_ingress", failing_with("UnauthorizedOperation"))
    with pytest.raises(botocore.exceptions.ClientError):
        sg.allow_ip("192.0.2.5")
    with pytest.raises(botocore.exceptions.ClientError):  # a rule that stays open must not look removed
        sg.revoke_ip("192.0.2.4")


def test_ec2_calls_have_timeouts_and_retries():
    config = aws_sg.ec2_client_config()
    assert config.connect_timeout <= 10 and config.read_timeout <= 60 and config.retries["max_attempts"] > 1


@pytest.mark.live
def test_live_allow_revoke_on_temporary_group():
    ec2 = boto3.Session(profile_name=os.environ.get("RAYVAST_LIVE_PROFILE", "default"), region_name="us-west-2").client("ec2", config=aws_sg.ec2_client_config())
    vpc = ec2.describe_vpcs(Filters=[{"Name": "isDefault", "Values": ["true"]}])["Vpcs"][0]["VpcId"]
    group_id = ec2.create_security_group(GroupName="ray-vast-sg-rules-test", Description="ray-vast security group rules test", VpcId=vpc)["GroupId"]
    try:
        cidrs = lambda: [cidr for _, cidr, _ in rules(ec2, [group_id])]
        sg = SecurityGroupRules(ec2, [group_id], "sgtest")
        sg.allow_ip("192.0.2.1")
        sg.allow_ip("192.0.2.1")
        sg.allow_ip("192.0.2.2")
        assert cidrs() == ["192.0.2.1/32", "192.0.2.2/32"]
        sg.revoke_ip("192.0.2.1")
        sg.revoke_ip("192.0.2.1")
        assert cidrs() == ["192.0.2.2/32"]
        sg.revoke_all()
        assert cidrs() == []
    finally:
        ec2.delete_security_group(GroupId=group_id)
