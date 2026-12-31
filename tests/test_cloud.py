"""No connection to AWS: Stubber checks our requests against the official description of each service."""

import hashlib

import boto3
import pytest
from botocore.stub import Stubber

from cloud import __main__ as cli
from cloud import aws as cloud
from cloud.tables import LAYERS, create_table

KEYS = {"region_name": "eu-north-1", "aws_access_key_id": "fake", "aws_secret_access_key": "fake"}


PRIVATE = {"BlockPublicAcls": True, "IgnorePublicAcls": True, "BlockPublicPolicy": True, "RestrictPublicBuckets": True}


def add_privacy(stub, block=PRIVATE, ownership="BucketOwnerEnforced"):
    stub.add_response("get_public_access_block", {"PublicAccessBlockConfiguration": block})
    stub.add_response("get_bucket_ownership_controls", {"OwnershipControls": {"Rules": [{"ObjectOwnership": ownership}]}})


@pytest.fixture
def stubbed():
    clients = {name: boto3.client(name, **KEYS) for name in ("freetier", "s3", "athena")}
    stubs = {name: Stubber(client) for name, client in clients.items()}
    for stub in stubs.values():
        stub.activate()
    yield cloud.Aws(**clients, region="eu-north-1", bucket="disjonova-test"), stubs
    for stub in stubs.values():
        stub.assert_no_pending_responses()


def plan(plan_type="FREE", status="ACTIVE"):
    return {"accountId": "123456789012", "accountPlanType": plan_type, "accountPlanStatus": status}


def test_an_active_free_plan_is_accepted(stubbed):
    aws, stubs = stubbed
    stubs["freetier"].add_response("get_account_plan_state", plan())
    assert cloud.check_free_plan(aws)["accountPlanType"] == "FREE"


@pytest.mark.parametrize("answer", [plan("PAID"), plan(status="EXPIRED"), None])
def test_anything_else_stops_everything(stubbed, answer):
    aws, stubs = stubbed
    if answer:
        stubs["freetier"].add_response("get_account_plan_state", answer)
    else:
        stubs["freetier"].add_client_error("get_account_plan_state", "AccessDeniedException")
    with pytest.raises(cloud.NotFree):
        cloud.check_free_plan(aws)


@pytest.mark.parametrize("command", ["create", "publish", "check", "delete"])
def test_every_command_checks_the_plan_first(monkeypatch, command):
    def refuse(aws):
        raise cloud.NotFree("paid plan")

    monkeypatch.setattr("sys.argv", ["cloud", command, "--yes"])
    monkeypatch.setattr(cloud, "connect", lambda settings: None)  # any other use of AWS would fail on None
    monkeypatch.setattr(cloud, "check_free_plan", refuse)
    with pytest.raises(cloud.NotFree):
        cli.main()


@pytest.mark.parametrize("command", ["create", "delete"])
def test_create_and_delete_need_a_confirmation(monkeypatch, command):
    monkeypatch.setattr("sys.argv", ["cloud", command])
    with pytest.raises(SystemExit, match="--yes"):
        cli.main()


def test_the_bucket_is_private_and_queries_are_limited(stubbed):
    aws, stubs = stubbed
    stubs["s3"].add_response("create_bucket", {}, {
        "Bucket": "disjonova-test", "CreateBucketConfiguration": {"LocationConstraint": "eu-north-1"}})
    stubs["s3"].add_response("put_public_access_block", {}, {
        "Bucket": "disjonova-test", "PublicAccessBlockConfiguration": PRIVATE})
    add_privacy(stubs["s3"])
    stubs["athena"].add_response("create_work_group", {}, {"Name": "disjonova", "Configuration": {
        "EnforceWorkGroupConfiguration": True, "BytesScannedCutoffPerQuery": 10_000_000,
        "ManagedQueryResultsConfiguration": {"Enabled": True}, "PublishCloudWatchMetricsEnabled": False}})
    cloud.create_bucket(aws)
    cloud.create_workgroup(aws)


@pytest.mark.parametrize("wrong", [{"block": {**PRIVATE, "BlockPublicPolicy": False}}, {"ownership": "ObjectWriter"}])
def test_nothing_is_sent_to_a_bucket_that_is_not_private(stubbed, tmp_path, wrong):
    aws, stubs = stubbed
    add_privacy(stubs["s3"], **wrong)
    with pytest.raises(SystemExit, match="not fully private"):
        cli.publish(aws, tmp_path, "v1")


def test_delete_after_a_creation_that_stopped_halfway(stubbed):
    aws, stubs = stubbed
    stubs["athena"].add_response("list_work_groups", {"WorkGroups": [{"Name": "primary"}]})
    stubs["s3"].add_response("list_buckets", {"Buckets": [{"Name": "disjonova-test"}, {"Name": "other"}]})
    stubs["s3"].add_response("list_objects_v2", {"Contents": [{"Key": "raw/a", "ETag": '"x"'}]})
    stubs["s3"].add_response("delete_objects", {}, {
        "Bucket": "disjonova-test", "Delete": {"Objects": [{"Key": "raw/a"}], "Quiet": True}})
    stubs["s3"].add_response("delete_bucket", {}, {"Bucket": "disjonova-test"})
    cli.delete(aws)


def execution(state, **more):
    return {"QueryExecution": {"Status": {"State": state}, "StatementType": "DML", **more}}


def test_a_query_waits_for_its_result(stubbed):
    aws, stubs = stubbed
    stubs["athena"].add_response("start_query_execution", {"QueryExecutionId": "q1"})
    stubs["athena"].add_response("get_query_execution", execution("RUNNING"))
    stubs["athena"].add_response("get_query_execution", execution("SUCCEEDED", Statistics={"DataScannedInBytes": 700_000}))
    row = lambda *values: {"Data": [{"VarCharValue": value} if value else {} for value in values]}  # noqa: E731
    stubs["athena"].add_response("get_query_results", {"ResultSet": {"Rows": [row("pays", "n"), row("France", None)]}})
    result = cloud.run_sql(aws, "SELECT 1", pause=0)
    assert result.rows == [["France", None]]
    assert result.usd == pytest.approx(0.00005)  # 10 MB are billed, even for 0.7 MB


def test_a_failed_query_gives_its_reason(stubbed):
    aws, stubs = stubbed
    stubs["athena"].add_response("start_query_execution", {"QueryExecutionId": "q1"})
    stubs["athena"].add_response("get_query_execution", {
        "QueryExecution": {"Status": {"State": "FAILED", "StateChangeReason": "TABLE_NOT_FOUND"}}})
    with pytest.raises(SystemExit, match="TABLE_NOT_FOUND"):
        cloud.run_sql(aws, "SELECT 1", pause=0)


# ---------- Publication, with a bucket in memory ----------


class FakeS3:
    def __init__(self):
        self.objects = {}

    def put_object(self, Bucket, Key, Body):
        self.objects[Key] = Body

    def get_paginator(self, _):
        return self

    def paginate(self, Bucket, Prefix):
        yield {"Contents": [{"Key": key, "ETag": f'"{hashlib.md5(body).hexdigest()}"'}
                            for key, body in self.objects.items() if key.startswith(Prefix)]}

    def delete_objects(self, Bucket, Delete):
        for item in Delete["Objects"]:
            del self.objects[item["Key"]]
        return {}

    def list_buckets(self):
        return {"Buckets": [{"Name": "disjonova-test"}]}


@pytest.fixture
def local_lake(tmp_path):
    def write(name, text="x"):
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    write("raw_cdc/changes/source=erp_fr/a.jsonl")
    write("raw_cdc/changes/source=erp_fr/unfinished.tmp")
    for layer, tables in LAYERS.items():
        for name in tables:
            write(f"{layer}/{name}/part-0.parquet")
            write(f"{layer}/{name}/_SUCCESS")
            write(f"{layer}/{name}/.part-0.parquet.crc")
    return tmp_path


def test_publish_twice(monkeypatch, local_lake):
    aws = cloud.Aws(None, FakeS3(), None, "eu-north-1", "disjonova-test")
    queries = []
    monkeypatch.setattr(cloud, "check_private", lambda aws: None)
    monkeypatch.setattr(cloud, "run_sql", lambda aws, sql: queries.append((sql, len(aws.s3.objects))))
    cli.publish(aws, local_lake, "v1")
    assert "raw/changes/source=erp_fr/a.jsonl" in aws.s3.objects
    assert not [key for key in aws.s3.objects if key.endswith((".tmp", ".crc", "_SUCCESS"))]
    first = queries.copy()
    queries.clear()
    cli.publish(aws, local_lake, "v2")
    tables = sum(len(tables) for tables in LAYERS.values())
    assert first[0][1] == 1 + tables  # every file was sent before the first table was changed
    assert queries[0][1] == 1 + 2 * tables  # the old version was still there while the tables moved
    assert len(aws.s3.objects) == 1 + tables and not [key for key in aws.s3.objects if "version=v1" in key]
    assert "LOCATION 's3://disjonova-test/analytics/dim_date/version=v2/'" in "".join(sql for sql, _ in queries)


def test_nothing_is_published_if_the_pipeline_runs_at_the_same_time(monkeypatch, local_lake):
    aws = cloud.Aws(None, FakeS3(), None, "eu-north-1", "disjonova-test")
    monkeypatch.setattr(cloud, "check_private", lambda aws: None)
    monkeypatch.setattr(cloud, "run_sql", lambda aws, sql: pytest.fail("a table was changed"))
    send = cloud.upload

    def upload_while_spark_writes(*arguments):
        (local_lake / "analytics" / "dim_date" / "part-1.parquet").write_text("new")
        return send(*arguments)

    monkeypatch.setattr(cloud, "upload", upload_while_spark_writes)
    with pytest.raises(SystemExit, match="changed during the upload"):
        cli.publish(aws, local_lake, "v1")


@pytest.mark.parametrize("other", ["project-2-charging/raw/a.json.gz", "raw_old/a.jsonl"])
def test_delete_stops_when_the_bucket_holds_something_else(monkeypatch, other):
    aws = cloud.Aws(None, FakeS3(), None, "eu-north-1", "disjonova-test")
    monkeypatch.setattr(cloud, "delete_workgroup", lambda aws: pytest.fail("the workgroup was deleted"))
    aws.s3.objects = {"raw/a": b"1", "unified/orders/b": b"2", "analytics/dim_date/c": b"3", other: b"4"}
    before = aws.s3.objects.copy()
    with pytest.raises(SystemExit, match=f"nothing was deleted.*{other.split('/')[0]}/"):
        cli.delete(aws)
    assert aws.s3.objects == before


def test_compare_answers():
    assert cli.same_rows([["France", "33.50"]], [["France", "33.5"]])
    assert not cli.same_rows([["France", "33.5"]], [["France", "33.6"]])
    assert not cli.same_rows([["France", "1"]], [])


def test_only_partitioned_tables_use_projection():
    assert "projection.source.values'='erp_de,erp_fr,erp_us" in create_table("orders", "a int", "s3://b/")
    assert "PARTITIONED" not in create_table("dim_date", "a int", "s3://b/")
