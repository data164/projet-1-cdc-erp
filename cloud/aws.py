"""Every call to AWS is here: account check, S3, Athena."""

import hashlib
import time
from dataclasses import dataclass
from pathlib import Path

import boto3

from cloud.tables import DATABASE, LAYERS

WORKGROUP = "disjonova"
FOLDERS = ("raw/", *(f"{layer}/" for layer in LAYERS))  # everything this project writes in the bucket
MAX_BYTES_PER_QUERY = 10 * 1000 * 1000  # Athena cancels a query that reads more. All our tables together: 2 MB
USD_PER_TB_SCANNED = 5.0  # Stockholm, December 2026
MIN_BILLED_BYTES = 10 * 1000 * 1000


class NotFree(SystemExit):
    pass


@dataclass
class Aws:
    freetier: object
    s3: object
    athena: object
    region: str
    bucket: str


@dataclass
class Result:
    rows: list[list[str | None]]
    scanned_bytes: int

    @property
    def usd(self) -> float:
        return max(self.scanned_bytes, MIN_BILLED_BYTES) / 1e12 * USD_PER_TB_SCANNED


def connect(settings: dict[str, str]) -> Aws:
    """The credentials come from `aws login`: temporary, and never written in this project."""
    region, bucket = settings.get("AWS_REGION"), settings.get("AWS_BUCKET", "")
    if not region or not bucket.startswith("disjonova-"):
        raise SystemExit("set AWS_REGION and AWS_BUCKET (disjonova-...) in .env")
    session = boto3.Session(profile_name=settings.get("AWS_PROFILE") or None, region_name=region)
    return Aws(session.client("freetier", region_name="us-east-1"), session.client("s3"), session.client("athena"),
               region, bucket)


def check_free_plan(aws: Aws) -> dict:
    """Called before every other action. Any doubt, including an error of AWS, stops the program."""
    try:
        plan = aws.freetier.get_account_plan_state()
    except Exception as error:
        raise NotFree(f"cannot check the plan of the account, nothing was done: {error}") from error
    if plan.get("accountPlanType") != "FREE" or plan.get("accountPlanStatus") != "ACTIVE":
        raise NotFree(f"the account is not on an active free plan, nothing was done: "
                      f"{plan.get('accountPlanType')}, {plan.get('accountPlanStatus')}")
    return plan


# ---------- S3 ----------


def create_bucket(aws: Aws) -> None:
    try:
        aws.s3.create_bucket(Bucket=aws.bucket, CreateBucketConfiguration={"LocationConstraint": aws.region})
    except aws.s3.exceptions.BucketAlreadyOwnedByYou:
        pass  # a first attempt stopped halfway: carry on
    # Already the default of AWS. Written here so that it does not depend on it
    aws.s3.put_public_access_block(Bucket=aws.bucket, PublicAccessBlockConfiguration={
        "BlockPublicAcls": True, "IgnorePublicAcls": True, "BlockPublicPolicy": True, "RestrictPublicBuckets": True})
    check_private(aws)


def check_private(aws: Aws) -> None:
    """Read the settings back from AWS. Called before sending any file."""
    block = aws.s3.get_public_access_block(Bucket=aws.bucket)["PublicAccessBlockConfiguration"]
    rules = aws.s3.get_bucket_ownership_controls(Bucket=aws.bucket)["OwnershipControls"]["Rules"]
    if len(block) != 4 or not all(block.values()) or rules != [{"ObjectOwnership": "BucketOwnerEnforced"}]:
        raise SystemExit(f"the bucket is not fully private, nothing was sent: {block}, {rules}")


def list_objects(aws: Aws, prefix: str) -> dict[str, str]:
    """Key and MD5 (for our small files, the ETag of S3 is the MD5 of the content)."""
    objects = {}
    for page in aws.s3.get_paginator("list_objects_v2").paginate(Bucket=aws.bucket, Prefix=prefix):
        objects.update({item["Key"]: item["ETag"].strip('"') for item in page.get("Contents", [])})
    return objects


def upload(aws: Aws, files: dict[str, Path], existing: dict[str, str]) -> int:
    """Send what is new or different. Returns the number of files sent."""
    sent = 0
    for key, path in files.items():
        content = path.read_bytes()
        if existing.get(key) != hashlib.md5(content).hexdigest():
            aws.s3.put_object(Bucket=aws.bucket, Key=key, Body=content)
            sent += 1
    return sent


def delete_objects(aws: Aws, keys: list[str]) -> None:
    for start in range(0, len(keys), 1000):  # limit of S3 for one request
        batch = [{"Key": key} for key in keys[start:start + 1000]]
        errors = aws.s3.delete_objects(Bucket=aws.bucket, Delete={"Objects": batch, "Quiet": True}).get("Errors")
        if errors:
            raise SystemExit(f"S3 could not delete {len(errors)} files: {errors[0]}")


def files_to_delete(aws: Aws) -> list[str] | None:
    """Every file of the bucket, or None without a bucket. Stops if one of them belongs to something else."""
    if aws.bucket not in [bucket["Name"] for bucket in aws.s3.list_buckets()["Buckets"]]:
        return None
    keys = list(list_objects(aws, ""))
    others = [key for key in keys if not key.startswith(FOLDERS)]
    if others:
        places = sorted({key.split("/")[0] + "/" if "/" in key else key for key in others})
        raise SystemExit(f"nothing was deleted: the bucket also holds {len(others)} files that do not belong to this "
                         f"project, in {', '.join(places)}. The workgroup may be used by them too. Remove them first")
    return keys


def delete_bucket(aws: Aws, keys: list[str]) -> None:
    """Only the files already checked. If another one has arrived since, S3 refuses to delete the bucket."""
    delete_objects(aws, keys)
    aws.s3.delete_bucket(Bucket=aws.bucket)


# ---------- Athena ----------


def create_workgroup(aws: Aws) -> None:
    aws.athena.create_work_group(Name=WORKGROUP, Configuration={
        "EnforceWorkGroupConfiguration": True,  # nobody can go around the limit below
        "BytesScannedCutoffPerQuery": MAX_BYTES_PER_QUERY,
        "ManagedQueryResultsConfiguration": {"Enabled": True},  # results kept 24 hours by Athena, for free
        "PublishCloudWatchMetricsEnabled": False,
    })


def delete_workgroup(aws: Aws) -> None:
    """With its tables. It may not exist, if the creation stopped halfway."""
    if WORKGROUP in [group["Name"] for group in aws.athena.list_work_groups()["WorkGroups"]]:
        run_sql(aws, f"DROP DATABASE IF EXISTS {DATABASE} CASCADE")
        aws.athena.delete_work_group(WorkGroup=WORKGROUP, RecursiveDeleteOption=True)


def run_sql(aws: Aws, sql: str, pause: float = 1.0, timeout: float = 120.0) -> Result:
    query = aws.athena.start_query_execution(
        QueryString=sql, WorkGroup=WORKGROUP, QueryExecutionContext={"Database": DATABASE})["QueryExecutionId"]
    deadline = time.monotonic() + timeout
    while True:
        execution = aws.athena.get_query_execution(QueryExecutionId=query)["QueryExecution"]
        state = execution["Status"]["State"]
        if state in ("FAILED", "CANCELLED"):
            raise SystemExit(f"Athena: {state}, {execution['Status'].get('StateChangeReason')}\n{sql}")
        if state == "SUCCEEDED":
            break
        if time.monotonic() > deadline:
            aws.athena.stop_query_execution(QueryExecutionId=query)
            raise SystemExit(f"Athena: stopped after {timeout:.0f} s\n{sql}")
        time.sleep(pause)
    scanned = execution.get("Statistics", {}).get("DataScannedInBytes", 0)
    if execution.get("StatementType") != "DML":
        return Result([], scanned)
    rows = []
    for page in aws.athena.get_paginator("get_query_results").paginate(QueryExecutionId=query):
        rows += [[cell.get("VarCharValue") for cell in row["Data"]] for row in page["ResultSet"]["Rows"]]
    return Result(rows[1:], scanned)  # the first row holds the names of the columns
