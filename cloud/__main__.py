"""Command line: python -m cloud {plan,status,create,publish,check,delete}

plan      what would be sent and what it would cost. No connection to AWS
status    plan of the account and remaining credits
create    bucket and workgroup (asks for --yes)
publish   send the files, then point the tables of Athena to them
check     ask the same questions to Athena and to Spark, and compare the answers
delete    remove everything created here (asks for --yes)
"""

import argparse
import json
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

from cloud.tables import DATABASE, LAYERS, create_table
from generator.database import PROJECT_ROOT, read_settings

LAKE = PROJECT_ROOT / "data" / "lake"
ANSWERS = LAKE / "reports" / "answers.json"  # written by the publication of Spark
QUESTIONS = PROJECT_ROOT / "analytics" / "questions"
USD_PER_PUT, USD_PER_GB_MONTH = 0.005 / 1000, 0.023  # Stockholm, December 2026


def files_under(folder: Path, prefix: str) -> dict[str, Path]:
    """S3 key -> local file. The technical files of Spark (.crc, _SUCCESS) and unfinished files stay here."""
    return {
        f"{prefix}/{path.relative_to(folder).as_posix()}": path
        for path in sorted(folder.rglob("*"))
        if path.is_file() and not path.name.startswith(".") and path.name != "_SUCCESS" and path.suffix != ".tmp"
    }


def table_files(lake: Path, version: str) -> dict[str, dict[str, Path]]:
    files = {
        name: files_under(lake / layer / name, f"{layer}/{name}/version={version}")
        for layer, tables in LAYERS.items() for name in tables
    }
    missing = [name for name, found in files.items() if not found]
    if missing:
        raise SystemExit(f"no local file for {', '.join(missing)}: run the pipeline first")
    return files


def show_plan(lake: Path) -> None:
    raw = files_under(lake / "raw_cdc", "raw")
    tables = {key: path for files in table_files(lake, "example").values() for key, path in files.items()}
    size = 0
    for label, files in (("raw", raw), ("unified and analytics", tables)):
        layer_size = sum(path.stat().st_size for path in files.values())
        size += layer_size
        print(f"{label:<22} {len(files):>5} files {layer_size / 1e6:>8.2f} MB")
    print(f"first publication      {(len(raw) + len(tables)) * USD_PER_PUT:.5f} $")
    print(f"each publication after {len(tables) * USD_PER_PUT:.5f} $, plus the new raw files")
    print(f"storage                {size / 1e9 * USD_PER_GB_MONTH:.5f} $ per month")


def publish(aws, lake: Path, version: str) -> None:
    """The new files go in a new folder, so Athena never reads a half-sent table."""
    from cloud import aws as cloud

    files = table_files(lake, version)
    raw = files_under(lake / "raw_cdc", "raw")
    sent = cloud.upload(aws, raw, cloud.list_objects(aws, "raw/"))
    print(f"raw                {sent:>5} files sent, {len(raw) - sent} already there")
    for name, found in files.items():
        cloud.upload(aws, found, {})
        print(f"{name:<18} {len(found):>5} files sent")
    if table_files(lake, version) != files:  # Spark gives new names to its files at each run
        raise SystemExit("the local tables changed during the upload: pause the pipeline, then try again")

    cloud.run_sql(aws, f"CREATE DATABASE IF NOT EXISTS {DATABASE}")
    for layer, tables in LAYERS.items():
        for name, columns in tables.items():
            cloud.run_sql(aws, f"DROP TABLE IF EXISTS {DATABASE}.{name}")  # only the description, not the files
            cloud.run_sql(aws, create_table(name, columns, f"s3://{aws.bucket}/{layer}/{name}/version={version}/"))
    current = {key for found in files.values() for key in found}
    old = [key for layer in LAYERS for key in cloud.list_objects(aws, f"{layer}/") if key not in current]
    cloud.delete_objects(aws, old)
    print(f"{len(files)} tables published in Athena, {len(old)} files of older versions removed")


def same_value(left: str | None, right: str | None) -> bool:
    """33.5 and 33.50 are the same number."""
    try:
        return Decimal(left) == Decimal(right)
    except (InvalidOperation, TypeError):
        return left == right


def same_rows(left: list[list], right: list[list]) -> bool:
    return len(left) == len(right) and all(
        len(a) == len(b) and all(same_value(x, y) for x, y in zip(a, b)) for a, b in zip(left, right))


def check(aws, answers: dict) -> None:
    from cloud import aws as cloud

    names = sorted(answers["rows"])
    counting = "\nUNION ALL ".join(f"SELECT '{name}' AS name, COUNT(*) AS n FROM {name}" for name in names) + "\nORDER BY name"
    queries = {"rows of each table": (counting, [[name, str(answers["rows"][name])] for name in names])}
    for title, expected in answers["questions"].items():
        queries[title] = ((QUESTIONS / f"{title}.sql").read_text(encoding="utf-8"), expected)
    different, usd = [], 0.0
    for title, (sql, expected) in queries.items():
        result = cloud.run_sql(aws, sql)
        usd += result.usd
        same = same_rows(result.rows, expected)
        print(f"{'SAME     ' if same else 'DIFFERENT'} {title:<24} {result.scanned_bytes / 1e6:.2f} MB read")
        if not same:
            different.append(f"{title}: Spark {expected}, Athena {result.rows}")
    print(f"at most {usd:.5f} $ of credits")
    if different:
        raise SystemExit("\n".join(different))


def delete(aws) -> None:
    from cloud import aws as cloud

    cloud.run_sql(aws, f"DROP DATABASE IF EXISTS {DATABASE} CASCADE")
    aws.athena.delete_work_group(WorkGroup=cloud.WORKGROUP, RecursiveDeleteOption=True)
    cloud.delete_objects(aws, list(cloud.list_objects(aws, "")))
    aws.s3.delete_bucket(Bucket=aws.bucket)
    print(f"deleted: tables, workgroup {cloud.WORKGROUP}, bucket {aws.bucket}")


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m cloud", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["plan", "status", "create", "publish", "check", "delete"])
    parser.add_argument("--yes", action="store_true", help="needed by create and delete")
    args = parser.parse_args()
    if args.command == "plan":
        return show_plan(LAKE)
    if args.command in ("create", "delete") and not args.yes:
        raise SystemExit(f"'{args.command}' changes the AWS account: add --yes to confirm")

    from cloud import aws as cloud  # here, so that plan works without the AWS library

    aws = cloud.connect(read_settings())
    plan = cloud.check_free_plan(aws)
    credits = plan.get("accountPlanRemainingCredits", {})
    print(f"free plan active until {plan.get('accountPlanExpirationDate')}, {credits.get('amount')} {credits.get('unit')} left")
    if args.command == "create":
        cloud.create_bucket(aws)
        cloud.create_workgroup(aws)
        print(f"created: bucket {aws.bucket}, workgroup {cloud.WORKGROUP}")
    elif args.command == "publish":
        publish(aws, LAKE, datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    elif args.command == "check":
        check(aws, json.loads(ANSWERS.read_text(encoding="utf-8")))
    elif args.command == "delete":
        delete(aws)


if __name__ == "__main__":
    main()
