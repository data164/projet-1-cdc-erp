"""Lag between a change in the ERP and its arrival in the published tables.

For each transaction, three times given by the same clock (the one of Docker):
committed in the ERP -> received by the CDC reader -> published (first publication that contains it).
"""

import json
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from statistics import median, quantiles

from cdc.lake import CdcLake
from generator.database import PROJECT_ROOT

PUBLICATIONS = PROJECT_ROOT / "data" / "lake" / "reports" / "publications.jsonl"


@dataclass(frozen=True)
class Trip:
    source: str
    commit_lsn: int
    committed_at: datetime
    received_at: datetime
    published_at: datetime | None  # None: not published yet

    @property
    def lag(self) -> timedelta:
        return self.published_at - self.committed_at


def read_publications(path: Path = PUBLICATIONS) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def read_trips(lake: CdcLake, publications: list[dict], since: datetime) -> list[Trip]:
    return trips(lake.erp.name, lake.read_changes(), publications, since)


def trips(source: str, changes: list[dict], publications: list[dict], since: datetime) -> list[Trip]:
    """One trip per transaction: a bulk update of ten orders is one commit, not ten."""
    received: dict[int, tuple[datetime, datetime]] = {}
    for change in changes:
        committed_at = datetime.fromisoformat(change["committed_at"])
        received_at = datetime.fromisoformat(change["received_at"])
        if committed_at >= since:
            # Received twice after a crash: the last file counts, the first one may never have been finished
            previous = received.get(change["commit_lsn"], (committed_at, received_at))
            received[change["commit_lsn"]] = (committed_at, max(previous[1], received_at))
    result = []
    for lsn, (committed_at, received_at) in sorted(received.items()):
        published = [p["published_at"] for p in publications if p["last_commits"].get(source, 0) >= lsn]
        result.append(Trip(
            source, lsn, committed_at, received_at, datetime.fromisoformat(min(published)) if published else None))
    return result


def summary(trips_: list[Trip]) -> dict[str, float]:
    """In seconds."""
    lags = sorted(trip.lag.total_seconds() for trip in trips_ if trip.published_at)
    return {
        "transactions": len(lags), "shortest": lags[0], "median": median(lags),
        "95 % are below": quantiles(lags, n=20, method="inclusive")[-1], "longest": lags[-1],
    }
