from datetime import datetime, timezone

from measure.lag import summary, trips

SINCE = datetime(2027, 1, 4, 10, tzinfo=timezone.utc)


def change(lsn, committed, received):
    return {"commit_lsn": lsn, "committed_at": f"2027-01-04 {committed}+00", "received_at": f"2027-01-04T{received}+00:00"}


def publication(at, lsn):
    return {"published_at": f"2027-01-04T{at}+00:00", "last_commits": {"erp_fr": lsn}}


PUBLICATIONS = [publication("10:05:00", 10), publication("10:10:00", 30)]


def test_a_change_counts_from_the_first_publication_that_contains_it():
    changes = [change(10, "10:01:00", "10:01:01"), change(20, "10:04:00", "10:04:01")]
    first, second = trips("erp_fr", changes, PUBLICATIONS, SINCE)
    assert (first.lag.total_seconds(), second.lag.total_seconds()) == (240, 360)
    assert summary([first, second])["longest"] == 360


def test_a_bulk_update_is_one_trip_and_old_changes_are_left_out():
    changes = [change(5, "09:59:00", "09:59:01"), change(10, "10:01:00", "10:01:01"), change(10, "10:01:00", "10:01:02")]
    assert len(trips("erp_fr", changes, PUBLICATIONS, SINCE)) == 1


def test_a_change_not_published_yet():
    (trip,) = trips("erp_fr", [change(40, "10:09:00", "10:09:01")], PUBLICATIONS, SINCE)
    assert trip.published_at is None
