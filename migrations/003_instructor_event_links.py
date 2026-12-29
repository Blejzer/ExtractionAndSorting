"""Backfill attendance links; run with --apply to write after dry-run review."""

import argparse

from config.database import mongodb
from domain.models.instructor_event import InstructorEvent
from repositories.instructor_event_repository import InstructorEventRepository


def backfill(database, *, apply=False):
    repository = InstructorEventRepository()
    repository.collection = database.collection("instructor_events")
    count = 0
    for event in database.collection("events").find({}, {"eid": 1, "instructors": 1}):
        if not event.get("eid"):
            continue
        for iid in dict.fromkeys(event.get("instructors") or []):
            if not database.collection("instructors").find_one({"_id": iid}):
                continue
            if repository.collection.find_one({"instructor_id": iid, "event_id": event["eid"]}):
                continue
            count += 1
            if apply:
                repository.upsert(InstructorEvent(instructor_id=iid, event_id=event["eid"]))
    if apply:
        repository.ensure_indexes()
    return count


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    count = backfill(mongodb, apply=args.apply)
    print(f"{'Created' if args.apply else 'Would create'} {count} instructor/event links.")
    if not args.apply:
        print("Re-run with --apply to write. Registration details need a Master Tracker reimport.")
