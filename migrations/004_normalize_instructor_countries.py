"""Normalize stored instructor country labels in place; dry run by default."""

import argparse

from config.database import mongodb
from utils.instructor_countries import normalize_instructor_record


def normalize(database, *, apply=False):
    counts = {}
    for name, fields in (
        ("instructors", ("country", "birth_country", "citizenships")),
        ("instructor_events", ("travel_doc_issued_by",)),
    ):
        collection = database.collection(name)
        count = 0
        for doc in collection.find({}, {field: 1 for field in fields}):
            normalized = normalize_instructor_record(doc)
            updates = {field: normalized[field] for field in fields if field in doc and normalized[field] != doc[field]}
            if updates:
                count += 1
                if apply:
                    collection.update_one({"_id": doc["_id"]}, {"$set": updates})
        counts[name] = count
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    counts = normalize(mongodb, apply=args.apply)
    print(f"{'Updated' if args.apply else 'Would update'}: {counts}")
    if not args.apply:
        print("Re-run with --apply after reviewing the counts. Instructor IDs and event links are retained.")
