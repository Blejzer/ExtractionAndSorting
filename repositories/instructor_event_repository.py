"""Instructor attendance and the registration details used for each event."""

from uuid import NAMESPACE_URL, uuid5

from config.database import mongodb
from domain.models.instructor_event import InstructorEvent


class InstructorEventRepository:
    def __init__(self):
        self.collection = mongodb.collection("instructor_events")

    def ensure_indexes(self):
        self.collection.create_index([("instructor_id", 1), ("event_id", 1)],
                                     unique=True, name="instructor_event_ids")
        self.collection.create_index([("event_id", 1)])

    def upsert(self, snapshot: InstructorEvent, *, session=None):
        # Deterministic _id enforces pair uniqueness before optional index setup.
        key = uuid5(NAMESPACE_URL, "pfe:instructor-event:" + repr((snapshot.instructor_id, snapshot.event_id))).hex
        self.collection.update_one({"_id": key}, {"$set": snapshot.to_mongo()}, upsert=True, session=session)

    def find(self, iid, eid):
        return InstructorEvent.from_mongo(self.collection.find_one({"instructor_id": iid, "event_id": eid}))

    def list_for_instructor(self, iid):
        return [InstructorEvent.model_validate(doc) for doc in self.collection.find({"instructor_id": iid})]

    def find_instructors(self, eid):
        return [doc["instructor_id"] for doc in self.collection.find({"event_id": eid})]
