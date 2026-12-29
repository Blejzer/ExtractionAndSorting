"""Persistence and browsing for instructor profiles."""

import re
from datetime import datetime, timezone

from config.database import mongodb
from domain.models.instructor import Instructor
from utils.names import participant_name_key


class InstructorRepository:
    def __init__(self):
        self.collection = mongodb.collection("instructors")

    def save(self, instructor, *, session=None):
        instructor = instructor.identified()
        existing = self.collection.find_one({"_id": instructor.iid}, session=session)
        if existing is None and instructor.country:
            # Enrich a profile imported before its country was available,
            # retaining the ID already referenced by its events.
            blank_id = instructor.model_copy(update={"country": ""}).identified().iid
            candidate = self.collection.find_one({"_id": blank_id}, session=session)
            if candidate and participant_name_key(candidate.get("country")) in (
                "", participant_name_key(instructor.country)
            ):
                existing = candidate
        if existing:
            stored = Instructor.model_validate(existing)
            updates = {key: value for key, value in instructor.model_dump().items()
                       if value or key == "country_needs_review" or (key == "intl_authority" and value is not None)}
            if stored.country and (
                not instructor.country or (instructor.country_needs_review and not stored.country_needs_review)
            ):
                # A missing value or a fresh suggestion does not undo review.
                updates.update(country=stored.country, country_needs_review=stored.country_needs_review)
            instructor = stored.model_copy(update={**updates, "iid": existing["_id"]})
        now = datetime.now(timezone.utc)
        # MongoDB's built-in _id index provides uniqueness for repeat imports.
        values = {key: value for key, value in instructor.model_dump().items()
                  if value or key == "country_needs_review" or (key == "intl_authority" and value is not None)}
        self.collection.update_one(
            {"_id": instructor.iid},
            {"$set": {**values, "updated_at": now}, "$setOnInsert": {"created_at": now}},
            upsert=True, session=session,
        )
        return instructor

    def find_by_iid(self, iid):
        doc = self.collection.find_one({"_id": iid})
        return Instructor.model_validate(doc) if doc else None

    def find_by_ids(self, ids):
        if not ids:
            return []
        records = [Instructor.model_validate(doc) for doc in self.collection.find({"_id": {"$in": ids}})]
        return sorted(records, key=lambda record: record.name.casefold())

    def list_page(self, *, search="", page=1, per_page=25):
        query = {}
        if search:
            query = {"$or": [{field: {"$regex": re.escape(search), "$options": "i"}}
                              for field in ("name", "country", "position", "organization", "email")]}
        total = self.collection.count_documents(query)
        cursor = self.collection.find(query).sort([("name", 1), ("_id", 1)]).skip((page - 1) * per_page).limit(per_page)
        return [Instructor.model_validate(doc) for doc in cursor], total
