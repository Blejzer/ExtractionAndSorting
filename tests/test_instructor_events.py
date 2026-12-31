"""Instructor registration snapshots remain independent across events and roles."""

from datetime import datetime
import importlib.util
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import openpyxl
import pytest
from pydantic import ValidationError

from app import create_app
from domain.models.event import Event
from domain.models.event_participant import EventParticipant
from domain.models.instructor import Instructor
from domain.models.instructor_event import InstructorEvent
from repositories.instructor_event_repository import InstructorEventRepository
from repositories.instructor_repository import InstructorRepository
from services.upload_service import UploadError, upload_preview_data
from tests.test_instructor_country_review import InstructorCollection
from tests.test_instructors import sample_layout_workbook, storage
from tests.test_upload_service import _base_event


def registration(**updates):
    return dict(name="Jane Sample", country="United States", gender="Female", dob="1980-02-10",
                pob="Example City", birth_country="United States", citizenships=["United States"],
                unit="Training", rank="Officer", intl_authority=False, bio_short="Fictional biography",
                transportation="Air (Airplane)", traveling_from="Example airport", returning_to="Example city",
                travel_doc_type="Passport", travel_doc_number="SAMPLE001", travel_doc_issue_date="2020-01-01",
                travel_doc_expiry_date="2030-01-01", travel_doc_issued_by="United States", bank_name="Example Bank",
                iban="EXAMPLE ACCOUNT", iban_type="USD", swift="EXAMPLE", requires_visa_hr=False, **updates)


class SnapshotCollection:
    def __init__(self):
        self.docs = {}
        self.indexes = []

    def find_one(self, query, **kwargs):
        return next(iter(self.find(query)), None)

    def find(self, query, *args):
        return [dict(doc) for doc in self.docs.values() if all(doc.get(k) == v for k, v in query.items())]

    def update_one(self, query, update, **kwargs):
        key = query["_id"]
        if key not in self.docs:
            self.docs[key] = {"_id": key}
        self.docs[key].update(update.get("$set", {}))

    def create_index(self, keys, **kwargs):
        self.indexes.append((keys, kwargs))


def repositories(storage):
    profiles = InstructorRepository()
    profiles.collection = InstructorCollection()
    snapshots = InstructorEventRepository()
    snapshots.collection = SnapshotCollection()
    storage.update(instructor_repo=profiles, instructor_event_repo=snapshots)
    return profiles, snapshots


def test_instructor_snapshot_has_participant_registration_fields_and_native_dates():
    common = set(EventParticipant.model_fields) - {"participant_id", "event_id"}
    assert common <= set(InstructorEvent.model_fields)
    assert "participant_id" not in InstructorEvent.model_fields
    fields = {k: v for k, v in registration().items() if k in InstructorEvent.model_fields}
    snapshot = InstructorEvent(instructor_id="I1", event_id="E1", **fields)
    assert isinstance(snapshot.to_mongo()["travel_doc_issue_date"], datetime)
    assert snapshot.requires_visa_hr is False
    assert InstructorEvent(instructor_id="I1", event_id="E1").to_mongo() == {"instructor_id": "I1", "event_id": "E1"}


@pytest.mark.parametrize("fields", [
    {"travel_doc_issue_date": "2031-01-01", "travel_doc_expiry_date": "2030-01-01"},
    {"transportation": "Other"}, {"transportation": "Bus"}, {"travel_doc_type": "Unknown"},
    {"iban_type": "Unknown"}, {"travel_doc_expiry_date": "not a date"},
])
def test_supplied_snapshot_fields_follow_participant_validation(fields):
    with pytest.raises(ValidationError):
        InstructorEvent(instructor_id="I1", event_id="E1", **fields)


def test_import_keeps_profile_fields_and_separate_snapshots_for_each_event(storage):
    profiles, snapshots = repositories(storage)
    first = upload_preview_data({"event": _base_event(), "instructors": [registration()]}, **storage)
    iid = first["event"].instructors[0]
    second_source = registration()
    second_source.update(bank_name="Different Bank", traveling_from="Another city", travel_doc_number="SAMPLE002")
    second = upload_preview_data({"event": {**_base_event(), "eid": "EVT-002"}, "instructors": [second_source]}, **storage)
    assert second["event"].instructors == [iid]
    assert profiles.find_by_iid(iid).dob == datetime(1980, 2, 10)
    assert profiles.find_by_iid(iid).citizenships == ["United States"]
    assert profiles.find_by_iid(iid).intl_authority is False
    assert "bank_name" not in profiles.collection.docs[iid]
    assert snapshots.find(iid, "EVT-001").bank_name == "Example Bank"
    assert snapshots.find(iid, "EVT-002").bank_name == "Different Bank"
    assert snapshots.find(iid, "EVT-001").travel_doc_number == "SAMPLE001"
    assert storage["participant_repo"].counter == 1 and not storage["participant_event_repo"].snapshots
    assert len(snapshots.list_for_instructor(iid)) == 2


def test_reimport_partial_details_retains_existing_values_and_country_id(storage):
    profiles, snapshots = repositories(storage)
    original = profiles.save(Instructor(name="Jane Sample"))
    event = Event(eid="E1", title="Existing", participants=["P1"], instructors=[original.iid])
    storage["event_repo"].events[event.eid] = event
    for fields in (registration(), {"name": "Jane Sample", "country": "United States", "bank_name": "Updated Bank", "iban": ""}):
        upload_preview_data({"event": {"eid": event.eid}, "instructors": [fields]},
                            existing_event_id=event.eid, instructors_only=True, **storage)
    assert len(snapshots.collection.docs) == 1
    assert event.instructors == [original.iid] and event.participants == ["P1"]
    saved = snapshots.find(original.iid, event.eid)
    assert saved.bank_name == "Updated Bank" and saved.iban == "EXAMPLE ACCOUNT"
    assert saved.transportation == "Air (Airplane)"


@pytest.mark.parametrize("bad", [{"travel_doc_expiry_date": "bad"}, {"iban_type": "unknown"}, {"event_id": "WRONG"}])
def test_bad_second_instructor_rejected_before_any_profile_or_snapshot_write(storage, bad):
    profiles, snapshots = repositories(storage)
    second = {**registration(), "name": "Alex Other", **bad}
    with pytest.raises(UploadError):
        upload_preview_data({"event": _base_event(), "instructors": [registration(), second]}, **storage)
    assert not profiles.collection.docs and not snapshots.collection.docs and not storage["event_repo"].events


def test_parser_and_preview_keep_all_registration_fields(tmp_path, monkeypatch):
    import services.import_service_v2 as parser
    path = tmp_path / "PFE26M5.xlsx"
    sample_layout_workbook(path)
    book = openpyxl.load_workbook(path)
    online = book["MAIN ONLINE"]
    columns = {cell.value: cell.column for cell in online[2] if cell.value}
    changes = {"Gender": "Female", "Date of Birth (DOB)": datetime(1980, 2, 10), "Citizenship(s)": "United States",
               "Unit": "Training", "Authority": "No", "Short professional biography": "Fictional biography",
               "Transportation": "Air (Airplane)", "Traveling from": "Example city", "Returning to": "Example city",
               "Traveling document type": "Passport", "Traveling document number": "SAMPLE001",
               "Traveling document issuance date": datetime(2020, 1, 1), "Traveling document expiration date": datetime(2030, 1, 1),
               "Bank name": "Example Bank", "IBAN": "EXAMPLE ACCOUNT", "IBAN Type": "USD", "SWIFT": "EXAMPLE"}
    for field, value in changes.items():
        online.cell(4, columns[field], value)
    book.save(path)
    monkeypatch.setattr(parser, "translate_participant_records", lambda records: None)
    monkeypatch.setattr(parser, "translate_instructor_biographies", lambda records: None)
    monkeypatch.setattr(parser, "PREVIEW_PARTICIPANT_LOOKUP", False)
    data = parser.parse_for_commit(str(path))["preview"]["instructors"][0]
    assert data["dob"] == "1980-02-10" and data["unit"] == "Training"
    assert data["travel_doc_number"] == "SAMPLE001" and data["bank_name"] == "Example Bank"
    assert data["travel_doc_expiry_date"] == "2030-01-01" and data["country_needs_review"]
    import json
    preview = tmp_path / "registration.preview.json"
    preview.write_text(json.dumps({"event": _base_event(), "instructors": [data]}))
    app = create_app()
    app.config["UPLOADS_DIR"] = str(tmp_path)
    client = app.test_client()
    response = client.get("/imports/preview/registration.preview.json")
    assert b'SAMPLE001' in response.data and b'Example Bank' in response.data
    client.post("/imports/preview/registration.preview.json", data={
        "upload_now": "0", "instructors[0][bank_name]": "Edited Bank", "instructors[0][citizenships]": "United States; Canada"})
    saved = json.loads(preview.read_text())["instructors"][0]
    assert saved["bank_name"] == "Edited Bank" and saved["travel_doc_number"] == "SAMPLE001"
    assert saved["citizenships"] == ["United States", "Canada"] and saved["country_needs_review"] is True


def test_instructor_event_page_is_authenticated_and_scoped_to_link(monkeypatch):
    import routes.instructors as routes
    profiles = MagicMock()
    profiles.find_by_iid.return_value = Instructor(iid="I1", name="Jane Sample")
    events = MagicMock()
    events.find_by_eid.return_value = Event(eid="E1", title="Example", instructors=["I1"])
    snapshots = MagicMock()
    snapshots.find.return_value = InstructorEvent(instructor_id="I1", event_id="E1", bank_name="Example Bank")
    monkeypatch.setattr(routes, "InstructorRepository", lambda: profiles)
    monkeypatch.setattr(routes, "EventRepository", lambda: events)
    monkeypatch.setattr(routes, "InstructorEventRepository", lambda: snapshots)
    app = create_app()
    client = app.test_client()
    response = client.get("/instructors/I1/events/E1")
    assert response.status_code == 200 and b'Example Bank' in response.data
    snapshots.find.assert_called_once_with("I1", "E1")
    snapshots.find.return_value = None
    assert b'No event-specific registration details saved yet' in client.get("/instructors/I1/events/E1").data
    events.find_by_eid.return_value = Event(eid="OTHER", title="Other")
    assert client.get("/instructors/I1/events/OTHER").status_code == 404
    app.config["LOGIN_DISABLED"] = False
    assert client.get("/instructors/I1/events/E1").status_code == 302


def test_backfill_is_dry_run_by_default_and_preserves_existing_snapshots():
    spec = importlib.util.spec_from_file_location("instructor_backfill", Path("migrations/003_instructor_event_links.py"))
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    events = SimpleNamespace(find=lambda *args: [{"eid": "E1", "instructors": ["I1", "I1", "MISSING"]}])
    profiles = SimpleNamespace(find_one=lambda query: {"_id": "I1"} if query["_id"] == "I1" else None)
    snapshots = SnapshotCollection()
    db = SimpleNamespace(collection=lambda name: {"events": events, "instructors": profiles, "instructor_events": snapshots}[name])
    assert migration.backfill(db) == 1 and not snapshots.docs
    assert migration.backfill(db, apply=True) == 1 and len(snapshots.docs) == 1
    doc = next(iter(snapshots.docs.values()))
    doc["bank_name"] = "Keep me"
    assert migration.backfill(db, apply=True) == 0
    assert doc["bank_name"] == "Keep me" and snapshots.indexes[0][1]["unique"] is True
