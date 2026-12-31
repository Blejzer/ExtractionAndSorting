"""Representing countries suggested from citizenship stay visible for review."""

import json
import re
from unittest.mock import MagicMock

import openpyxl
import pytest

from app import create_app
from domain.models.event import Event
from domain.models.instructor import Instructor
from repositories.instructor_repository import InstructorRepository
from services.imports.instructors import country_from_citizenships
from services.upload_service import upload_preview_data
from tests.test_instructors import sample_layout_workbook, storage


@pytest.mark.parametrize("values, expected", [
    (["United States"], "United States"),
    (["United States", "UNITED STATES"], "UNITED STATES"),
    (["Croatia", "Croatian"], "Croatia, Europe & Eurasia"),
    (["Bosnia and Herzegovina"], "Bosnia and Herzegovina, Europe & Eurasia"),
    (["Croatia; Serbia"], ""),
    (["Croatia / Serbia"], ""),
    (["United States", "World"], "United States"),
    (["None", "nan", "/", "-"], ""),
    (None, ""),
])
def test_country_suggestion_requires_one_citizenship(values, expected):
    assert country_from_citizenships(values) == expected


def test_parser_uses_citizenship_and_marks_only_suggested_country(tmp_path, monkeypatch):
    import services.import_service_v2 as importer
    path = tmp_path / "PFE26M5.xlsx"
    sample_layout_workbook(path)
    book = openpyxl.load_workbook(path)
    online = book["MAIN ONLINE"]
    columns = {cell.value: cell.column for cell in online[2] if cell.value}
    online.cell(4, columns["Citizenship(s)"], "United States")
    online.cell(4, columns["Country of Birth"], "Canada")
    online.cell(5, columns["Country"], "Croatia")
    online.cell(5, columns["Citizenship(s)"], "United States")
    book.save(path)
    monkeypatch.setattr(importer, "translate_participant_records", lambda records: None)
    monkeypatch.setattr(importer, "PREVIEW_PARTICIPANT_LOOKUP", False)
    people = importer.parse_for_commit(str(path))["preview"]["instructors"]
    assert people[0]["country"] == "United States" and people[0]["country_needs_review"] is True
    assert "Croatia" in people[1]["country"] and people[1]["country_needs_review"] is False


def test_preview_saving_keeps_red_flag_until_country_reviewed(tmp_path):
    path = tmp_path / "review.preview.json"
    person = Instructor(name="Jane Sample", country="United States", country_needs_review=True).model_dump()
    path.write_text(json.dumps({"event": {"eid": "E1", "title": "Example"}, "instructors": [person]}))
    app = create_app()
    app.config["UPLOADS_DIR"] = str(tmp_path)
    client = app.test_client()
    url = "/imports/preview/review.preview.json"
    response = client.get(url)
    assert b'form-control border-danger text-danger' in response.data
    assert b'Taken from citizenship' in response.data and b'Country reviewed' in response.data
    assert b'Representing country' in response.data
    client.post(url, data={"upload_now": "0", "instructors[0][country]": "United States"})
    assert json.loads(path.read_text())["instructors"][0]["country_needs_review"] is True
    assert b'border-danger text-danger' in client.get(url).data
    client.post(url, data={"upload_now": "0", "instructors[0][country_reviewed]": "1",
                           "instructors[0][country]": "Croatia"})
    saved = json.loads(path.read_text())["instructors"][0]
    assert saved["country"] == "Croatia, Europe & Eurasia" and saved["country_needs_review"] is False
    assert b'border-danger text-danger' not in client.get(url).data


class InstructorCollection:
    def __init__(self):
        self.docs = {}

    def find_one(self, query, *, session=None):
        doc = self.docs.get(query["_id"])
        return dict(doc) if doc else None

    def find(self, query, *, session=None):
        regex = query.get("name", {}).get("$regex", "")
        return [dict(doc) for doc in self.docs.values() if re.search(regex, doc.get("name", ""), re.IGNORECASE)]

    def update_one(self, query, update, *, upsert=False, session=None):
        iid = query["_id"]
        if iid not in self.docs:
            assert upsert
            self.docs[iid] = {"_id": iid, **update.get("$setOnInsert", {})}
        self.docs[iid].update(update.get("$set", {}))


def test_country_enrichment_keeps_profile_id_event_links_and_review(storage):
    repo = InstructorRepository()
    repo.collection = InstructorCollection()
    storage["instructor_repo"] = repo
    original = repo.save(Instructor(name="Jane Sample", email="jane@example.com"))
    event = Event(eid="E1", title="Existing event", instructors=[original.iid], participants=["P1"])
    storage["event_repo"].events[event.eid] = event

    def import_country(country, needs_review):
        data = {"event": {"eid": event.eid}, "instructors": [
            {"name": "Jane Sample", "country": country, "country_needs_review": needs_review}
        ]}
        return upload_preview_data(data, existing_event_id=event.eid, instructors_only=True, **storage)

    for _ in range(2):
        result = import_country("United States", True)
        assert result["instructors"][0].iid == original.iid
        assert result["instructors"][0].country_needs_review is True
    assert event.instructors == [original.iid] and event.participants == ["P1"]
    assert len(repo.collection.docs) == 1
    assert repo.find_by_iid(original.iid).email == "jane@example.com"

    import_country("United States", False)
    assert repo.find_by_iid(original.iid).country_needs_review is False
    import_country("United States", True)  # Reimporting a suggestion retains the earlier review.
    import_country("", False)  # Missing source data does not clear the reviewed country.
    stored = repo.find_by_iid(original.iid)
    assert stored.country == "United States" and stored.country_needs_review is False
    assert event.instructors == [original.iid] and len(repo.collection.docs) == 1


def test_country_enrichment_does_not_overwrite_different_known_country():
    repo = InstructorRepository()
    repo.collection = InstructorCollection()
    original = repo.save(Instructor(name="Jane Sample"))
    first = repo.save(Instructor(name="Jane Sample", country="United States"))
    other = repo.save(Instructor(name="Jane Sample", country="Croatia", country_needs_review=True))
    assert first.iid == original.iid and other.iid != original.iid
    assert repo.find_by_iid(original.iid).country == "United States"


def test_pending_country_is_red_in_directory_profile_and_event(monkeypatch):
    import routes.instructors as routes
    import routes.events as event_routes
    from tests.test_event_detail_route import _make_detail
    person = Instructor(name="Jane Sample", country="United States", iid="I1", country_needs_review=True)
    repo = MagicMock()
    repo.list_page.return_value = ([person], 1)
    repo.find_by_iid.return_value = person
    monkeypatch.setattr(routes, "InstructorRepository", lambda: repo)
    events = MagicMock()
    events.find_by_instructor.return_value = []
    monkeypatch.setattr(routes, "EventRepository", lambda: events)
    detail = _make_detail()
    detail.instructors = [person]
    monkeypatch.setattr(event_routes, "event_detail_for_display", lambda *args, **kwargs: detail)
    app = create_app()
    client = app.test_client()
    for url in ("/instructors", "/instructors/I1", "/events/E123"):
        response = client.get(url)
        assert response.status_code == 200
        assert b'text-danger' in response.data and b'From citizenship' in response.data
        assert b'United States' in response.data
