"""Step-one instructor workflow, using fictional workbooks and isolated storage."""

import json
from contextlib import nullcontext
from datetime import datetime
from unittest.mock import MagicMock

import openpyxl
import pytest
from openpyxl.worksheet.table import Table
from openpyxl.utils import range_boundaries

from app import create_app
from domain.models.event import Event
from domain.models.instructor import Instructor
from repositories.instructor_repository import InstructorRepository
from services.upload_service import UploadError, upload_preview_data
from tests.test_master_tracker_identity import _master_tracker
from tests.test_upload_service import FakeEventRepo, FakeParticipantRepo, FakeParticipantEventRepo, _base_event


def workbook(path, *, header="Name and Last Name"):
    _master_tracker(path)
    book = openpyxl.load_workbook(path)
    sheet = book.create_sheet("Staff")
    sheet.append([header, "Country", "Organization"])
    sheet.append(["SAMPLE, Jane", "Croatia", "Fictional academy"])
    sheet.append([" jane   SAMPLE ", "Croatia", ""])
    sheet.append(["Other, Alex", "", ""])
    sheet.append(["", "", ""])
    sheet.append(["TOTAL", "", ""])
    sheet.add_table(Table(displayName="tableInst", ref="A1:C6"))
    sheet["E1"], sheet["E2"] = "Name and Last Name", "Excluded FACILITATOR"
    sheet.add_table(Table(displayName="tableFac", ref="E1:E2"))
    book.save(path)


def sample_layout_workbook(path, *, legacy=False):
    """Reproduce supplied table offsets/headers with entirely fictional data."""
    from utils.excel import get_mapping
    book = openpyxl.Workbook()
    staff = book.active
    staff.title = "Participants"
    staff["A1"] = "PFE26M5 Fictional training"
    staff["A2"] = "September 7 - 11 - Opatija, CROATIA"
    roster_headers = ["No.", *get_mapping("Participants", "tableInst")]

    def table(sheet, name, ref, headers, records):
        col, row, _, _ = range_boundaries(ref)
        for offset, values in enumerate([headers, *records]):
            for index, value in enumerate(values):
                sheet.cell(row + offset, col + index, value)
        sheet.add_table(Table(displayName=name, ref=ref))

    table(staff, "tableCro", "A16:K20", roster_headers, [[1, "Alex STUDENT"]])
    table(staff, "tableInst", "A46:K49", roster_headers,
          [[1, "Jane SAMPLE"], [2, "Morgan TAYLOR JR"], [3, None]])
    table(staff, "tblFac", "A51:K57", roster_headers, [[1, "Faye FACILITATOR"]])
    table(staff, "tblTech", "A59:K66", roster_headers, [[1, "Terry TECHNICIAN"]])

    online = book.create_sheet("Main Online" if legacy else "MAIN ONLINE")
    headers = ["No", "Country", "Gender", "Name", "Middle name", "Last name",
               "Date of Birth (DOB)", "Place Of Birth (POB)", "Country of Birth", "Citizenship(s)",
               "Phone number", "Email address", "Traveling document type", "Traveling document number",
               "Traveling document issuance date", "Traveling document expiration date", "Traveling document issued by",
               "Do you require Visa to travel to Croatia", "Transportation", "Traveling from", "Returning to",
               "Diet restrictions", "Organization", "Unit", "Position", "Rank", "Authority",
               "Short professional biography", "Bank name", "IBAN", "IBAN Type", "SWIFT"]
    records = [
        {"Name": "Alex", "Last name": "Student", "Gender": "Male", "Country": "Croatia",
         "Date of Birth (DOB)": datetime(1990, 1, 1)},
        {"Name": "Jane", "Last name": "Sample", "Position": "Senior trainer", "Organization": "Fictional academy",
         "Email address": "jane@example.com", "Phone number": "+385911234567"},
        {"Name": "Morgan", "Last name": "Taylor Jr", "Position": "Instructor", "Organization": None},
    ]
    table(online, "ParticipantsList", "B2:AG32", headers,
          [[record.get(header) for header in headers] for record in records])
    names = book.create_sheet("Participants List" if legacy else "ParticpantsList")
    table(names, "ParticipantsLista", "B2:H23",
          ["No.", "Name (LAST, First, Middle) ", "Position", "Phone", "email", "Country", "Name - Position"],
          [[1, "STUDENT, Alex", "Inspector", None, None, "Croatia", None]])
    cost = book.create_sheet("COST Overview")
    cost["A17"], cost["B17"] = "GRAND TOTAL ", 1000
    book.save(path)


@pytest.mark.parametrize("legacy", [False, True], ids=["26M5", "25M1"])
def test_sample_layout_matches_offset_tables_suffixes_and_missing_cells(tmp_path, monkeypatch, legacy):
    import services.import_service_v2 as imports
    path = tmp_path / "PFE26M5.xlsx"
    sample_layout_workbook(path, legacy=legacy)
    monkeypatch.setattr(imports, "translate_participant_records", lambda records: None)
    monkeypatch.setattr(imports, "PREVIEW_PARTICIPANT_LOOKUP", False)
    assert imports.validate_excel_file_for_import(str(path))[0]
    preview = imports.parse_for_commit(str(path))["preview"]
    assert len(preview["participants"]) == 1
    jane, morgan = preview["instructors"]
    assert jane["position"] == "Senior trainer" and jane["email"] == "jane@example.com"
    assert jane["organization"] == "Fictional academy" and jane["phone"] == "+385911234567"
    assert jane["country"] == ""  # Neither 'None' nor an inferred birthplace.
    assert morgan["name"] == "Morgan TAYLOR JR" and morgan["position"] == "Instructor"
    assert morgan["country"] == morgan["organization"] == morgan["email"] == morgan["phone"] == ""


@pytest.mark.parametrize("missing", [None, float("nan")])
def test_instructor_lookup_missing_values_remain_empty(missing):
    import pandas as pd
    from services.imports.lookup_builders import build_lookup_main_online, build_lookup_participantslista
    row = {"Name": "Jane", "Last name": "Sample", "Middle name": missing,
           "Country": missing, "Organization": missing, "Position": missing, "Email address": missing}
    record = next(iter(build_lookup_main_online(pd.DataFrame([row]), translate_fields=False).values()))
    assert record["name"] == "Jane SAMPLE"
    assert all(record[key] == "" for key in ("country", "position_online", "organization", "email_list"))
    positions = pd.DataFrame([{"Name (LAST, First, Middle)": "SAMPLE, Jane", "Country": missing,
                               "Position": missing, "email": missing}])
    record = next(iter(build_lookup_participantslista(positions).values()))
    assert all(record[key] == "" for key in ("country", "position", "email"))


def test_parser_extracts_and_enriches_instructors_without_changing_attendance(tmp_path, monkeypatch):
    import services.import_service_v2 as imports
    path = tmp_path / "PFE26M1.xlsx"
    workbook(path)
    monkeypatch.setattr(imports, "translate_participant_records", lambda records: None)
    real_load = openpyxl.load_workbook
    loader = MagicMock(side_effect=real_load)
    monkeypatch.setattr(openpyxl, "load_workbook", loader)
    result = imports.parse_for_commit(str(path))["preview"]
    assert loader.call_count == 1
    assert len(result["participants"]) == 1  # Jane can hold both roles.
    assert len(result["instructors"]) == 2
    jane, alex = result["instructors"]
    assert jane["name"] == "Jane SAMPLE"
    assert jane["position"] == "Inspector"
    assert jane["organization"] == "Fictional academy"
    assert "Croatia" in jane["country"]
    assert alex["name"] == "Alex OTHER" and alex["country"] == ""
    assert "grade" not in jane and "transportation" in jane


@pytest.mark.parametrize("legacy", [False, True], ids=["26M5", "25M1"])
def test_instructor_bios_translate_in_preview_and_save_complete_text(tmp_path, monkeypatch, storage, legacy):
    import services.import_service_v2 as imports
    from utils import translation

    path = tmp_path / "PFE26M5.xlsx"
    sample_layout_workbook(path, legacy=legacy)
    book = openpyxl.load_workbook(path)
    online = book["Main Online" if legacy else "MAIN ONLINE"]
    columns = {cell.value: cell.column for cell in online[2] if cell.value}
    source = "Es instructora. Tiene experiencia."
    english = "She is an instructor. She has experience."
    participant_bio = "An experienced participant."
    online.cell(3, columns["Short professional biography"], participant_bio)
    for row in (4, 5):
        online.cell(row, columns["Short professional biography"], source)
        online.cell(row, columns["Gender"], "Female")
        online.cell(row, columns["Date of Birth (DOB)"], datetime(1980, 1, 1))
    book.save(path)

    calls = []

    def translate_response(url, *, params, timeout):
        assert url == translation.GOOGLE_TRANSLATE_URL
        assert params["sl"] == "auto" and params["tl"] == "en"
        text = params["q"]
        calls.append(text)
        response = MagicMock()
        segments = [["She is an instructor. ", "Es instructora. "], ["She has experience.", "Tiene experiencia."]]
        response.json.return_value = [segments, None, "es"] if text == source else [[[text, text]], None, "en"]
        return response

    monkeypatch.setattr(translation.requests, "get", translate_response)
    monkeypatch.setattr(imports, "PREVIEW_PARTICIPANT_LOOKUP", False)
    preview = imports.parse_for_commit(str(path))["preview"]
    assert [person["bio_short"] for person in preview["instructors"]] == [english, english]
    assert preview["participants"][0]["bio_short"] == participant_bio
    assert calls.count(source) == 1
    assert "Fictional academy" not in calls  # Instructor translation is limited to bios.

    event = Event(eid=preview["event"]["eid"], title="Existing event", participants=["P1"])
    storage["event_repo"].events[event.eid] = event
    upload_preview_data(preview, existing_event_id=event.eid, instructors_only=True, **storage)
    assert [person.bio_short for person in storage["instructor_repo"].records.values()] == [english, english]
    assert event.participants == ["P1"]


def test_malformed_instructor_table_is_reported(tmp_path):
    from services.import_service_v2 import parse_for_commit
    path = tmp_path / "PFE26M1.xlsx"
    workbook(path, header="Unexpected header")
    with pytest.raises(ValueError, match="tableInst.*Name and Last Name"):
        parse_for_commit(str(path))


def test_proceed_keeps_instructors_in_saved_preview(tmp_path):
    path = tmp_path / "PFE26M1.xlsx"
    workbook(path)
    app = create_app()
    app.config["UPLOADS_DIR"] = str(tmp_path)
    response = app.test_client().post("/imports/proceed", data={"filename": path.name})
    assert response.status_code == 302
    preview = json.loads((tmp_path / "PFE26M1.preview.json").read_text())
    assert len(preview["instructors"]) == 2 and len(preview["participants"]) == 1


def test_legacy_workbook_and_event_have_empty_instructor_roster(tmp_path):
    from services.import_service_v2 import parse_for_commit
    path = tmp_path / "PFE26M1.xlsx"
    _master_tracker(path)
    assert parse_for_commit(str(path))["preview"]["instructors"] == []
    assert Event.from_mongo({"eid": "OLD", "title": "Old event"}).instructors == []
    event = Event(eid="E1", title="Event", instructors=["I1"])
    assert Event.from_mongo(event.to_mongo()) == event
    assert event.model_dump()["instructors"] == ["I1"]


def test_instructor_identity_is_stable_and_separate_from_participant_ids():
    first = Instructor(name="SAMPLE, Jane", country="Croatia").identified()
    second = Instructor(name=" JANE   SAMPLE ", country=" croatia ").identified()
    assert first.iid == second.iid and first.iid.startswith("I")
    assert first.iid != Instructor(name="Jane Sample", country="Albania").identified().iid
    assert first.iid != Instructor(name="Jané Sample", country="Croatia").identified().iid


class InstructorStore:
    def __init__(self):
        self.records = {}

    def save(self, instructor, *, session=None):
        assert session is not None
        self.records[instructor.iid] = instructor
        return instructor


class EventStore(FakeEventRepo):
    def add_instructors(self, eid, ids, *, session=None):
        event = self.events.get(eid)
        if event:
            event.instructors = list(dict.fromkeys(event.instructors + ids))
        return event


class InstructorEventStore:
    def __init__(self):
        self.records = {}

    def upsert(self, snapshot, *, session=None):
        assert session is not None
        key = (snapshot.instructor_id, snapshot.event_id)
        self.records[key] = {**self.records.get(key, {}), **snapshot.to_mongo()}


@pytest.fixture
def storage(monkeypatch):
    import services.upload_service as uploads
    class Session:
        def __enter__(self):
            return self
        def __exit__(self, *args):
            return False
        def start_transaction(self):
            return nullcontext()
    monkeypatch.setattr(uploads.mongodb, "start_session", Session, raising=False)
    monkeypatch.setattr(uploads, "refresh_participant_cache", lambda: None)
    return dict(event_repo=EventStore(), instructor_repo=InstructorStore(), instructor_event_repo=InstructorEventStore(),
                participant_repo=FakeParticipantRepo(), participant_event_repo=FakeParticipantEventRepo())


def test_upload_links_instructors_and_reuses_profiles_across_events(storage):
    data = {"event": _base_event(), "instructors": [{"name": "Jane Sample"}, {"name": "JANE SAMPLE"}]}
    result = upload_preview_data(data, **storage)
    assert len(result["event"].instructors) == 1
    assert result["event"].participants == []
    data["event"] = {**_base_event(), "eid": "EVT-002"}
    second = upload_preview_data(data, **storage)
    assert second["event"].instructors == result["event"].instructors
    assert len(storage["instructor_repo"].records) == 1
    assert storage["participant_repo"].counter == 1


def test_instructors_only_preserves_existing_event_and_is_repeatable(storage):
    event = Event(eid="EVT-001", title="Keep title", participants=["P1"], instructors=["I-existing"], cost=10)
    storage["event_repo"].events[event.eid] = event
    data = {"event": {"eid": event.eid}, "participants": [{"name": "Invalid participant"}],
            "participant_events": [{"participant_id": "INVALID"}], "instructors": [{"name": "Jane Sample"}]}
    for _ in range(2):
        upload_preview_data(data, existing_event_id=event.eid, instructors_only=True, **storage)
    assert event.participants == ["P1"] and event.title == "Keep title" and event.cost == 10
    assert len(event.instructors) == 2 and "I-existing" in event.instructors
    assert not storage["participant_repo"].participants


def test_invalid_instructor_rejected_before_any_writes(storage):
    data = {"event": _base_event(), "instructors": [{"name": "Jane Sample"}, {"name": " "}]}
    with pytest.raises(UploadError, match="Instructor"):
        upload_preview_data(data, **storage)
    assert not storage["event_repo"].events and not storage["instructor_repo"].records


def test_instructors_only_rejects_missing_event_and_mismatched_id(storage):
    data = {"event": _base_event(), "instructors": [{"name": "Jane Sample"}]}
    with pytest.raises(UploadError, match="no longer exists"):
        upload_preview_data(data, existing_event_id="EVT-001", instructors_only=True, **storage)
    with pytest.raises(UploadError, match="selected event changed"):
        upload_preview_data(data, existing_event_id="OTHER", instructors_only=True, **storage)
    assert not storage["instructor_repo"].records


def test_repository_uses_unique_id_and_does_not_erase_blank_fields():
    repo = InstructorRepository()
    repo.collection = MagicMock()
    repo.collection.find_one.return_value = None
    session = object()
    person = repo.save(Instructor(name="Jane Sample"), session=session)
    query, update = repo.collection.update_one.call_args.args
    assert query == {"_id": person.iid}
    assert "email" not in update["$set"]
    assert repo.collection.update_one.call_args.kwargs == {"upsert": True, "session": session}


def test_repository_search_is_literal_and_paginated():
    repo = InstructorRepository()
    repo.collection = MagicMock()
    repo.collection.count_documents.return_value = 30
    cursor = repo.collection.find.return_value.sort.return_value.skip.return_value.limit.return_value
    cursor.__iter__.return_value = iter([Instructor(name="Jane Sample", iid="I1").model_dump()])
    people, total = repo.list_page(search="[sample]", page=2, per_page=25)
    assert total == 30 and people[0].iid == "I1"
    query = repo.collection.find.call_args.args[0]
    assert all(condition[next(iter(condition))]["$regex"] == r"\[sample\]" for condition in query["$or"])
    repo.collection.find.return_value.sort.return_value.skip.assert_called_once_with(25)


def test_instructor_pages_search_profiles_auth_and_missing(monkeypatch):
    import routes.instructors as routes
    person = Instructor(name="Jane Sample", iid="I1", organization="Fictional academy")
    repo = MagicMock()
    repo.list_page.return_value = ([person], 30)
    repo.find_by_iid.return_value = person
    monkeypatch.setattr(routes, "InstructorRepository", lambda: repo)
    events = MagicMock()
    events.find_by_instructor.return_value = [Event(eid="E1", title="Teaching example")]
    monkeypatch.setattr(routes, "EventRepository", lambda: events)
    app = create_app()
    client = app.test_client()
    response = client.get("/instructors?search=Sample&page=2")
    assert response.status_code == 200 and b"Jane SAMPLE" in response.data
    repo.list_page.assert_called_once_with(search="Sample", page=2, per_page=25)
    response = client.get("/instructors/I1")
    assert b"Teaching example" in response.data and b"/events/E1" in response.data
    repo.find_by_iid.return_value = None
    assert client.get("/instructors/missing").status_code == 404
    app.config["LOGIN_DISABLED"] = False
    assert client.get("/instructors").status_code == 302
    assert client.get("/instructors/I1").status_code == 302


def test_import_preview_saves_instructors_and_can_upload_only_them(tmp_path, monkeypatch, storage):
    import routes.imports as routes
    event = Event(eid="EVT-001", title="Keep me", participants=["P1"])
    storage["event_repo"].events[event.eid] = event
    monkeypatch.setattr(routes, "EventRepository", lambda: storage["event_repo"])
    real_upload = upload_preview_data
    monkeypatch.setattr(routes, "upload_preview_data", lambda data, **kwargs: real_upload(data, **kwargs, **storage))
    path = tmp_path / "test.preview.json"
    path.write_text(json.dumps({"event": _base_event(), "participants": [], "instructors": [{"name": "Jane Sample"}]}))
    app = create_app()
    app.config["UPLOADS_DIR"] = str(tmp_path)
    client = app.test_client()
    response = client.get("/imports/preview/test.preview.json")
    assert b"Import instructors only" in response.data
    response = client.post("/imports/preview/test.preview.json", data={"instructors[0][organization]": "Edited academy", "upload_instructors_only": "1"})
    assert response.status_code == 302 and response.location.endswith("/events/EVT-001")
    person = next(iter(storage["instructor_repo"].records.values()))
    assert person.organization == "Edited academy"
    assert event.participants == ["P1"] and event.title == "Keep me"


def test_event_page_shows_instructor_roster(monkeypatch):
    import routes.events as routes
    from tests.test_event_detail_route import _make_detail
    detail = _make_detail()
    detail.instructors = [Instructor(name="Alex Teacher", iid="I1")]
    monkeypatch.setattr(routes, "event_detail_for_display", lambda *args, **kwargs: detail)
    response = create_app().test_client().get("/events/E123")
    assert response.status_code == 200
    assert b"Instructor roster" in response.data and b"Alex TEACHER" in response.data
    assert b"/instructors/I1" in response.data and b"Participant roster" in response.data
