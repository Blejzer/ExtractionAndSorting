"""Already imported events show attendance, not a new participant import."""

from copy import deepcopy
import json
from types import SimpleNamespace

import pytest

from app import create_app
from domain.models.event import Event
from domain.models.participant import Participant
from services.imports.attendance_review import review_existing_attendance
from services.upload_service import upload_preview_data
from tests.test_instructors import storage
from tests.test_upload_service import FakeParticipantRepo, _base_participant, _base_event


class StoredParticipants(FakeParticipantRepo):
    def find_by_pid(self, pid):
        return self.participants.get(pid)


def stored_person(repo, pid, **updates):
    person = Participant.model_validate(_base_participant(pid=pid, **updates))
    repo.participants[pid] = person
    return person


@pytest.mark.parametrize("source", ["event", "snapshots"])
def test_pid_is_loaded_when_attendance_is_stored_in_either_roster(source):
    repo = StoredParticipants()
    person = stored_person(repo, "P0001")
    record = _base_participant(pid=person.pid, dob=None, transportation="Invalid old travel value")
    original = deepcopy(record)
    event = Event(eid="E1", title="Stored", participants=[person.pid] if source == "event" else [])
    links = SimpleNamespace(find_participants=lambda eid: [person.pid] if source == "snapshots" else [])
    result = review_existing_attendance([record], event, repo, links)
    assert result["loaded"] == result["total"] == 1
    assert result["rows"][0]["status"] == "loaded"
    assert result["rows"][0]["pid"] == person.pid
    assert record == original


def test_missing_pid_is_matched_by_identity_for_read_only_attendance():
    repo = StoredParticipants()
    stored_person(repo, "P0001")
    event = Event(eid="E1", title="Stored", participants=["P0001"])
    result = review_existing_attendance([_base_participant()], event, repo, SimpleNamespace(find_participants=lambda eid: []))
    assert result["loaded"] == 1 and result["rows"][0]["pid"] == "P0001"


def test_unlinked_profiles_unmatched_files_and_conflicting_pid_are_distinguished():
    repo = StoredParticipants()
    stored_person(repo, "P0001")
    stored_person(repo, "P0002", name="Alex Other")
    event = Event(eid="E1", title="Stored", participants=["P0001", "P9999"])
    records = [
        _base_participant(pid="P0001"),
        _base_participant(pid="P0002", name="Alex Other"),
        _base_participant(pid="P9999", name="Unknown Person"),
        _base_participant(pid="P0001", name="Wrong Person"),
    ]
    result = review_existing_attendance(records, event, repo, SimpleNamespace(find_participants=lambda eid: []))
    assert result["loaded"] == 1 and result["total"] == 4
    assert [row["status"] for row in result["rows"]] == ["loaded", "existing", "unmatched", "conflict"]


@pytest.fixture
def existing_preview(tmp_path, monkeypatch, storage):
    import routes.imports as routes
    profiles = StoredParticipants()
    stored_person(profiles, "P0001")
    storage["participant_repo"] = profiles
    event = Event(eid="EVT-001", title="Stored event title", participants=["P0001"])
    storage["event_repo"].events[event.eid] = event
    monkeypatch.setattr(routes, "EventRepository", lambda: storage["event_repo"])
    monkeypatch.setattr(routes, "ParticipantRepository", lambda: profiles)
    links = SimpleNamespace(find_participants=lambda eid: ["P0001"] if eid == event.eid else [])
    monkeypatch.setattr(routes, "ParticipantEventRepository", lambda: links)
    monkeypatch.setattr(routes, "participant_errors", lambda *a, **k: pytest.fail("Stored participants must not be revalidated"))
    monkeypatch.setattr(routes, "annotate_participant_reviews", lambda *a, **k: pytest.fail("This is not a participant import"))
    monkeypatch.setattr(routes, "upload_preview_file", lambda *a, **k: pytest.fail("Existing event must not be uploaded again"))
    monkeypatch.setattr(routes, "upload_preview_data", lambda data, **kwargs: upload_preview_data(data, **kwargs, **storage))
    data = {
        "event": _base_event(),
        "participants": [_base_participant(pid="P0001", dob=None, transportation="Invalid old travel value")],
        "participant_events": [{"participant_id": "P0001", "event_id": event.eid, "iban": "EXISTING ACCOUNT"}],
        "instructors": [{"name": "Jane Instructor"}],
    }
    path = tmp_path / "existing.preview.json"
    path.write_text(json.dumps(data))
    app = create_app()
    app.config["UPLOADS_DIR"] = str(tmp_path)
    return SimpleNamespace(client=app.test_client(), path=path, data=data, event=event,
                           profiles=profiles, storage=storage, url="/imports/preview/existing.preview.json")


def test_preview_says_event_exists_and_all_participants_loaded(existing_preview):
    result = existing_preview.client.get(existing_preview.url)
    assert result.status_code == 200
    html = result.get_data(as_text=True)
    assert "Event EVT-001 already exists." in html
    assert "The participant from this file is already loaded." in html
    assert "Already loaded" in html and "P0001" in html and "Stored event title" in html
    assert "Import instructors only" in html
    assert "New participant" not in html and "Check transportation" not in html
    assert 'name="participants[' not in html and 'name="event[' not in html
    assert json.loads(existing_preview.path.read_text()) == existing_preview.data


@pytest.mark.parametrize("import_now", [False, True])
def test_saving_and_importing_preserve_event_participants_pids_and_snapshots(existing_preview, import_now):
    before_profile = existing_preview.profiles.find_by_pid("P0001").model_dump()
    result = existing_preview.client.post(existing_preview.url, data={
        "upload_instructors_only": "1" if import_now else "0", "upload_now": "0",
        "event[eid]": "WRONG", "event[title]": "Tampered title", "participants[0][name]": "Tampered person",
        "participants[0][iban]": "TAMPERED ACCOUNT", "instructors[0][organization]": "Edited academy",
    })
    assert result.status_code == 302
    saved = json.loads(existing_preview.path.read_text())
    assert saved["event"] == existing_preview.data["event"]
    assert saved["participants"] == existing_preview.data["participants"]
    assert saved["participant_events"] == existing_preview.data["participant_events"]
    assert saved["instructors"][0]["organization"] == "Edited academy"
    assert existing_preview.profiles.find_by_pid("P0001").model_dump() == before_profile
    assert existing_preview.event.title == "Stored event title" and existing_preview.event.participants == ["P0001"]
    assert not existing_preview.storage["participant_event_repo"].snapshots
    if import_now:
        assert result.location.endswith("/events/EVT-001")
        assert len(existing_preview.storage["instructor_repo"].records) == 1
    else:
        html = existing_preview.client.get(existing_preview.url).get_data(as_text=True)
        assert "Already loaded" in html and "New participant" not in html


def test_existing_event_rejects_full_upload_request(existing_preview):
    result = existing_preview.client.post(existing_preview.url, data={"upload_now": "1"}, follow_redirects=True)
    assert result.status_code == 200
    assert b'Use Import instructors only.' in result.data
    assert not existing_preview.storage["instructor_repo"].records


def test_partial_attendance_summary_does_not_claim_everyone_was_loaded(existing_preview):
    data = deepcopy(existing_preview.data)
    data["participants"].append(_base_participant(pid="P0002", name="Not Stored"))
    existing_preview.path.write_text(json.dumps(data))
    html = existing_preview.client.get(existing_preview.url).get_data(as_text=True)
    assert "1 of 2 participants from this file are already loaded." in html
    assert "Not matched to a stored participant" in html
    assert "All 2 participants" not in html and "New participant" not in html


def test_existing_event_without_instructors_still_shows_saved_attendance(existing_preview):
    data = deepcopy(existing_preview.data)
    data["instructors"] = []
    existing_preview.path.write_text(json.dumps(data))
    html = existing_preview.client.get(existing_preview.url).get_data(as_text=True)
    assert "Already loaded" in html and "No instructors were found to import." in html
    assert 'name="upload_instructors_only"' not in html and "New participant" not in html


def test_instructors_still_require_validation(existing_preview):
    data = deepcopy(existing_preview.data)
    data["instructors"][0]["transportation"] = "Invalid transport"
    existing_preview.path.write_text(json.dumps(data))
    html = existing_preview.client.get(existing_preview.url).get_data(as_text=True)
    assert "Correct the highlighted instructor fields" in html
    result = existing_preview.client.post(existing_preview.url, data={"upload_instructors_only": "1"}, follow_redirects=True)
    assert b'Instructor' in result.data and not existing_preview.storage["instructor_repo"].records
