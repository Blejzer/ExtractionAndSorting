"""Instructor-only normalization of country aliases and existing records."""

from copy import deepcopy
import html
import importlib.util
import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from app import create_app
from domain.models.event import Event
from domain.models.event_participant import EventParticipant
from domain.models.instructor import Instructor
from domain.models.instructor_event import InstructorEvent
from repositories.instructor_repository import InstructorRepository
from services.imports.instructors import country_from_citizenships, instructor_registration
from services.upload_service import upload_preview_data
from tests.test_instructor_country_review import InstructorCollection
from tests.test_instructor_events import SnapshotCollection
from tests.test_instructors import storage
from tests.test_upload_service import _base_event
from utils import country_resolver
from utils.instructor_countries import instructor_country_label, instructor_citizenship_labels, normalize_instructor_record


CROATIA = "Croatia, Europe & Eurasia"


@pytest.mark.parametrize("value", [
    "REPUBLIKA HRVATSKA", "REPUBLIC OF CROATIA", "Republika   Hrvatska", "Republic of Croatia",
    "Hrvatska", "Croatian", "HR", "HRV", "C054", CROATIA,
    "REPOBLIC OF CROATIA", "repoblic of croatia", "REPOBLIC OF HRVATSKA",
    "Country: HRV", "Country: CRO", "cro", "HRVATSKA REPUBLIKA", "CROATIAN REPUBLIC",
    "Country: hRvAtSkA", "Country: cRoAtIa", "Croation",
])
def test_instructor_aliases_use_countries_reference_label(value):
    assert instructor_country_label(value) == CROATIA
    model = Instructor(name="Jane Sample", country=value, birth_country=value, citizenships=[value])
    assert model.country == model.birth_country == CROATIA
    assert model.citizenships == [CROATIA]
    assert country_from_citizenships([value]) == CROATIA


@pytest.mark.parametrize("country,variants", [
    ("United States", ["US", "USA", "U.S.", "U.S.A.", "United States of America", "American"]),
    ("Montenegro", ["Montenegrin", "Crna Gora", "Republika Crna Gora", "Republic of Montenegro", "ME", "MNE"]),
    ("Bosnia and Herzegovina", ["Bosnia", "Bosnian", "Bosnia Herzegovina", "Bosna i Hercegovina", "BiH", "B&H", "BA",
                               "Republic of Bosnia and Herzegovina"]),
    ("Serbia", ["Serbian", "Srbija", "Republika Srbija", "Republic of Serbia", "RS", "SRB"]),
    ("Albania", ["Albanian", "Shqipëri", "Shqipëria", "Republika e Shqipërisë", "Republic of Albania", "AL", "ALB"]),
    ("Kosovo", ["Kosovar", "Kosovan", "Kosova", "Kosovë", "Republika e Kosovës", "Republika Kosovo", "Republic of Kosovo",
                "XK", "XKX", "RKS"]),
    ("North Macedonia", ["Macedonia", "Macedonian", "Makedonija", "Severna Makedonija", "Sjeverna Makedonija",
                         "Republika Severna Makedonija", "Republika Sjeverna Makedonija", "Republic of North Macedonia",
                         "MK", "MKD", "NMK"]),
])
def test_all_instructor_countries_normalize_profile_citizenship_and_issuer(monkeypatch, country, variants):
    # US is not in the default test reference table. Its label, like every
    # other country's, must be read from the table rather than invented.
    us_label = "United States, Western Hemisphere"
    monkeypatch.setattr(country_resolver, "COUNTRY_CACHE", country_resolver.get_country_cache() + [
        {"cid": "C233", "country": us_label, "_lower": us_label.lower(),
         "_normalized": country_resolver._normalize_ascii(us_label)}])
    label = us_label if country == "United States" else f"{country}, Europe & Eurasia"
    for raw in [country, label, *variants]:
        for value in (raw, raw.lower(), raw.upper()):
            model = Instructor(name="Jane Sample", country=value, birth_country=value, citizenships=[value, label])
            assert model.country == model.birth_country == label, value
            assert model.citizenships == [label], value
            assert country_from_citizenships([value, label]) == label, value
            snapshot = InstructorEvent(instructor_id="I1", event_id="E1", travel_doc_issued_by=value)
            assert snapshot.travel_doc_issued_by == label, value


def test_canonical_label_comes_from_reference_data_instead_of_hardcoded_region(monkeypatch):
    label = "Croatia, Reference Region"
    monkeypatch.setattr(country_resolver, "COUNTRY_CACHE", [{"cid": "C054", "country": label,
        "_lower": label.lower(), "_normalized": country_resolver._normalize_ascii(label)}])
    assert instructor_country_label("REPUBLIKA HRVATSKA") == label
    assert instructor_country_label("REPOBLIC OF CROATIA") == label
    assert instructor_country_label("Country: HRV") == label
    assert instructor_country_label("Country: CRO") == label


def test_aliases_also_match_a_reference_country_stored_under_its_abbreviation(monkeypatch):
    label = "USA, North America"
    monkeypatch.setattr(country_resolver, "COUNTRY_CACHE", [{"cid": "C233", "country": label,
        "_lower": label.lower(), "_normalized": country_resolver._normalize_ascii(label)}])
    assert instructor_country_label("USA") == label
    assert instructor_country_label("United States") == label


def test_country_and_citizenship_aliases_share_one_suggestion_and_keep_review_flag():
    source = {"country": "REPUBLIKA HRVATSKA", "birth_country": "REPUBLIC OF CROATIA",
              "citizenships": ["REPUBLIC OF CROATIA", CROATIA, "C054", "World"], "country_needs_review": True}
    original = deepcopy(source)
    normalized = normalize_instructor_record(source)
    assert normalized["country"] == normalized["birth_country"] == CROATIA
    assert normalized["citizenships"] == [CROATIA] and normalized["country_needs_review"] is True
    assert source == original
    assert country_from_citizenships(source["citizenships"]) == CROATIA
    assert country_from_citizenships(["REPUBLIKA HRVATSKA", "Serbia"]) == ""


def test_croatia_containment_does_not_collapse_multiple_citizenships():
    assert instructor_citizenship_labels(["REPOBLIC OF CROATIA / Serbia"]) == [CROATIA, "Serbia, Europe & Eurasia"]
    assert country_from_citizenships(["REPOBLIC OF CROATIA / Serbia"]) == ""


def test_exact_reference_country_takes_priority_over_croatia_containment(monkeypatch):
    label = "Micronesia, East Asia & Pacific"
    monkeypatch.setattr(country_resolver, "COUNTRY_CACHE", country_resolver.get_country_cache() + [
        {"cid": "C999", "country": label, "_lower": label.lower(), "_normalized": country_resolver._normalize_ascii(label)}])
    assert instructor_country_label("Micronesia") == label


@pytest.mark.parametrize("value", ["Ministry of the Interior, Republic of Croatia", "Croatian police, Zagreb", "Zagreb, Croatia"])
def test_free_text_issuer_and_locations_are_preserved(value):
    snapshot = InstructorEvent(instructor_id="I1", event_id="E1", travel_doc_issued_by=value, traveling_from=value)
    assert snapshot.travel_doc_issued_by == snapshot.traveling_from == value


@pytest.mark.parametrize("raw", ["REPUBLIC OF CROATIA", "REPOBLIC OF CROATIA"])
def test_country_only_document_issuer_and_registration_fields_are_normalized(raw):
    snapshot = InstructorEvent(instructor_id="I1", event_id="E1", travel_doc_issued_by=raw)
    assert snapshot.travel_doc_issued_by == CROATIA
    values = instructor_registration({"birth_country": "REPUBLIKA HRVATSKA", "citizenships": ["REPUBLIC OF CROATIA"],
                                      "travel_doc_issued_by": raw})
    assert values["birth_country"] == values["travel_doc_issued_by"] == CROATIA
    assert values["citizenships"] == [CROATIA]


def test_unknown_countries_remain_available_for_review():
    assert instructor_country_label("Freedonia") == "Freedonia"
    assert instructor_citizenship_labels(["Freedonia"]) == ["Freedonia"]


@pytest.mark.parametrize("raw", ["REPUBLIC OF CROATIA", "REPOBLIC OF CROATIA", "Country: CRO", "Country: HRV"])
def test_participant_normalization_and_document_issuers_are_unchanged(raw):
    before = country_resolver.resolve_country_flexible(raw)
    snapshot = EventParticipant(event_id="E1", participant_id="P1", transportation="Air (Airplane)",
                                traveling_from="Zagreb", returning_to="Zagreb", travel_doc_type="Passport",
                                travel_doc_issued_by=raw)
    assert instructor_country_label(raw) == CROATIA
    assert country_resolver.resolve_country_flexible(raw) == before
    assert snapshot.to_mongo()["travel_doc_issued_by"] == raw


@pytest.mark.parametrize("raw_country", ["REPUBLIKA HRVATSKA", "REPOBLIC OF CROATIA", "Country: HRV", "Country: CRO"])
def test_existing_country_alias_profile_keeps_id_and_event_links_on_reimport(storage, raw_country):
    repo = InstructorRepository()
    repo.collection = InstructorCollection()
    raw_doc = {"_id": "I-legacy", "iid": "I-legacy", "name": "Jane SAMPLE", "country": raw_country,
               "birth_country": "REPUBLIC OF CROATIA", "citizenships": ["REPUBLIKA HRVATSKA"], "country_needs_review": True}
    repo.collection.docs[raw_doc["_id"]] = deepcopy(raw_doc)
    storage["instructor_repo"] = repo
    event = Event(eid="E1", title="Existing", instructors=[raw_doc["iid"]], participants=["P1"])
    storage["event_repo"].events[event.eid] = event
    assert repo.find_by_iid("I-legacy").country == CROATIA
    assert repo.collection.docs["I-legacy"]["country"] == raw_doc["country"]  # Reads do not write.
    for _ in range(2):
        result = upload_preview_data({"event": {"eid": event.eid}, "instructors": [
            {"name": "Jane Sample", "country": "REPUBLIC OF CROATIA", "country_needs_review": True}
        ]}, existing_event_id=event.eid, instructors_only=True, **storage)
        assert result["instructors"][0].iid == "I-legacy"
    assert event.instructors == ["I-legacy"] and event.participants == ["P1"]
    assert len(repo.collection.docs) == len(storage["instructor_event_repo"].records) == 1
    saved = repo.collection.docs["I-legacy"]
    assert saved["country"] == saved["birth_country"] == CROATIA
    assert saved["country_needs_review"] is True


@pytest.mark.parametrize("canonical_exists", [False, True])
def test_duplicate_legacy_alias_matches_require_review_instead_of_silent_merge(canonical_exists):
    repo = InstructorRepository()
    repo.collection = InstructorCollection()
    for iid, country in (("I1", "REPUBLIKA HRVATSKA"), ("I2", "REPUBLIC OF CROATIA")):
        repo.collection.docs[iid] = {"_id": iid, "iid": iid, "name": "Jane SAMPLE", "country": country}
    if canonical_exists:
        canonical = Instructor(name="Jane Sample", country="Croatia").identified()
        repo.collection.docs[canonical.iid] = {"_id": canonical.iid, **canonical.model_dump()}
    with pytest.raises(ValueError, match="Multiple instructor profiles"):
        repo.save(Instructor(name="Jane Sample", country="Croatia"))
    assert len(repo.collection.docs) == (3 if canonical_exists else 2)


def test_country_search_includes_legacy_alias_values():
    repo = InstructorRepository()
    repo.collection = MagicMock()
    repo.collection.distinct.return_value = ["REPUBLIKA HRVATSKA", "REPUBLIC OF CROATIA", "Serbia"]
    repo.collection.count_documents.return_value = 0
    cursor = repo.collection.find.return_value.sort.return_value.skip.return_value.limit.return_value
    cursor.__iter__.return_value = iter([])
    repo.list_page(search="Croatia")
    clauses = repo.collection.find.call_args.args[0]["$or"]
    assert {"country": {"$in": ["REPUBLIKA HRVATSKA", "REPUBLIC OF CROATIA"]}} in clauses


def test_existing_preview_displays_and_saves_canonical_country_fields(tmp_path):
    data = {"event": _base_event(), "instructors": [{"name": "Jane Sample", "country": "REPOBLIC OF CROATIA",
        "birth_country": "Country: HRV", "citizenships": ["REPOBLIC OF CROATIA", "Country: CRO"],
        "travel_doc_issued_by": "REPOBLIC OF CROATIA", "country_needs_review": True}]}
    path = tmp_path / "countries.preview.json"
    path.write_text(json.dumps(data))
    app = create_app()
    app.config["UPLOADS_DIR"] = str(tmp_path)
    client = app.test_client()
    url = "/imports/preview/countries.preview.json"
    response = client.get(url)
    rendered = html.unescape(response.get_data(as_text=True))
    assert rendered.count('value="' + CROATIA + '"') >= 4
    assert all(raw not in rendered for raw in ("REPOBLIC OF CROATIA", "Country: HRV", "Country: CRO"))
    assert 'border-danger text-danger' in rendered
    assert json.loads(path.read_text()) == data
    client.post(url, data={"upload_now": "0", "instructors[0][country]": "Country: CRO"})
    saved = json.loads(path.read_text())["instructors"][0]
    assert saved["country"] == saved["birth_country"] == saved["travel_doc_issued_by"] == CROATIA
    assert saved["citizenships"] == [CROATIA] and saved["country_needs_review"] is True


def test_optional_migration_is_idempotent_and_never_touches_participant_collections():
    spec = importlib.util.spec_from_file_location("normalize_instructor_countries", Path("migrations/004_normalize_instructor_countries.py"))
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    profiles, snapshots = SnapshotCollection(), SnapshotCollection()
    profiles.docs["I1"] = {"_id": "I1", "iid": "I1", "country": "REPUBLIKA HRVATSKA", "country_needs_review": True}
    snapshots.docs["S1"] = {"_id": "S1", "instructor_id": "I1", "event_id": "E1",
                             "travel_doc_issued_by": "REPUBLIC OF CROATIA", "bank_name": "Keep this bank"}
    collections = {"instructors": profiles, "instructor_events": snapshots}
    class Database:
        def collection(self, name):
            assert name in collections, "Participant collections must not be touched"
            return collections[name]
    database = Database()
    assert migration.normalize(database) == {"instructors": 1, "instructor_events": 1}
    assert profiles.docs["I1"]["country"] == "REPUBLIKA HRVATSKA"
    assert migration.normalize(database, apply=True) == {"instructors": 1, "instructor_events": 1}
    assert profiles.docs["I1"] == {"_id": "I1", "iid": "I1", "country": CROATIA, "country_needs_review": True}
    assert snapshots.docs["S1"]["travel_doc_issued_by"] == CROATIA and snapshots.docs["S1"]["bank_name"] == "Keep this bank"
    assert migration.normalize(database, apply=True) == {"instructors": 0, "instructor_events": 0}
