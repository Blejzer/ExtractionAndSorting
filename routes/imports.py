# routes/imports.py
from __future__ import annotations

from json import JSONDecodeError, loads, load, dump
import os
from datetime import datetime, UTC
from typing import Any

from flask import Blueprint, current_app, request, render_template, flash, redirect, url_for
from werkzeug.utils import secure_filename

from middleware.auth import login_required
from services.import_service_v2 import (
    validate_excel_file_for_import,
    parse_for_commit,   # heavy parse happens only in /imports/proceed
)
from services.upload_service import UploadError, upload_preview_file, upload_preview_data
from domain.models.instructor import INSTRUCTOR_FIELDS
from domain.models.instructor_event import INSTRUCTOR_EVENT_FIELDS
from services.imports.instructors import INSTRUCTOR_GROUPS, INSTRUCTOR_LABELS
from repositories.event_repository import EventRepository
from repositories.participant_repository import ParticipantRepository
from repositories.participant_event_repository import ParticipantEventRepository
from services.imports.attendance_review import review_existing_attendance
from utils.instructor_countries import normalize_instructor_record
from services.imports.participant_review import annotate_participant_reviews, PROFILE_FIELDS, ReviewMatchError
from utils.document_dates import document_date_errors
from utils.transportation import transportation_errors
from domain.models.event_participant import Transport
from services.import_validation import event_errors, participant_errors, snapshot_errors, instructor_errors, EDITABLE_FIELDS, SNAPSHOT_FIELDS

imports_bp = Blueprint("imports", __name__, url_prefix="/imports")
ALLOWED_EXTENSIONS = {".xlsx", ".xls"}


def _allowed_file(filename: str) -> bool:
    _, ext = os.path.splitext(filename.lower())
    return ext in ALLOWED_EXTENSIONS


def _upload_dir() -> str:
    # Fallback to ./uploads if not configured
    d = current_app.config.get("UPLOADS_DIR", os.path.join(os.getcwd(), "uploads"))
    os.makedirs(d, exist_ok=True)
    return d


def _coerce_value(raw: str, original: Any) -> Any:
    """Convert ``raw`` form input back to the shape of ``original``."""

    text = raw.strip()

    if isinstance(original, list):
        if not text:
            return []
        try:
            parsed = loads(text)
        except JSONDecodeError:
            parsed = [item.strip() for item in text.split(",") if item.strip()]
        if isinstance(parsed, list):
            return parsed
        return [parsed]

    if isinstance(original, dict):
        if not text:
            return {}
        try:
            parsed = loads(text)
            if isinstance(parsed, dict):
                return parsed
        except JSONDecodeError:
            pass
        return text

    if isinstance(original, bool):
        lowered = text.lower()
        if lowered in {"true", "1", "yes", "on"}:
            return True
        if lowered in {"false", "0", "no", "off"}:
            return False
        return text or None

    if isinstance(original, (int, float)):
        if not text:
            return None
        try:
            parsed = loads(text)
            if isinstance(parsed, (int, float)):
                return parsed
        except JSONDecodeError:
            try:
                return type(original)(text)
            except (TypeError, ValueError):
                return text
        return text

    if text == "":
        return None

    return text


@imports_bp.get("/", strict_slashes=False)
@login_required
def upload_form():
    # Simple file chooser form
    return render_template("import_upload.html")


@imports_bp.post("/", strict_slashes=False)
@login_required
def upload_check():
    """
    FAST PATH: Upload + VALIDATE ONLY.
    - Saves the file to UPLOAD_FOLDER
    - Validates structure (A1/A2, ParticipantsLista, ParticipantsList, country tables)
    - If OK -> render confirmation page with hidden filename
    - If BAD -> render errors and delete the uploaded file
    """
    f = request.files.get("file")
    if not f or not f.filename:
        flash("No file selected.", "warning")
        return redirect(url_for("imports.upload_form"))

    if not _allowed_file(f.filename):
        flash("Unsupported file type. Please upload .xlsx or .xls.", "danger")
        return redirect(url_for("imports.upload_form"))

    upload_dir = _upload_dir()
    filename = secure_filename(f.filename)
    dest = os.path.join(upload_dir, filename)
    f.save(dest)

    ok, missing, _seen = validate_excel_file_for_import(dest)
    if ok:
        # Do NOT parse here—only confirm we can proceed.
        return render_template("import_check.html", status="ok", filename=filename)
    else:
        # Clean up invalid file
        try:
            os.remove(dest)
        except OSError:
            pass
        return render_template("import_check.html", status="bad", missing=missing)


@imports_bp.post("/proceed")
@login_required
def proceed_parse():
    """
    HEAVY PATH: Perform full parse now (no DB writes yet).
    - Reads the previously uploaded file by name
    - Runs parse_for_commit
    - Stores a small preview JSON (optional) and flashes a summary
    """
    filename = request.form.get("filename", "")
    if not filename:
        flash("Missing filename; please re-upload.", "warning")
        return redirect(url_for("imports.upload_form"))

    upload_dir = _upload_dir()
    path = os.path.join(upload_dir, secure_filename(filename))
    if not os.path.exists(path):
        flash("Uploaded file not found; please re-upload.", "danger")
        return redirect(url_for("imports.upload_form"))

    try:
        payload = parse_for_commit(path)

        # Optional: write a compact preview JSON next to the upload
        preview_name = f"{os.path.splitext(filename)[0]}.preview.json"
        preview_path = os.path.join(upload_dir, preview_name)
        preview_bundle = payload.get("preview", {})
        if preview_bundle:
            event_clean = preview_bundle.get("event", {})
            participants = preview_bundle.get("participants", [])
            participant_events_preview = preview_bundle.get("participant_events", [])
        else:
            event_raw = payload.get("event", {})
            event_clean = {
                k: v.isoformat() if isinstance(v, datetime) else v
                for k, v in event_raw.items()
            }
            participants_raw = payload.get("attendees", [])
            participants = [
                {
                    k: v.isoformat() if isinstance(v, datetime) else v
                    for k, v in attendee.items()
                }
                for attendee in participants_raw
            ]
            participant_events_preview = []

        with open(preview_path, "w", encoding="utf-8") as fh:
            dump(
                {
                    "event": event_clean,
                    "participants": participants,
                    "participant_events": participant_events_preview,
                    "instructors": preview_bundle.get("instructors", []),
                    "participants_count": len(participants),
                    "participant_events_count": len(participant_events_preview),
                    "generated_at": datetime.now(UTC).isoformat() + "Z",
                },
                fh,
                ensure_ascii=False,
                indent=2,
            )

        event_raw = payload.get("event", {})
        eid = event_raw.get("eid") or event_clean.get("eid") or "UNKNOWN"
        count = len(participants)
        flash(
            f"Parsed event {eid} with {count} attendees. Preview saved as {preview_name}.",
            "success",
        )

        return redirect(url_for("imports.preview", preview_name=preview_name))

    except Exception as e:
        current_app.logger.exception("Import parse failed")
        flash(f"Parse failed: {e}", "danger")
        return redirect(url_for("imports.upload_form"))


@imports_bp.post("/discard")
@login_required
def discard_file():
    """
    Delete the uploaded file if the user cancels.
    """
    filename = request.form.get("filename", "")
    if not filename:
        flash("No file to discard.", "warning")
        return redirect(url_for("imports.upload_form"))

    upload_dir = _upload_dir()
    path = os.path.join(upload_dir, secure_filename(filename))
    try:
        os.remove(path)
        flash("File discarded.", "info")
    except OSError:
        flash("Could not remove file (it may have been removed already).", "warning")

    return redirect(url_for("imports.upload_form"))


@imports_bp.route("/preview/<preview_name>", methods=["GET", "POST"])
@login_required
def preview(preview_name: str):
    """Display event and participants from the generated preview JSON."""
    upload_dir = _upload_dir()
    safe_name = secure_filename(preview_name)
    path = os.path.join(upload_dir, safe_name)
    if not os.path.exists(path):
        flash("Preview file not found; please re-upload.", "danger")
        return redirect(url_for("imports.upload_form"))

    with open(path, "r", encoding="utf-8") as fh:
        data = load(fh)

    event = data.get("event", {})
    participants = data.get("participants", [])
    participant_events = data.get("participant_events", [])
    instructors = [normalize_instructor_record(record) for record in data.get("instructors", [])]
    for instructor in instructors:
        instructor["_field_errors"] = instructor_errors(instructor)
    existing_event = EventRepository().find_by_eid(event.get("eid", ""))
    existing_event_mode = existing_event is not None
    attendance_review = None
    try:
        if existing_event_mode:
            attendance_review = review_existing_attendance(
                participants, existing_event, ParticipantRepository(), ParticipantEventRepository()
            )
        else:
            participants = annotate_participant_reviews(participants, ParticipantRepository())
    except ReviewMatchError as exc:
        flash(str(exc), "warning")
        return redirect(url_for("imports.upload_form"))
    for participant in ([] if existing_event_mode else participants):
        participant["_date_errors"] = document_date_errors(participant)
        participant["_transport_errors"] = transportation_errors(participant)
        snapshots = [s for s in participant_events if s.get("participant_id") == participant.get("pid")]
        snapshot = snapshots[0] if snapshots else participant
        participant["_field_errors"] = {
            **participant_errors(participant, allow_missing_dob=bool(participant.get("_review"))),
            **(snapshot_errors(snapshot) if snapshots or any(key in participant for key in SNAPSHOT_FIELDS) else {}),
        }

    if request.method == "POST":
        form = request.form
        # Instructor-only previews retain the original PID, event and snapshot
        # payloads, including when an old browser posts participant form fields.
        updated_event = event
        updated_participants = participants
        if not existing_event_mode:
            updated_event = {}
            for key, value in event.items():
                field_name = f"event[{key}]"
                if field_name in form:
                    updated_event[key] = _coerce_value(form[field_name], value)
                else:
                    updated_event[key] = value

            updated_participants = []
            for idx, participant in enumerate(participants):
                updated_participant = {}
                for key, value in participant.items():
                    if key.startswith("_") or key == "pid":
                        continue
                    field_name = f"participants[{idx}][{key}]"
                    if field_name in form:
                        updated_participant[key] = _coerce_value(form[field_name], value)
                    else:
                        updated_participant[key] = value
                for key in EDITABLE_FIELDS:
                    field_name = f"participants[{idx}][{key}]"
                    if key not in updated_participant and field_name in form and form[field_name].strip():
                        updated_participant[key] = _coerce_value(form[field_name], None)
                if participant.get("_review"):
                    review = dict(participant["_review"])
                    review["accepted_fields"] = [
                        key for key in PROFILE_FIELDS
                        if form.get(f"accept[{idx}][{key}]") == "1"
                    ]
                    updated_participant["_review"] = review
                    updated_participant["pid"] = review["pid"]
                updated_participants.append(updated_participant)
                # Keep separate snapshots in sync for new-event imports.
                for snapshot in participant_events:
                    if snapshot.get("participant_id") == participant.get("pid"):
                        for field in SNAPSHOT_FIELDS:
                            if f"participants[{idx}][{field}]" in form:
                                snapshot[field] = updated_participant.get(field)

        data["event"] = updated_event
        data["instructors"] = []
        for idx, instructor in enumerate(instructors):
            updated_instructor = {
                field: _coerce_value(form[f"instructors[{idx}][{field}]"], instructor.get(field))
                if f"instructors[{idx}][{field}]" in form else instructor.get(field)
                for field in (*INSTRUCTOR_FIELDS, *INSTRUCTOR_EVENT_FIELDS)
            }
            citizenships_field = f"instructors[{idx}][citizenships]"
            if citizenships_field in form:
                updated_instructor["citizenships"] = [value.strip() for value in form[citizenships_field].split(";") if value.strip()]
            updated_instructor["country_needs_review"] = (
                bool(instructor.get("country_needs_review"))
                and form.get(f"instructors[{idx}][country_reviewed]") != "1"
            )
            data["instructors"].append(normalize_instructor_record(updated_instructor))
        data["participants"] = updated_participants
        data["participants_count"] = len(updated_participants)
        data["participant_events"] = participant_events
        data["participant_events_count"] = len(participant_events)
        data["generated_at"] = datetime.now(UTC).isoformat() + "Z"

        with open(path, "w", encoding="utf-8") as fh:
            dump(data, fh, ensure_ascii=False, indent=2)

        flash("Preview updated.", "success")

        upload_now = form.get("upload_now")
        instructors_only = form.get("upload_instructors_only") == "1"
        if instructors_only or (upload_now and upload_now != "0"):
            try:
                if instructors_only:
                    if existing_event is None:
                        raise UploadError("The event must already exist to import instructors only.")
                    result = upload_preview_data(data, existing_event_id=existing_event.eid, instructors_only=True)
                else:
                    if existing_event_mode:
                        raise UploadError("Event already exists. Use Import instructors only.")
                    result = upload_preview_file(path)
            except UploadError as exc:
                flash(str(exc), "danger")
            except Exception as exc:  # pragma: no cover - unexpected failure
                current_app.logger.exception("Import upload failed")
                flash(f"Upload failed: {exc}", "danger")
            else:
                flash(
                    f"Instructors added to event {result['event'].eid}." if instructors_only else f"Event {result['event'].eid} uploaded successfully.",
                    "success",
                )
                return redirect(url_for("events.event_detail", eid=result['event'].eid) if instructors_only else url_for("events.show_events"))
        return redirect(url_for("imports.preview", preview_name=preview_name))

    return render_template(
        "import_preview.html",
        event=event,
        participants=participants,
        participant_events=participant_events,
        instructors=instructors,
        instructor_fields=INSTRUCTOR_FIELDS,
        instructor_groups=INSTRUCTOR_GROUPS,
        instructor_labels=INSTRUCTOR_LABELS,
        instructor_existing_event=existing_event,
        existing_event_mode=existing_event_mode,
        attendance_review=attendance_review,
        preview_name=preview_name,
        profile_fields=PROFILE_FIELDS,
        transport_choices=[transport.value for transport in Transport],
        event_errors={} if existing_event_mode else event_errors(event),
    )
