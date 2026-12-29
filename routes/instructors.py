"""Authenticated instructor directory and teaching history."""

from flask import Blueprint, abort, render_template, request
from werkzeug.exceptions import HTTPException

from middleware.auth import login_required
from repositories.event_repository import EventRepository
from repositories.instructor_repository import InstructorRepository
from repositories.instructor_event_repository import InstructorEventRepository
from domain.models.instructor import INSTRUCTOR_FIELDS
from services.imports.instructors import INSTRUCTOR_LABELS, INSTRUCTOR_GROUPS


instructors_bp = Blueprint("instructors", __name__)


@instructors_bp.errorhandler(HTTPException)
def http_error(error):
    return error


@instructors_bp.get("/instructors")
@login_required
def show_instructors():
    search = request.args.get("search", "").strip()
    page = max(1, request.args.get("page", 1, type=int) or 1)
    per_page = 25
    instructors, total = InstructorRepository().list_page(search=search, page=page, per_page=per_page)
    return render_template("instructors.html", instructors=instructors, search=search, page=page,
                           pages=max(1, (total + per_page - 1) // per_page), total=total)


@instructors_bp.get("/instructors/<iid>")
@login_required
def instructor_detail(iid):
    instructor = InstructorRepository().find_by_iid(iid)
    if instructor is None:
        abort(404)
    events = EventRepository().find_by_instructor(iid)
    snapshot_events = [snapshot.event_id for snapshot in InstructorEventRepository().list_for_instructor(iid)]
    additional = [eid for eid in snapshot_events if eid not in {event.eid for event in events}]
    if additional:
        events += EventRepository().find_by_eids(additional)
    return render_template("instructor_detail.html", instructor=instructor, events=events,
                           profile_fields=INSTRUCTOR_FIELDS, field_labels=INSTRUCTOR_LABELS)


@instructors_bp.get("/instructors/<iid>/events/<eid>")
@login_required
def instructor_event_detail(iid, eid):
    instructor = InstructorRepository().find_by_iid(iid)
    event = EventRepository().find_by_eid(eid)
    if instructor is None or event is None:
        abort(404)
    snapshot = InstructorEventRepository().find(iid, eid)
    if snapshot is None and iid not in event.instructors:
        abort(404)
    return render_template("instructor_event_details.html", instructor=instructor, event=event,
                           snapshot=snapshot, groups=INSTRUCTOR_GROUPS[2:], field_labels=INSTRUCTOR_LABELS)
