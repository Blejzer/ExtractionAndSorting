"""Authenticated instructor directory and teaching history."""

from flask import Blueprint, abort, render_template, request
from werkzeug.exceptions import HTTPException

from middleware.auth import login_required
from repositories.event_repository import EventRepository
from repositories.instructor_repository import InstructorRepository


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
    return render_template("instructor_detail.html", instructor=instructor, events=events)
