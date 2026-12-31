"""Read-only attendance status when reviewing an already imported event."""

from services.imports.participant_review import ReviewMatchError, find_returning_participant
from utils.names import _to_app_display_name, participant_name_key


def review_existing_attendance(participants, event, participant_repo, participant_event_repo):
    roster_ids = set(event.participants or [])
    roster_ids.update(participant_event_repo.find_participants(event.eid))
    rows = []
    for source in participants:
        hint = source.get("pid") or (source.get("_review") or {}).get("pid")
        person = None
        conflict = False
        by_pid = getattr(participant_repo, "find_by_pid", None)
        if hint and callable(by_pid):
            person = by_pid(hint)
            if person:
                # These records will not be edited/imported. Match the stable
                # PID, name and country without revalidating travel or DOB.
                conflict = (
                    participant_name_key(_to_app_display_name(person.name))
                    != participant_name_key(_to_app_display_name(source.get("name", "")))
                    or person.representing_country != source.get("representing_country")
                )
        if person is None:
            try:
                person = find_returning_participant(source, participant_repo)
            except ReviewMatchError:
                conflict = True
        if conflict:
            status = "conflict"
        elif person is None:
            status = "unmatched"
        elif person.pid in roster_ids:
            status = "loaded"
        else:
            status = "existing"
        rows.append({"name": source.get("name", ""), "pid": person.pid if person else hint,
                     "profile_found": person is not None and not conflict, "status": status})
    return {"rows": rows, "total": len(rows), "loaded": sum(row["status"] == "loaded" for row in rows)}
