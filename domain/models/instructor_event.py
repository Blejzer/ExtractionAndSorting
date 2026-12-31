"""Event-specific instructor registration details."""

from pydantic import Field, model_validator, field_validator

from domain.models.event_participant import EventAttendanceDetails, Transport, DocType
from utils.instructor_countries import instructor_country_label


class InstructorEvent(EventAttendanceDetails):
    event_id: str = Field(min_length=1)
    instructor_id: str = Field(min_length=1)
    # Legacy instructor imports may contain only the attendance link. Supplied
    # values follow the same validation as participant event details.
    transportation: Transport | None = None
    traveling_from: str | None = Field(default=None, min_length=1)
    returning_to: str | None = Field(default=None, min_length=1)
    travel_doc_type: DocType | None = None
    requires_visa_hr: bool | None = None

    @model_validator(mode="before")
    @classmethod
    def empty_fields(cls, data):
        if isinstance(data, dict):
            return {key: None if value == "" and key not in {"event_id", "instructor_id"} else value
                    for key, value in data.items()}
        return data

    @field_validator("travel_doc_issued_by")
    @classmethod
    def issuer_country(cls, value):
        return instructor_country_label(value, strict=True) if value else value


INSTRUCTOR_EVENT_FIELDS = tuple(key for key in InstructorEvent.model_fields if key not in {"event_id", "instructor_id"})
