# domain/models/event_participant.py (new)
from __future__ import annotations

from datetime import datetime, UTC
from enum import StrEnum
from typing import Optional

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator
from utils.document_dates import document_date_errors
from utils.dates import coerce_datetime


class Transport(StrEnum):
    pov = "Personal Vehicle (POV)"
    gov = "Government (Official) Vehicle (GOV)"
    air = "Air (Airplane)"
    other = "Other"

class Role(StrEnum):
    participant = "Participant"
    instructor = "Instructor"
    guest = "Guest"
    organizer = "Organizer"
    sponsor = "Sponsor"
    observer = "Observer"

class DocType(StrEnum):
    passport = "Passport"
    id_card = "ID Card"


class IbanType(StrEnum):
    eur = "EURO"
    usd = "USD"
    multi = "Multi-currency"

class EventAttendanceDetails(BaseModel):
    """Travel documents, transportation and reimbursement details for attendance."""
    model_config = ConfigDict(use_enum_values=True, str_strip_whitespace=True, str_max_length=5000)

    # per-event snapshot of mutable fields
    transportation: Transport
    transport_other: Optional[str] = None
    traveling_from: str = Field(min_length=1)
    returning_to: str = Field(min_length=1)

    # travel document used for this event
    travel_doc_type: DocType
    travel_doc_number: Optional[str] = None
    travel_doc_issue_date: Optional[datetime] = None
    travel_doc_expiry_date: Optional[datetime] = None
    travel_doc_issued_by: Optional[str] = None

    # banking used for this event’s reimbursements
    bank_name: Optional[str] = None
    iban: Optional[str] = None
    iban_type: Optional[IbanType] = None
    swift: Optional[str] = None

    @ staticmethod
    def _to_datetime_utc(value: object) -> Optional[datetime]:
        """Coerce date/str/Timestamp to timezone-aware datetime (UTC @ 00:00)."""
        if value is None:
            return None
        if isinstance(value, datetime):
            return value if value.tzinfo else value.replace(tzinfo=UTC)
        # pandas Timestamp
        try:
            import pandas as _pd  # local imports
            if isinstance(value, _pd.Timestamp):
                dt = value.to_pydatetime()
                return dt if dt.tzinfo else dt.replace(tzinfo=UTC)
        except Exception:
            pass
        # plain date
        if value.__class__.__name__ == "date":
            return datetime(value.year, value.month, value.day, tzinfo=UTC)
        # strings (several common formats)
        s = str(value).strip()
        for fmt in ("%Y-%m-%d", "%d.%m.%Y", "%m/%d/%Y"):
            try:
                return datetime.strptime(s, fmt).replace(tzinfo=UTC)
            except Exception:
                continue
        try:
            # ISO with or without time
            dt = datetime.fromisoformat(s)
            return dt if dt.tzinfo else dt.replace(tzinfo=UTC)
        except Exception:
            return None

    @model_validator(mode="before")
    def _normalize_and_coerce_dates(cls, data: dict[str, object]):
        if not isinstance(data, dict):
            return data
        errors = document_date_errors(data)
        if errors:
            raise ValueError(next(iter(errors.values())))
        value = data.get("travel_doc_type")
        if isinstance(value, DocType):
            data["travel_doc_type"] = (
                value if value == DocType.passport else DocType.id_card)

        # ⬇️ CRITICAL: coerce dates to datetime (UTC)
        for k in ("travel_doc_issue_date", "travel_doc_expiry_date"):
            if k in data:
                coerced = cls._to_datetime_utc(coerce_datetime(data.get(k)))
                data[k] = coerced
        return data

    @model_validator(mode="after")
    def _require_other_details(self):
        if self.transportation == Transport.other and not (self.transport_other and self.transport_other.strip()):
            raise ValueError("transport_other is required when transportation is 'Other'.")
        return self

    def to_mongo(self) -> dict:
        """Serialize an attendance snapshot for MongoDB.
        Pydantic already keeps datetime objects; drop None fields"""
        return self.model_dump(exclude_none=True, mode="python")

    @classmethod
    def from_mongo(cls, doc: dict | None) -> "EventAttendanceDetails | None":
        """Hydrate an attendance snapshot from a MongoDB document."""
        if not doc:
            return None
        try:
            return cls.model_validate(doc)
        except ValidationError:
            return None


class EventParticipant(EventAttendanceDetails):
    event_id: str = Field(min_length=1)
    participant_id: str = Field(min_length=1)
