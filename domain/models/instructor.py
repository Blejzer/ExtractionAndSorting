"""Instructor profiles are independent of participant attendance."""

from uuid import NAMESPACE_URL, uuid5
from datetime import datetime

from pydantic import BaseModel, EmailStr, Field, TypeAdapter, field_validator

from utils.names import normalize_name, participant_name_key
from utils.dates import normalize_dob
from utils.normalize_phones import normalize_phone
from utils.instructor_countries import instructor_country_label, instructor_citizenship_labels


INSTRUCTOR_TEXT_FIELDS = ("name", "country", "position", "organization", "email", "phone",
                          "gender", "pob", "birth_country", "diet_restrictions", "unit", "rank", "bio_short")
INSTRUCTOR_FIELDS = INSTRUCTOR_TEXT_FIELDS + ("dob", "citizenships", "intl_authority")


class Instructor(BaseModel):
    iid: str = ""
    name: str
    country: str = ""
    position: str = ""
    organization: str = ""
    email: str = ""
    phone: str = ""
    gender: str = ""
    dob: datetime | None = None
    pob: str = ""
    birth_country: str = ""
    citizenships: list[str] = Field(default_factory=list)
    diet_restrictions: str = ""
    unit: str = ""
    rank: str = ""
    intl_authority: bool | None = None
    bio_short: str = ""
    country_needs_review: bool = False

    @field_validator(*INSTRUCTOR_TEXT_FIELDS, mode="before")
    @classmethod
    def clean_text(cls, value):
        return " ".join(str(value or "").split())

    @field_validator("country", "birth_country")
    @classmethod
    def country_label(cls, value):
        return instructor_country_label(value)

    @field_validator("dob", mode="before")
    @classmethod
    def clean_dob(cls, value):
        result = normalize_dob(value, strict=True)
        if result and result.date() > datetime.now().date():
            raise ValueError("Date of birth must not be in the future.")
        return result

    @field_validator("citizenships", mode="before")
    @classmethod
    def clean_citizenships(cls, value):
        return instructor_citizenship_labels(value)

    @field_validator("email")
    @classmethod
    def clean_email(cls, value):
        return str(TypeAdapter(EmailStr).validate_python(value)).lower() if value else ""

    @field_validator("phone")
    @classmethod
    def clean_phone(cls, value):
        if value and not normalize_phone(value):
            raise ValueError("Invalid phone number format.")
        return normalize_phone(value) or ""

    @field_validator("gender")
    @classmethod
    def clean_gender(cls, value):
        if value and value not in {"Male", "Female"}:
            raise ValueError("Choose Male or Female.")
        return value

    @field_validator("name")
    @classmethod
    def require_name(cls, value):
        if not value:
            raise ValueError("Instructor name is required.")
        return normalize_name(value)

    def identified(self):
        # Keep capitalization/spacing variants together, preserving accents.
        # Country is optional; never infer it from the instructor's birthplace.
        identity = repr((participant_name_key(self.name), participant_name_key(self.country)))
        return self.model_copy(update={"iid": "I" + uuid5(NAMESPACE_URL, "pfe:instructor:" + identity).hex})
