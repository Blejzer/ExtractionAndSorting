"""Instructor profiles are independent of participant attendance."""

from uuid import NAMESPACE_URL, uuid5

from pydantic import BaseModel, field_validator

from utils.names import normalize_name, participant_name_key


INSTRUCTOR_FIELDS = ("name", "country", "position", "organization", "email", "phone")


class Instructor(BaseModel):
    iid: str = ""
    name: str
    country: str = ""
    position: str = ""
    organization: str = ""
    email: str = ""
    phone: str = ""
    country_needs_review: bool = False

    @field_validator(*INSTRUCTOR_FIELDS, mode="before")
    @classmethod
    def clean_text(cls, value):
        return " ".join(str(value or "").split())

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
