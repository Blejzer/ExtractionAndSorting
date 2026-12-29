"""Country suggestions for instructor import review."""

from utils.country_resolver import _split_multi_country, resolve_country_flexible
from utils.names import participant_name_key
from utils.dates import date_to_iso


INSTRUCTOR_GROUPS = (
    ("Profile", ("name", "country", "gender", "dob", "pob", "birth_country", "citizenships", "email", "phone")),
    ("Affiliation", ("position", "organization", "unit", "rank", "intl_authority", "bio_short", "diet_restrictions")),
    ("Travel for this event", ("transportation", "transport_other", "traveling_from", "returning_to", "requires_visa_hr",
                               "travel_doc_type", "travel_doc_number", "travel_doc_issue_date", "travel_doc_expiry_date", "travel_doc_issued_by")),
    ("Banking for this event", ("bank_name", "iban", "iban_type", "swift")),
)
INSTRUCTOR_LABELS = {
    "country": "Representing country", "dob": "Date of birth", "pob": "Place of birth",
    "birth_country": "Country of birth", "citizenships": "Citizenship(s)", "intl_authority": "International authority",
    "bio_short": "Short biography", "diet_restrictions": "Dietary restrictions", "transport_other": "Transportation (other)",
    "requires_visa_hr": "Requires visa for Croatia", "travel_doc_type": "Travel document type",
    "travel_doc_number": "Travel document number", "travel_doc_issue_date": "Document issue date",
    "travel_doc_expiry_date": "Document expiry date", "travel_doc_issued_by": "Document issued by",
    "iban": "IBAN", "iban_type": "IBAN type", "swift": "SWIFT",
}


def preview_date(value):
    """Keep invalid nonempty dates available for correction in the preview."""
    return date_to_iso(value) or (str(value).strip() if value is not None else "")


def instructor_registration(online, transportation="", traveling_from=""):
    """Use the same online registration fields for profiles and event details."""
    from services.imports.lookup_builders import _cell_text
    values = {key: online.get(key, "") for key in (
        "gender", "pob", "birth_country", "citizenships", "diet_restrictions", "unit", "rank", "intl_authority", "bio_short",
        "transport_other", "returning_to", "travel_doc_number", "travel_doc_issued_by", "bank_name", "iban", "iban_type", "swift",
        "requires_visa_hr",
    )}
    for field in ("intl_authority", "requires_visa_hr"):
        values[field] = values[field] if values[field] not in (None, "") else None
    values.update(
        dob=preview_date(online.get("dob")),
        travel_doc_issue_date=preview_date(online.get("travel_doc_issue")),
        travel_doc_expiry_date=preview_date(online.get("travel_doc_expiry")),
        transportation=transportation or _cell_text(online.get("transportation_declared")),
        traveling_from=traveling_from or _cell_text(online.get("traveling_from_declared")),
    )
    raw_doc = _cell_text(online.get("travel_doc_type"))
    values["travel_doc_type"] = ("Passport" if raw_doc == "Passport" else "ID Card") if raw_doc else ""
    values["citizenships"] = [token for token in (online.get("citizenships") or [])
                               if token.casefold() not in {"world", "europe & eurasia"}]
    return values


def country_from_citizenships(values) -> str:
    """Suggest a country only when the recorded citizenships identify one."""
    countries = {}
    for token in _split_multi_country(values or []):
        if token.casefold() in {"none", "nan", "n/a", "unknown", "-", "world"}:
            continue
        resolved = resolve_country_flexible(token)
        key = resolved["cid"] if resolved else participant_name_key(token)
        countries[key] = resolved["country"] if resolved else token
    return next(iter(countries.values())) if len(countries) == 1 else ""
