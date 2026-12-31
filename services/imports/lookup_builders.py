"""Lookup builders for imports service."""

from __future__ import annotations

import re
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, Optional

import pandas as pd

from domain.models.event_participant import DocType
from services.imports.normalize import normalize_text
from utils.names import _name_key, _name_key_from_raw, _to_app_display_name
from utils.normalize_phones import normalize_phone
from utils.participants import _normalize_gender
from utils.translation import translate

DOC_TYPE_CACHE: dict[str, str] = {}
_DOC_TYPE_SEEN: set[str] = set()

TRANSLATED_FIELDS = ("travel_doc_issued_by", "organization", "unit", "rank", "bio_short")
TRANSLATION_WORKERS = 5


def _cell_text(value: object) -> str:
    """Keep empty Excel cells empty instead of importing 'None' or 'nan'."""
    if value is None or pd.isna(value):
        return ""
    return normalize_text(str(value))


def _translate_record_fields(records: list[dict], fields: tuple[str, ...]) -> None:
    """Translate distinct nonempty values concurrently for one import only."""
    texts = dict.fromkeys(
        record.get(field, "")
        for record in records
        for field in fields
        if record.get(field)
    )
    if not texts:
        return
    with ThreadPoolExecutor(max_workers=TRANSLATION_WORKERS) as executor:
        translations = dict(zip(texts, executor.map(lambda text: translate(text, "en"), texts)))
    # Snapshot the results before mutating aliased lookup entries.
    updates = [
        (record, {field: translations[record[field]] for field in fields if record.get(field)})
        for record in records
    ]
    for record, values in updates:
        record.update(values)


def translate_participant_records(records: list[dict]) -> None:
    """Translate the existing participant fields to English."""
    _translate_record_fields(records, TRANSLATED_FIELDS)


def translate_instructor_biographies(records: list[dict]) -> None:
    """Translate instructor bios using the existing auto-detecting service."""
    _translate_record_fields(records, ("bio_short",))


def collect_doc_type(value: object) -> str:
    """Collect raw travel document values without normalizing yet."""
    if not value:
        return ""

    raw = str(value).strip()
    if raw:
        _DOC_TYPE_SEEN.add(raw)
    return raw


def finalize_doc_type_cache() -> None:
    """Normalize all collected document types exactly once."""
    for raw in _DOC_TYPE_SEEN:
        # Registration offers exactly Passport or Other.
        if raw == "Passport":
            normalized = str(DocType.passport.value)
        else:
            normalized = str(DocType.id_card.value)

        DOC_TYPE_CACHE[raw] = normalized


def build_lookup_participantslista(df_positions: pd.DataFrame) -> Dict[str, Dict[str, str]]:
    """
    Build lookup from the 'ParticipantsLista' sheet.

    Key:
        'LAST|First Middle'
    Value:
        {
            "position": ...,
            "phone": ...,
            "email": ...
        }
    """
    name_col = next((c for c in df_positions.columns if "name (" in c.lower()), None)
    pos_col = next((c for c in df_positions.columns if "position" in c.lower()), None)
    phone_col = next((c for c in df_positions.columns if "phone" in c.lower()), None)
    email_col = next((c for c in df_positions.columns if "email" in c.lower()), None)
    country_col = next((c for c in df_positions.columns if c.strip().casefold() == "country"), None)

    look: Dict[str, Dict[str, str]] = {}
    if not name_col:
        return look

    for _, row in df_positions.iterrows():
        raw = _cell_text(row.get(name_col))
        key = _name_key_from_raw(raw)
        if not key:
            continue
        phone_value = normalize_phone(row.get(phone_col, "")) if phone_col else None
        look[key] = {
            "position": _cell_text(row.get(pos_col)) if pos_col else "",
            "phone": phone_value or "",
            "email": _cell_text(row.get(email_col)) if email_col else "",
            "country": _cell_text(row.get(country_col)) if country_col else "",
        }
    return look


def build_lookup_main_online(df_online: pd.DataFrame, *, translate_fields: bool = True) -> Dict[str, Dict[str, object]]:
    """
    Build lookup from the 'MAIN ONLINE → ParticipantsList' table.

    Key:
        'LAST|First Middle'  (plus fallback 'LAST|First')
    Value:
        normalized field dictionary with translated and enriched values.
    """
    cols = {c.lower().strip(): c for c in df_online.columns}

    def col(label: str) -> Optional[str]:
        return cols.get(label.lower())

    look: Dict[str, Dict[str, object]] = {}
    for _, row in df_online.iterrows():
        first = _cell_text(row.get(col("Name")))
        middle = _cell_text(row.get(col("Middle name")))
        last = _cell_text(row.get(col("Last name")))

        if not first and not last:
            continue

        first_middle = " ".join(part for part in [first, middle] if part).strip()
        key = _name_key(last, first_middle)
        keys = [key]
        if middle and first:
            keys.append(_name_key(last, first))  # Fallback

        # --- Gender normalization ---
        gender_col = col("Gender")
        gender_raw = (str(row.get(gender_col, "")) if gender_col else "").strip()
        normalized_gender = _normalize_gender(gender_raw)
        gender = normalized_gender.value if normalized_gender else gender_raw

        # --- Birth country translation ---
        birth_country_raw = re.sub(
            r",\s*world$",
            "",
            _cell_text(row.get(col("Country of Birth"))),
            flags=re.IGNORECASE,
        )

        # --- Travel document type ---
        travel_doc_type_col = col("Traveling document type")

        travel_doc_type_raw = collect_doc_type(
            row.get(travel_doc_type_col, "") if travel_doc_type_col else ""
        )
        # --- Transport and banking fields ---
        transportation_col = col("Transportation")
        transport_other_col = col("Transportation (Other)")
        iban_type_col = col("IBAN Type")

        transportation_value = _cell_text(row.get(transportation_col)) if transportation_col else ""
        transport_other_value = _cell_text(row.get(transport_other_col)) if transport_other_col else ""
        iban_type_value = _cell_text(row.get(iban_type_col)) if iban_type_col else ""

        # --- Compose normalized entry ---
        phone_col = col("Phone number")
        phone_raw = row.get(phone_col, "") if phone_col else ""
        phone_list_value = normalize_phone(phone_raw) or ""

        entry = {
            "name": _to_app_display_name(" ".join([first, middle, last]).strip()),
            "country": _cell_text(row.get(col("Country"))),
            "position_online": _cell_text(row.get(col("Position"))),
            "gender": gender,
            "dob": row.get(col("Date of Birth (DOB)")),
            "pob": _cell_text(row.get(col("Place Of Birth (POB)"))),
            "birth_country": birth_country_raw,
            "citizenships": [
                normalize_text(x)
                for x in re.split(r"[;,]", _cell_text(row.get(col("Citizenship(s)"))))
                if normalize_text(x)
            ],
            "email_list": _cell_text(row.get(col("Email address"))),
            "phone_list": phone_list_value,
            "travel_doc_type": travel_doc_type_raw,
            "travel_doc_number": _cell_text(row.get(col("Traveling document number"))),
            "travel_doc_issue": row.get(col("Traveling document issuance date")),
            "travel_doc_expiry": row.get(col("Traveling document expiration date")),
            "travel_doc_issued_by": _cell_text(row.get(col("Traveling document issued by"))),
            "requires_visa_hr": _cell_text(row.get(col("Do you require Visa to travel to Croatia"))),
            "transportation_declared": transportation_value.strip(),
            "transport_other": transport_other_value.strip(),
            "traveling_from_declared": _cell_text(row.get(col("Traveling from"))),
            "returning_to": _cell_text(row.get(col("Returning to"))),
            "diet_restrictions": _cell_text(row.get(col("Diet restrictions"))),
            "organization": _cell_text(row.get(col("Organization"))),
            "unit": _cell_text(row.get(col("Unit"))),
            "rank": _cell_text(row.get(col("Rank"))),
            "intl_authority": _cell_text(row.get(col("Authority"))),
            "bio_short": _cell_text(row.get(col("Short professional biography"))),
            "bank_name": _cell_text(row.get(col("Bank name"))),
            "iban": _cell_text(row.get(col("IBAN"))),
            "iban_type": iban_type_value.strip(),
            "swift": _cell_text(row.get(col("SWIFT"))),
        }

        for nk in keys:
            if not nk:
                continue
            if nk not in look:
                look[nk] = entry

    if translate_fields:
        translate_participant_records(list(look.values()))
    return look
