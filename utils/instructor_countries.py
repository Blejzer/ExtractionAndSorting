"""Country labels for instructors; participant normalization is unchanged."""

import re
import unicodedata

from utils.country_resolver import get_country_cache, resolve_country_flexible, _split_multi_country


def _key(value):
    text = unicodedata.normalize("NFKD", str(value or ""))
    return re.sub(r"[^a-z0-9]", "", text.casefold())


# These aliases are instructor-specific. Display labels and IDs still come
# from the countries reference collection, including its regional suffixes.
_ALIASES = {
    _key(alias): country
    for country, aliases in {
        "Croatia": ("Republika Hrvatska", "Republic of Croatia", "Repoblic of Croatia", "Hrvatska", "Croatian", "HR", "HRV", "RH"),
        "United States": ("USA", "US", "American", "United States of America"),
        "Montenegro": ("Montenegrin", "Crna Gora", "Republika Crna Gora", "ME", "MNE"),
        "Bosnia and Herzegovina": ("Bosnia", "Bosnian", "Bosnia Herzegovina", "Bosna i Hercegovina", "BiH", "BH", "BA"),
        "Serbia": ("Serbian", "Srbija", "Republika Srbija", "RS", "SRB"),
        "Albania": ("Albanian", "Shqipëri", "Shqipëria", "Republika e Shqipërisë", "AL", "ALB"),
        "Kosovo": ("Kosovar", "Kosovan", "Kosova", "Kosovë", "Republika e Kosovës", "Republika Kosovo", "XK", "XKX", "RKS"),
        "North Macedonia": ("Macedonia", "Macedonian", "Makedonija", "Severna Makedonija", "Sjeverna Makedonija",
                            "Republika Severna Makedonija", "Republika Sjeverna Makedonija", "MK", "MKD", "NMK"),
    }.items()
    for alias in aliases
}


def _resolve(value, *, strict=False):
    text = " ".join(str(value or "").split())
    if not text:
        return None
    token = _ALIASES.get(_key(text))
    if token:
        resolved = resolve_country_flexible(token)
        if resolved:
            return resolved
    token = re.sub(r"^(?:republic\s+of|republika)\s+", "", text, flags=re.IGNORECASE)
    token = _ALIASES.get(_key(token), token)
    target = _key(token)
    for country in get_country_cache():
        bare = _key(country["country"].split(",", 1)[0])
        if target in {_key(country["cid"]), _key(country["country"]), bare, _key(_ALIASES.get(bare, bare))}:
            return {"cid": country["cid"], "country": country["country"]}
    # Country answers can include misspelled formal names or extra text.
    # Apply the requested HRV/CRO containment rule after exact reference
    # matches, and only to country fields (not free-text issuing agencies).
    if not strict and any(fragment in _key(text) for fragment in ("hrv", "cro")):
        return _resolve("Croatia", strict=True)
    # Formal prefixes may be removed for an exact reference-table match, but
    # must not turn an ambiguous name into a fuzzy match for another country.
    return None if strict else resolve_country_flexible(text)


def instructor_country_label(value, *, strict=False):
    text = " ".join(str(value or "").split())
    resolved = _resolve(text, strict=strict)
    return resolved["country"] if resolved else text


def instructor_citizenship_labels(values):
    if isinstance(values, str):
        values = [values]
    region_keys = {_key(part) for country in get_country_cache() for part in country["country"].split(",")[1:]}
    region_keys.update({_key("World"), _key("Europe & Eurasia")})
    labels = {}
    for raw in values or []:
        # Preserve a complete canonical display label as one country before
        # splitting a multi-citizenship answer.
        resolved = _resolve(raw, strict=True)
        tokens = [resolved["country"]] if resolved else _split_multi_country(raw)
        for token in tokens:
            if _key(token) in region_keys or token.casefold() in {"none", "nan", "n/a", "unknown", "-"}:
                continue
            label = instructor_country_label(token)
            if label:
                labels[_key(label)] = label
    return list(labels.values())


def normalize_instructor_record(record):
    result = dict(record)
    for field in ("country", "birth_country"):
        if field in result:
            result[field] = instructor_country_label(result[field])
    if "citizenships" in result:
        result["citizenships"] = instructor_citizenship_labels(result["citizenships"])
    if result.get("travel_doc_issued_by"):
        # Issuing agencies and city/office names are free text, not countries.
        result["travel_doc_issued_by"] = instructor_country_label(result["travel_doc_issued_by"], strict=True)
    return result
