"""Country suggestions for instructor import review."""

from utils.country_resolver import _split_multi_country, resolve_country_flexible
from utils.names import participant_name_key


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
