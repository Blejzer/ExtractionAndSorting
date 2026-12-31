import pytest
from unittest.mock import Mock

from utils import translation
from utils.translation import translate


def test_translate_to_english():
    result = translate("Bonjour tout le monde", "en")
    assert "hello" in result.lower()


def test_translate_mismatched_source_raises():
    with pytest.raises(ValueError):
        translate("Bonjour tout le monde", "en", input_lang="es")


@pytest.mark.parametrize("source,segments,detected,expected", [
    ("Es instructora. Tiene experiencia.", [["She is an instructor. ", "Es instructora. "],
                                         ["She has experience.", "Tiene experiencia."]], "es",
     "She is an instructor. She has experience."),
    ("An experienced instructor.", [["An experienced instructor.", "An experienced instructor."]], "en",
     "An experienced instructor."),
])
def test_translation_auto_detects_and_keeps_all_segments(monkeypatch, source, segments, detected, expected):
    response = Mock()
    response.json.return_value = [segments, None, detected]
    request = Mock(return_value=response)
    monkeypatch.setattr(translation.requests, "get", request)
    assert translate(source, "en") == expected
    response.raise_for_status.assert_called_once()
    assert request.call_args.args == (translation.GOOGLE_TRANSLATE_URL,)
    assert request.call_args.kwargs["params"]["sl"] == "auto"
    assert request.call_args.kwargs["params"]["tl"] == "en"


def test_unavailable_translation_preserves_complete_original_bio(monkeypatch):
    def unavailable(*args, **kwargs):
        raise ConnectionError("Unavailable")

    monkeypatch.setattr(translation.requests, "get", unavailable)
    original = "Es instructora. Tiene muchos años de experiencia."
    assert translate(original, "en") == original

