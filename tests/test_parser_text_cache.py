"""Caching pure OCR text recognition cannot change the parser's answers."""
import pytest

from core.parsing import normalize_text, parse_day_header


@pytest.mark.parametrize("line", [
    "  LUNEDÌ  12  ", "05 LU 08:15 14:30", "1 2 m a 08:30", "2200me|E08:00",
    "07martedì|", "31 DO", "33 LU", "Timbro di stampa 12:45", "",
])
def test_cached_text_helpers_match_uncached(line):
    for helper in (normalize_text, parse_day_header):
        helper.cache_clear()
        expected = helper.__wrapped__(line)
        helper.cache_clear()
        assert helper(line) == expected
        assert helper(line) == expected
        assert helper.cache_info().hits == 1


def test_text_helper_caches_are_bounded():
    for helper in (normalize_text, parse_day_header):
        helper.cache_clear()
        for i in range(4200):
            helper(f"synthetic {i}")
        assert helper.cache_info().currsize <= 4096
        helper.cache_clear()

