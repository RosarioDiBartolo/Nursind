"""Unresolved movement rows must remain visible in persisted quality reports."""

import json

import pytest

from core.events.extraction.service import process_many_text_rows

from core.pdf import group_words_into_lines

from tests.extract_events_manifest_fixtures import build_manifest_row


@pytest.mark.parametrize("duplicate", [False, True])
@pytest.mark.parametrize("inline", [False, True])
@pytest.mark.parametrize("stacked_offset", [0, -30])
def test_partial_movement_page_reports_error_and_retains_valid_event(
    tmp_path, inline, duplicate, stacked_offset
):

    row = build_manifest_row(
        tmp_path / "documents",
        employee="Test",
        employee_id="emp",
        file_id="file",
        file_name="movements.pdf",
        full_text="OROLOGIO PRESENZA ora verso",
    )

    path = tmp_path / "documents" / row["doc_json"]

    doc = json.loads(path.read_text(encoding="utf-8"))

    words = []

    for text, x, y, width in [
        ("01/01/2021", 10, 10, 50),
        ("08:00", 80, 10, 25),
        ("Entrata", 114 if inline else 80 + stacked_offset, 10 if inline else 20, 35),
        ("14:00", 80, 50, 25),
        ("Uscita", 114 if inline else 80 + stacked_offset, 50 if inline else 60, 30),
    ]:
        words.append(
            {
                "text": text,
                "x0": x,
                "x1": x + width,
                "y0": y,
                "y1": y + 10,
                "word_index": len(words),
            }
        )

    if duplicate:
        words.append({**words[2], "text": "Entratà", "word_index": len(words)})

    doc["layout"]["pages"] = [
        {
            "page_no": 1,
            "width": 600,
            "height": 800,
            "words": words,
            "lines": group_words_into_lines(words, page_index=1, y_tolerance=3),
        }
    ]

    path.write_text(json.dumps(doc), encoding="utf-8")

    result = process_many_text_rows(
        [row], input_dir=str(tmp_path / "documents"), output_dir=str(tmp_path / "events")
    )

    assert result["stats"]["events_extracted"] == 1

    assert result["stats"]["pages_error"] == 1

    assert result["status"] == "warning"

    assert result["issues"][0]["code"] == "error_unresolved_movements"

    assert result["issues"][0]["page_no"] == 1

    assert "data assente o ambigua" in result["issues"][0]["message"]

    assert result["issues"][0]["source_file_id"] == "file"


def test_stacked_direction_between_two_clocks_is_not_assigned():
    from types import SimpleNamespace
    from core.events.extraction.parsers.orologio_presenza import _page_rows

    words = [
        {"text": text, "x0": x, "x1": x + width, "y0": y, "y1": y + 10,
         "word_index": index}
        for index, (text, x, y, width) in enumerate([
            ("01/01/2021", 10, 10, 50),
            ("08:00", 80, 10, 25),
            ("09:00", 80, 20, 25),
            ("Entrata", 50, 30, 35),
        ])
    ]
    rows = tuple(_page_rows([SimpleNamespace(words=words)]))
    assert rows
    assert not any(row.events for row in rows)
    assert all(row.unresolved_reason for row in rows)
