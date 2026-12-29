"""Regression through the ordinary parser on unchanged monthly layouts."""
from copy import deepcopy
from pathlib import Path

import pytest

from core.events.extraction.page_analysis import parse_document_pages
from core.events.extraction.parsers.weekday_only_grid import impact_layout, strict_impact_layout
from test_weekday_only_grid import monthly_document, append_cell


def calendar(label, *, monday=False, exit_number=None, offset=0, **kwargs):
    doc = monthly_document(**kwargs)
    page = doc["layout"]["pages"][0]

    def replace(row, token):
        line = page["lines"][row]
        word = page["words"][line["word_indices"][0]]
        line["text"] = line["text"].replace(word["text"], token, 1)
        word["text"] = token

    replace(1, label)
    if monday:
        replace(14, "tun")
    if exit_number:
        line = page["lines"][1]
        line.update(word_indices=line["word_indices"][:3], text=f"{label} Orario Anomalie")
        for token, x in zip(f"Ent 1 Usc1 Ent 2 Lsc {exit_number} Ent 3 Usc3".split(),
                            (100, 111, 130, 160, 171, 190+offset, 201, 220, 231, 250)):
            append_cell(doc, 1, token, x)
        # Move the two accounting values with their columns, beyond the third pair.
        for value, x in [("Mensa", 280), ("Totale", 310)]:
            append_cell(doc, 1, value, x)
        for word in page["words"]:
            if word["y0"] == 30 and word["x0"] >= 220:
                word["x0"] += 60
                word["x1"] += 60
        page["width"] = 350
        append_cell(doc, 5, "17:14", 190)
    doc["document"]["full_text"] = "\n".join(line["text"] for line in page["lines"])
    return doc


def parse(doc):
    before = deepcopy(doc)
    _, events, pages, *_ = parse_document_pages(
        document=doc, source_context={"source_doc_json": "frozen.json"},
        source_path=Path("frozen.json"), max_unmatched_examples_per_file=0)
    assert doc == before
    return events, pages[0]


@pytest.mark.parametrize("label,kwargs,raw", [
    ("iiorno", dict(month=6), ["iiorno"]),
    ("Glorno", dict(monday=True), ["Glorno", "tun"]),
    ("Giorno", dict(year=2025, exit_number="2"), ["Lsc"]),
])
def test_contextual_calendar(label, kwargs, raw):
    doc = calendar(label, **kwargs)
    layout = doc["layout"]["pages"][0]
    assert impact_layout(layout) and not strict_impact_layout(layout)
    events, page = parse(doc)
    grid = page["_evidence"]["weekday_complete_grid"]
    assert page["review_required"] and [item["raw"] for item in grid["interpretations"]] == raw
    assert len(grid["rows"]) == (30 if label == "iiorno" else 28)
    assert [e["event_raw"] for e in events][:4] == ["06:34l", "14;01", "06 35", "14:02t"]
    if "tun" in raw:
        assert grid["rows"]["p1_l15"] == "2023-02-13"
    if "Lsc" in raw:
        assert events[-1]["event_kind"] == "U" and events[-1]["event_raw"] == "17:14"


@pytest.mark.parametrize("label,kwargs", [
    ("no", {}), ("Glorno", dict(monday=True, omitted=(20,))),
    ("Glorno", dict(monday=True, bad_day=12)), ("iiorno", dict(footer=False)),
    ("iiorno", dict(title=False)), ("dorno", dict(only_accounting=True)),
    ("Giorno", dict(exit_number="3")), ("Giorno", dict(exit_number="2", offset=-10)),
])
def test_unproven_calendar(label, kwargs):
    events, page = parse(calendar(label, **kwargs))
    assert not events and "weekday_complete_grid" not in page["_evidence"]


def test_compacts_remain_unresolved():
    doc = calendar("Glorno", monday=True)
    for row, token in [(5, "06510"), (17, "1335o"), (27, "06540")]:
        append_cell(doc, row, token, 88 if row == 27 else 100)
    events, page = parse(doc)
    assert len(events) == 4
    cells = {g["text"]: g["compact"] for g in page["_evidence"]["uncertain"] if "compact" in g}
    assert set(cells) == {"06510", "1335o", "06540"}
    assert all(not c["confirmed"] and c["column"] == "E" for c in cells.values())
    assert cells["06540"]["bounded_slot"] is None


@pytest.mark.parametrize("footer", [True, False])
def test_selective_replay_includes_pre_rejection_signals(tmp_path, footer):
    from core.events.extraction.versioning import document_fingerprint
    from core.pipeline.fingerprints import fingerprint
    from core.semantic.parser_compatibility import plan_document
    from test_parser_compatibility import fixture

    args = fixture(tmp_path)
    layout = calendar("Glorno", monday=True, footer=footer)["layout"]["pages"][0]
    args["payload"]["layout"]["pages"][0] = layout
    args["doc"]["pages"][0]["diagnostics"]["layout_revision"] = fingerprint(layout)
    args["manifest"]["document_hashes"]["doc.json"] = fingerprint(args["doc"])
    args["prior"]["document_fingerprints"]["doc.json"] = document_fingerprint(
        args["row"], args["payload"], args["input_dir"])
    args["patch"]["selector"] = "weekday_only_grid.v2"
    assert plan_document(**args)["parse"] == ["doc.json#p1"]
    args["patch"]["selector"] = "weekday_only_grid.v1"
    assert "doc.json#p1" not in plan_document(**args)["parse"]
