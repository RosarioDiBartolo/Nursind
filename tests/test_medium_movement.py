"""Synthetic fixtures only. No documents, operational receipts or campaign directories."""

from contextlib import nullcontext
from copy import deepcopy
import logging
from pathlib import Path
from unittest.mock import Mock

import pytest

from core.pipeline.fingerprints import fingerprint
from core.workspace.medium_compare import diagnose_movements
from core.workspace.medium_compare import movement_diagnostics as diag
from core.workspace.medium_compare.alignment import active_links
from core.workspace.medium_compare.movement import MovementEvidence

KEY = "a" * 64 + "-9"
RECEIPTS = {KEY: "b" * 64}
OLD = ("2030-10-12", "E", "09:25")
NEW = ("2030-10-13", "E", "09:25")
CONTROL = ("2030-10-14", "U", "17:45")


def _layout(inline):
    words = []

    def add(text, x, y):
        words.append(dict(text=text, word_index=len(words), x0=x - 10, x1=x + 10, y0=y - 4, y1=y + 4))

    for day, time, direction, y in (("12", "09:25", "ENTRATA", 100), ("14", "17:45", "USCITA", 150)):
        add(day + "/10/2030", 100, y)
        add(time, 200, y)
        add(direction, 250 if inline else 200, y if inline else y + 13)
    return dict(width=1000, height=1000, page_no=9, words=words)


def _fixture(inline=True):
    old = _layout(inline)
    new = deepcopy(old)
    new["words"][0]["text"] = "13/10/2030"
    ready = {"parser": OLD, "ai": NEW, "control": CONTROL}
    entities = {}
    for key, (day, direction, clock) in ready.items():
        anchor = (dict(method="none") if key == "ai" else
                  dict(layout_revision=fingerprint(old), word_indices=[3 * int(key == "control") + 1]))
        value = dict(event_ts=day + "T" + clock, event_time_hhmm=clock, event_kind=direction,
                     parser_id="movement_list" if key != "ai" else None)
        entities[key] = dict(id=key, type="event", value=value, anchor=anchor,
                             provenance=dict(origin="ai_integration" if key == "ai" else "parser"))
    obs = [dict(date=d, time=t, direction=s, bbox=[.19, y - .004, .21, y + .004])
           for (d, s, t), y in [(NEW, .1), (CONTROL, .15)]]
    return old, new, ready, entities, obs


def _evaluate(data):
    _, _, ready, _, obs = data
    return MovementEvidence(*data, active_links(obs, ready)).evaluate("parser")


@pytest.mark.parametrize("inline", [False, True])
def test_three_explicit_fields_and_competing_evidence(inline):
    data = _fixture(inline)
    record = _evaluate(data)
    assert record["reason"] == "alternative" and record["other"] == "ai" and record["observation"] == 1
    assert record["date_changed"] and not record["clock_changed"]
    assert record["historical"] == record["medium"] == [0, 1, 2]
    assert record["context"]["next_days"] == 1
    for field in range(3):
        for side in range(2):
            for change in ("erase", "duplicate", "shift"):
                variant = deepcopy(data)
                words = variant[side]["words"]
                if change == "erase":
                    words[field]["text"] = "?"
                elif change == "duplicate":
                    words.append(dict(words[field], word_index=9))
                else:
                    for axis in ("y0", "y1"):
                        words[field][axis] += 31
                for key in ("parser", "control"):
                    variant[3][key]["anchor"]["layout_revision"] = fingerprint(variant[0])
                assert _evaluate(variant)["reason"] != "alternative"


@pytest.mark.parametrize("variant", [
    "inferred", "other_source", "other_anchor", "collision", "repeated", "bad_geometry",
    "wrong_clock", "wrong_day", "direction", "bad_day", "year_missing", "no_observation", "rival",
])
def test_no_implicit_or_ambiguous_evidence(variant):
    data = _fixture()
    old, new, ready, entities, obs = data
    if variant == "inferred":
        entities["ai"]["ai_evidence"] = {"direction_method": {"method": "page_alternation"}}
    elif variant == "other_source":
        entities["ai"]["provenance"]["origin"] = "parser"
    elif variant == "other_anchor":
        entities["ai"]["anchor"] = dict(layout_revision=fingerprint(old), word_indices=[4])
    elif variant == "collision":
        entities["extra"] = entities["parser"]
    elif variant == "repeated":
        ready["extra"] = NEW
    elif variant == "bad_geometry":
        obs[0]["bbox"] = [.15, .12, .25, .16]
    elif variant == "wrong_clock":
        obs[0]["time"] = "09:24"
    elif variant == "wrong_day":
        obs[0]["date"] = "2030-10-15"
    elif variant == "direction":
        new["words"][2]["text"] = "USCITA"
        obs[0]["direction"] = "U"
        ready["ai"] = NEW[0], "U", NEW[2]
    elif variant == "bad_day":
        new["words"][0]["text"] = "31/02/2030"
    elif variant == "year_missing":
        obs[0].update(date=None, day=13)
    elif variant == "no_observation":
        obs.pop(0)
    else:
        obs.append(dict(obs[0], time="21:03"))
    assert _evaluate(data)["reason"] != "alternative"


def test_no_fallback_to_a_marker_on_the_following_line():
    data = _fixture()
    old, new, _, _, _ = data
    for page in (old, new):
        page["words"][2].update(x0=190, x1=210, y0=109, y1=117)
    data[3]["parser"]["anchor"]["layout_revision"] = fingerprint(old)
    assert _evaluate(data)["reason"] == "historical_direction"
    for word in new["words"]:
        if word["word_index"] == 5:
            word.update(x0=190, x1=210, y0=159, y1=167)
    assert _evaluate(data)["reason"] == "form_changed"


@pytest.fixture
def frozen(monkeypatch):
    old, new, ready, entities, obs = _fixture()
    row = dict(prior_study=False)
    status = dict(review_status="ok", history_scope="reviewed", page_state="fixture", events=len(ready))
    source = Mock(rows={(KEY[:64], 9): row})
    source.reference.return_value = row, ("lot", "ref"), status
    source.active.return_value = ready, obs
    source.historical.return_value = dict(entities=list(entities.values())), old
    source.receipt.return_value = new, RECEIPTS[KEY]
    source.db.execute.side_effect = lambda sql, ref: (
        Mock(fetchone=lambda: None) if "canonical_review_history" in sql else [("parser",), ("control",)])
    monkeypatch.setattr(diag, "snapshot", lambda *args: nullcontext(source))
    monkeypatch.setattr(diag, "_guard", lambda *args: set())
    monkeypatch.setattr(diag, "current_parser", lambda: dict(version="fixture"))
    monkeypatch.setattr(diag, "replay", lambda key, page: dict(events=[OLD if page is old else NEW]))
    return source


def _call(**overrides):
    args = dict(receipts=RECEIPTS, expected_scope=diag._lines(RECEIPTS), expected_receipts=fingerprint(RECEIPTS),
                expected_archive_revision=7, expected_revision=20, workspace=Path("empty"),
                medium=Path("synthetic"), archive=Path("fixture/pages.csv"))
    return diagnose_movements(**dict(args, **overrides))


def test_sealed_result_and_same_page_control(frozen, caplog, capsys):
    with caplog.at_level(logging.INFO):
        report = _call()
    assert report.pop("digest") == fingerprint(report)
    assert report["summary"]["controls"] == report["summary"]["alternatives"] == 1
    assert report["pages"][KEY]["unlinked"]["parser"]["parser_counts"] == [1, 0, 0, 1]
    frozen.reference.assert_called_once_with(KEY, previous=True)
    assert "alternative=1" in caplog.text and KEY not in caplog.text and not capsys.readouterr().out
    frozen.active.return_value[1][1]["bbox"] = None
    blocked = _call()
    assert blocked["summary"]["reasons"] == {"no_control": 1}


@pytest.mark.parametrize("guard", ["prior", "approval", "scope", "reserved", "manual", "status", "history"])
def test_exclusions_precede_access_to_layout_and_receipt(frozen, monkeypatch, guard):
    opts = {}
    if guard == "prior":
        frozen.rows[KEY[:64], 9]["prior_study"] = True
    elif guard == "approval":
        opts["expected_receipts"] = "0" * 64
    elif guard == "scope":
        opts["expected_scope"] = "0" * 64
    elif guard == "reserved":
        monkeypatch.setattr(diag, "_guard", lambda *args: {KEY})
    elif guard == "manual":
        frozen.reference.return_value = None
    elif guard == "status":
        frozen.reference.return_value[2]["review_status"] = "unresolved"
    else:
        frozen.db.execute.side_effect = lambda *args: Mock(fetchone=lambda: (1,))
    with pytest.raises(ValueError):
        _call(**opts)
    frozen.historical.assert_not_called()
    frozen.receipt.assert_not_called()


def test_refuse_mismatched_receipt_projection_and_late_guard(frozen, monkeypatch):
    page, pin = frozen.receipt.return_value
    frozen.receipt.return_value = page, "c" * 64
    with pytest.raises(ValueError, match="receipt_changed"):
        _call()
    frozen.receipt.return_value = page, pin
    frozen.reference.return_value[2]["events"] += 1
    with pytest.raises(ValueError, match="projection"):
        _call()
    frozen.reference.return_value[2]["events"] -= 1
    monkeypatch.setattr(diag, "_guard", Mock(side_effect=[set(), {KEY}]))
    with pytest.raises(ValueError, match="inputs_changed"):
        _call()
