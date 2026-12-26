"""M5 scoring and deterministic selection smoke checks; no operating DB or OCR."""

import json
import random
import sqlite3

import pytest

from core.pipeline.fingerprints import fingerprint
from core.punch_coverage.contract import FRAME
from core.punch_coverage.benchmarks import holdout as h
from core.punch_coverage.benchmarks.metrics import (
    score_case,
    aggregate,
    localization,
    zero_error_bound,
)
from core.punch_coverage.benchmarks.evaluate import evaluate, GOLD_SCHEMA

SHA = "a" * 64
LAYOUT = "b" * 64


def event(day="2024-01-03", time="08:17", direction="E"):
    return dict(date=day, time=time, direction=direction)


def base(events, status="complete_readable"):
    return dict(
        sample_id="pilot",
        source_digest=SHA,
        layout_revision=LAYOUT,
        label_status=status,
        events=events,
    )


def prediction(events, state="READY", coverage="SUSPECT"):
    return dict(
        sample_id="pilot",
        source_digest=SHA,
        layout_revision=LAYOUT,
        events=events,
        functional_state=state,
        coverage_state=coverage,
    )


def test_exact_multiset_wrong_day_is_missing_and_extra_not_near_match():
    g = base([event(), event()])
    p = prediction([event(), event(day="2024-01-04")])
    r = score_case(g, p)
    assert (r["matched"], r["missing"], r["confirmed_extra"]) == (1, 1, 1)
    assert r["false_ready"] and r["defect"] and r["precision"] == 0.5
    assert aggregate([r])["suspect_sensitivity"] == 1


def test_midnight_only_excluded_if_explicit_marker():
    g = base([event()])
    p = prediction([event(), event(time="00:00")])
    assert score_case(g, p)["confirmed_extra"] == 1
    g["printed_midnight_markers"] = [event(time="00:00")]
    r = score_case(g, p)
    assert r["markers_represented"] == 1 and r["confirmed_extra"] == 0 and not r["defect"]


def test_partial_labels_not_treated_as_complete_or_false_positive():
    g = base([event()], status="partial_unreadable")
    r = score_case(g, prediction([event(), event(time="09:17")], coverage="INDETERMINATE"))
    assert (
        r["defect"] is None
        and r["precision"] is None
        and r["unadjudicated_extra"] == 1
        and r["ready_unadjudicated"]
    )
    a = aggregate([r])
    assert (
        a["negative_pages"] == 0
        and a["unadjudicated_pages"] == 1
        and a["precision_complete_refs_only"] is None
    )
    assert score_case(g, prediction([], coverage="INDETERMINATE"))["defect"] is True


def test_physical_limitation_never_called_negative():
    g = base([], status="physical_limitation")
    p = prediction([], coverage="INDETERMINATE")
    p["recovery_state"] = "HOLD_LIMITATION"
    r = score_case(g, p)
    assert r["defect"] is None and r["hold"] == "HOLD_LIMITATION" and not r["limitation_violation"]
    p["recovery_state"] = "HOLD_EVIDENCE"
    assert score_case(g, p)["limitation_violation"]
    with pytest.raises(ValueError):
        score_case(base([event()], status="nonattendance_confirmed"), p)


def box(coords, sha=SHA):
    return dict(
        source_digest=sha,
        layout_revision=LAYOUT,
        page_key="same",
        coordinate_space=FRAME,
        bbox=coords,
    )


def test_localization_broad_band_not_two_recovered_tokens_and_hash_bound():
    g = [box((0.1, 0.1, 0.2, 0.2)), box((0.3, 0.1, 0.4, 0.2))]
    c = [box((0.05, 0.05, 0.5, 0.5))]
    assert localization(g, c)["localized"] == 0
    assert localization(g, c, criterion="center_covered")["localized"] == 1
    assert localization(g, [box((0.1, 0.1, 0.2, 0.2), sha="c" * 64)])["localized"] == 0
    assert localization(g, [box((0.1, 0.1, 0.2, 0.2)), box((0.3, 0.1, 0.4, 0.2))])["localized"] == 2
    c[0]["coordinate_space"] = "source"
    with pytest.raises(ValueError, match="coordinate_frame_mismatch"):
        localization(g, c)
    assert (
        zero_error_bound(299) < 0.01
        and zero_error_bound(298) > 0.01
        and zero_error_bound(0) is None
    )


def test_exclusion_ignores_labels_and_excludes_pdf_aliases(tmp_path):
    path = tmp_path / "known.json"
    row = dict(
        ref="runs/a/docs/original__abc.json#p1", source_digest=SHA, classification="not attendance"
    )
    path.write_text(json.dumps({"records": [row]}))
    first = h.exclusion_inventory([path])
    row["classification"] = "attendance"
    path.write_text(json.dumps({"records": [row]}))
    second = h.exclusion_inventory([path])
    assert first[:3] == second[:3]
    with sqlite3.connect(":memory:") as db:
        db.execute("CREATE TABLE explorer_projection (lot,ref,payload,stage)")
        data = dict(source_sha256="e" * 64, state="READY", page_kind="events_table")
        for ref, sha in [
            ("runs/b/docs/original__def.json#p2", "f" * 64),
            ("runs/b/docs/newdoc__def.json#p2", SHA),
            ("runs/b/docs/eligible__def.json#p2", "f" * 64),
        ]:
            db.execute(
                "INSERT INTO explorer_projection VALUES (?,?,?,?)",
                ("Blocco 1/B", ref, json.dumps(dict(data, source_sha256=sha)), "effective"),
            )
        pool, counts, skips = h.candidate_pool(db, second, "test")
    assert (
        len(pool) == 1
        and pool[0]["ref"].endswith("eligible__def.json#p2")
        and skips["known_document"] == 2
    )


def test_choose_is_deterministic_balanced_and_disjoint(monkeypatch):
    monkeypatch.setattr(h, "BLOCKS", ("Blocco 1",))
    monkeypatch.setattr(h, "ARMS", {"ready_reference": (2, 2), "ready_risk": (1, 1)})
    pool = []
    for i in range(12):
        for arm in h.ARMS:
            pool.append(
                dict(
                    block="Blocco 1",
                    lot=f"lot{i % 3}",
                    arm=arm,
                    source_digest=f"sha{i}",
                    doc_key=f"doc{i}",
                    state="READY",
                    method=f"p{i % 2}",
                    layout_family=f"l{i % 3}",
                    rank=fingerprint([i, arm]),
                )
            )
    selected = h.choose(pool)
    random.Random(2).shuffle(pool)
    assert selected == h.choose(pool)
    assert (
        len({x["source_digest"] for x in selected}) == 6
        and len({x["doc_key"] for x in selected}) == 6
    )
    assert (
        len({x["lot"] for x in selected if x["split"] == "pilot" and x["arm"] == "ready_reference"})
        == 2
    )


def mini_evaluation():
    row = dict(
        sample_id="pilot",
        source_digest=SHA,
        layout_revision=LAYOUT,
        parser={"parser_fingerprint": "d" * 64},
        page_no=1,
        split="pilot",
        block="Blocco 1",
        arm="ready_reference",
        method="column",
        layout_family="portrait",
        lot="lot",
        ref="doc#p1",
    )
    m = dict(id="manifest", revision=966, records=[row])
    p = dict(
        id="predictions",
        manifest_id="manifest",
        revision=966,
        records=[
            dict(
                sample_id="pilot",
                source_digest=SHA,
                layout_revision=LAYOUT,
                parser=row["parser"],
                stages={
                    "parsed": dict(events=[event()], functional_state="READY"),
                    "effective": dict(events=[], functional_state="READY"),
                },
            )
        ],
    )
    g = dict(
        schema=GOLD_SCHEMA,
        manifest_id="manifest",
        revision=966,
        records=[
            dict(
                sample_id="pilot",
                source_digest=SHA,
                classification="ATTENDANCE",
                events=[event()],
                complete=True,
            )
        ],
    )
    return m, p, g


def test_evaluation_split_and_proofs_exact(tmp_path):
    m, p, g = mini_evaluation()
    result = evaluate(tmp_path, m, p, g, split="pilot", verify_source=False)
    assert result["summary"]["parsed"]["all"]["false_ready"] == 0
    assert (
        result["summary"]["effective"]["all"]["false_ready"] == 1
        and result["summary"]["effective"]["all"]["abstentions"] == 1
    )
    with pytest.raises(ValueError, match="source_sha_mismatch"):
        evaluate(tmp_path, m, p, g, split="pilot")
    g["records"][0]["source_digest"] = "x" * 64
    with pytest.raises(ValueError, match="gold_source_mismatch"):
        evaluate(tmp_path, m, p, g, split="pilot", verify_source=False)
    g["records"] = []
    with pytest.raises(ValueError, match="annotation_scope_mismatch"):
        evaluate(tmp_path, m, p, g, split="pilot", verify_source=False)
