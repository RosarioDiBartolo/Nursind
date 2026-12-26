"""M2 synthetic proofs. No local corpus or actual recognizer required."""

from dataclasses import replace
import json

import pymupdf
import pytest

from core.pipeline.fingerprints import file_digest, fingerprint
from core.punch_coverage.contract import Identity, Evidence, Obligation
from core.punch_coverage.validation import validate
from core.punch_coverage.visual import render
from core.punch_coverage.recovery import plan_page, execute_plan, AttemptCache
from core.punch_coverage.recovery_contract import Budget, Limitation

VERSION = "f" * 64


def fixture(tmp_path):
    source = tmp_path / "source.pdf"
    with pymupdf.open() as pdf:
        page = pdf.new_page(width=400, height=200)
        page.insert_text((100, 80), "E08:19")
        pdf.save(source)
    word = dict(
        word_index=0, text="E08:19", confidence=22, x0=99, x1=145, y0=68, y1=81, line_id="row"
    )
    layout = dict(page_no=1, width=400, height=200, words=[word], lines=[])
    identity = Identity("a" * 64, file_digest(source), fingerprint(layout), 1, 0, 400, 200)
    gray, _, _ = render(source, identity)
    page = dict(quality=dict(functional_state="READY"), entities=[])
    record = validate(identity, layout, {"parsed": page, "effective": page}, gray)
    return source, identity, layout, record


class MockReader:
    version = VERSION

    def __init__(self, texts=("E08:19", "E08:19")):
        self.calls = 0
        self.texts = texts

    def __call__(self, page, layout, bbox):
        self.calls += 1
        assert page.number == 0 and bbox == (99, 68, 145, 81)
        return [
            dict(variant="raw", dpi=300, text=self.texts[0], score=0.95),
            dict(variant="contrast", dpi=450, text=self.texts[1], score=0.98),
        ]


def test_ordered_roi_explicit_opt_in_and_cache(tmp_path):
    source, identity, layout, record = fixture(tmp_path)
    plan = plan_page(record, identity, layout, reader_version=VERSION)
    assert [r.strategy for r in plan.requests] == ["REUSE_LAYOUT", "REREAD_ROI"]
    reader = MockReader()
    cache = AttemptCache(tmp_path / "diagnostic-cache")
    start = execute_plan(plan, record, layout, source, cache=cache, reader=reader)
    assert reader.calls == 0
    assert start["deferred"][0]["reason"] == "live_reread_disabled"
    before = fingerprint(record), file_digest(source), fingerprint(layout)
    first = execute_plan(
        plan, record, layout, source, cache=cache, allow_reread=True, reader=reader
    )
    second = execute_plan(
        plan, record, layout, source, cache=cache, allow_reread=True, reader=reader
    )
    assert (
        reader.calls == 1
        and first["costs"]["live_roi_cells"] == 1
        and second["costs"]["live_roi_cells"] == 0
    )
    proof = first["attempts"][-1]
    assert proof["receipt"]["outcome"] == "candidate"
    assert proof["after"]["observation"]["observation"] == dict(
        clock="08:19", direction="E", date=None, day=None
    )
    assert proof["after"]["operational_event_digests"] == proof["before"]["event_digests"]
    assert proof["after"]["obligations_closed"] == 0 and first["admitted_events"] == 0
    assert second["attempts"][-1]["receipt"]["cached"]
    assert before == (fingerprint(record), file_digest(source), fingerprint(layout))


def test_limitation_veto_and_stale_identity(tmp_path):
    source, identity, layout, record = fixture(tmp_path)
    limit = Limitation(
        identity.record()["id"],
        identity.source_digest,
        identity.layout_revision,
        1,
        "1" * 64,
        "no_printed_day",
    )
    plan = plan_page(record, identity, layout, limitation=limit, reader_version=VERSION)
    assert plan.disposition == "HOLD_LIMITATION" and not plan.requests
    assert not execute_plan(plan, record, layout, source)["attempts"]
    with pytest.raises(ValueError, match="stale_limitation"):
        plan_page(
            record, identity, layout, limitation=replace(limit, page_no=2), reader_version=VERSION
        )


def test_caps_and_stale_plan(tmp_path):
    source, identity, layout, record = fixture(tmp_path)
    p = plan_page(record, identity, layout, budget=Budget(max_roi_pixels=0), reader_version=VERSION)
    assert [r.strategy for r in p.requests] == ["REUSE_LAYOUT"] and "roi_cap" in p.deferred
    p = plan_page(record, identity, layout, budget=Budget(max_attempts=0), reader_version=VERSION)
    assert p.disposition == "HOLD_BUDGET" and not p.requests
    p = plan_page(record, identity, layout, budget=Budget(max_elapsed_ms=0), reader_version=VERSION)
    assert not execute_plan(p, record, layout, source)["attempts"]
    p = plan_page(record, identity, layout, reader_version=VERSION)
    with pytest.raises(ValueError, match="stale_plan"):
        execute_plan(p, record, dict(layout, lines=[{}]), source)
    with pytest.raises(ValueError, match="tampered_plan"):
        execute_plan(replace(p, requests=p.requests[::-1]), record, layout, source)
    with pytest.raises(ValueError, match="stale_layout_content"):
        plan_page(record, identity, dict(layout, lines=[{}]), reader_version=VERSION)


def test_large_or_unverified_regions_not_read(tmp_path):
    _, identity, layout, record = fixture(tmp_path)
    # A broad ink band is a valid M1 clue, not a cell-sized recognizer crop.
    key = identity.record()["id"]
    e = Evidence(key, "raster", "unrepresented_ink", "punch_zone", (0.1, 0.2, 0.9, 0.4)).record()
    record["evidence"].append(e)
    record["obligations"].append(
        Obligation(
            key, "document_layout", "unrepresented_ink", (e["id"],), "localize_region"
        ).record()
    )
    p = plan_page(record, identity, layout, reader_version=VERSION)
    assert "roi_too_large" in p.deferred
    assert [r.bbox for r in p.requests if r.strategy == "REREAD_ROI"] == [
        (99 / 400, 68 / 200, 145 / 400, 81 / 200)
    ]
    record["raster_digest"] = None
    p = plan_page(record, identity, layout, reader_version=VERSION)
    assert not any(r.strategy == "REREAD_ROI" for r in p.requests)
    assert "unverified_roi_geometry" in p.deferred


def test_sideways_only_remap_not_roi(tmp_path):
    source = tmp_path / "side.pdf"
    with pymupdf.open() as pdf:
        page = pdf.new_page(width=400, height=200)
        page.insert_text((20, 30), "test")
        pdf.save(source)
    words = []
    for i in range(24):
        x = 15 + (i % 12) * 30
        y = 10 + (i // 12) * 75
        words.append(
            dict(
                word_index=i,
                text="Entrata" if i == 0 else "Uscita" if i == 1 else "E08:19",
                x0=x,
                x1=x + 8,
                y0=y,
                y1=y + 35,
                line_id=str(i),
                confidence=20,
            )
        )
    layout = dict(page_no=1, width=400, height=200, words=words, lines=[])
    identity = Identity("a" * 64, file_digest(source), fingerprint(layout), 1, 0, 400, 200)
    gray, _, _ = render(source, identity)
    page = dict(entities=[], quality={})
    record = validate(identity, layout, {"parsed": page, "effective": page}, gray)
    plan = plan_page(record, identity, layout, reader_version=VERSION)
    assert [r.strategy for r in plan.requests] == ["REUSE_LAYOUT", "REORIENT_LAYOUT"]
    r = execute_plan(plan, record, layout, source)
    assert r["costs"]["live_roi_cells"] == 0
    result = r["attempts"][-1]["after"]["observation"]
    assert result["preferred_hypothesis"] is None
    assert {x["rotation_delta"] for x in result["variants"]} == {90, 270}
    assert r["attempts"][-1]["receipt"]["outcome"] == "ambiguous"


@pytest.mark.parametrize(
    "texts", [("08:19", "08:19"), ("E08:19", "U08:19"), ("E29:70", "E29:70"), ("lunedi", "lunedi")]
)
def test_no_guessing_from_roi_without_explicit_consensus(tmp_path, texts):
    source, identity, layout, record = fixture(tmp_path)
    plan = plan_page(record, identity, layout, reader_version=VERSION)
    result = execute_plan(plan, record, layout, source, reader=MockReader(texts), allow_reread=True)
    assert result["attempts"][-1]["receipt"]["outcome"] == "no_gain"
    assert result["attempts"][-1]["after"]["observation"]["observation"] is None
    assert result["admitted_events"] == 0


def test_corrupt_cache_fails_closed(tmp_path):
    source, identity, layout, record = fixture(tmp_path)
    p = plan_page(record, identity, layout, reader_version=VERSION)
    c = AttemptCache(tmp_path / "cache")
    roi = p.requests[-1]
    c.put(roi.reuse_key, MockReader()(type("P", (), {"number": 0})(), layout, (99, 68, 145, 81)))
    file = tmp_path / "cache" / (roi.reuse_key + ".json")
    data = json.loads(file.read_bytes())
    data["raw"][0]["text"] = "wrong"
    file.write_text(json.dumps(data))
    reader = MockReader()
    r = execute_plan(p, record, layout, source, cache=c, reader=reader, allow_reread=True)
    assert r["attempts"][-1]["receipt"]["outcome"] == "failed" and reader.calls == 0


def test_only_localized_uncertainty_with_independent_context(tmp_path):
    source, identity, layout, record = fixture(tmp_path)
    # Represent a verified low-confidence word in a known timecard punch band.
    key = identity.record()["id"]
    from core.punch_coverage.contract import PageStructure

    fields = {k: v for k, v in record["structure"].items() if k != "id"}
    previous = record["structure"]["id"]
    fields["signal"] = "timecard_like"
    record["structure"] = PageStructure(**fields).record()
    # Update references from synthetic structural fixture, preserving evidence IDs.
    for i, raw in enumerate(record["obligations"]):
        if previous in raw["evidence_ids"]:
            obj = {k: v for k, v in raw.items() if k != "id"}
            obj["evidence_ids"] = (record["structure"]["id"],)
            record["obligations"][i] = Obligation(**obj).record()
    box = (0.5, 0.4, 0.54, 0.45)
    suspect = Evidence(key, "ocr", "uncertain_text", "punch_zone", box, confidence=22).record()
    control = Evidence(
        key, "ocr", "uncertain_text", "unknown", (0.6, 0.4, 0.64, 0.45), confidence=22
    ).record()
    high = Evidence(
        key, "ocr", "uncertain_text", "punch_zone", (0.7, 0.4, 0.74, 0.45), confidence=95
    ).record()
    for e in (suspect, control, high):
        record["evidence"].append(e)
        record["obligations"].append(
            Obligation(
                key, "document_layout", "uncertain_text", (e["id"],), "check_crop", "INDETERMINATE"
            ).record()
        )
    p = plan_page(record, identity, layout, reader_version=VERSION)
    assert box in [r.bbox for r in p.requests if r.strategy == "REREAD_ROI"]
    assert (0.6, 0.4, 0.64, 0.45) not in [r.bbox for r in p.requests if r.strategy == "REREAD_ROI"]
    assert (0.7, 0.4, 0.74, 0.45) not in [r.bbox for r in p.requests if r.strategy == "REREAD_ROI"]


def test_import_historical_cell_exact_identity_and_geometry(tmp_path):
    source, identity, layout, record = fixture(tmp_path)
    plan = plan_page(record, identity, layout, reader_version=VERSION)
    request = next(r for r in plan.requests if r.strategy == "REREAD_ROI")
    from core.punch_coverage.recovery_replay import import_cell_checkpoint

    ident = dict(
        source_digest=identity.source_digest,
        page_no=1,
        layout_digest=identity.layout_revision,
        policy=VERSION,
    )
    token = dict(
        word_index=0,
        original="E08:19",
        confidence=22,
        bbox=[99, 68, 145, 81],
        reason="low_confidence",
        candidate_scope="explicit_clock",
        priority=2,
    )
    result = dict(
        identity=ident,
        status="complete",
        results=[
            dict(
                token,
                status="same_reading",
                readings=[
                    dict(variant="raw", dpi=300, text="E08:19", score=0.90),
                    dict(variant="contrast", dpi=450, text="E08:19", score=0.95),
                ],
            )
        ],
    )
    result["checksum"] = fingerprint(result)
    payload = dict(
        selection_identity=dict(
            identity=ident,
            plan_layout_revision=identity.layout_revision,
            selection_digest=fingerprint([token]),
        ),
        result=result,
    )
    payload["checkpoint_sha256"] = fingerprint(payload)
    path = tmp_path / "historical.json"
    path.write_text(json.dumps(payload))
    cache = AttemptCache()
    assert (
        import_cell_checkpoint(request, layout, path, cache)["proposal"]["observation"]["clock"]
        == "08:19"
    )
    assert (
        import_cell_checkpoint(replace(request, reader_version="e" * 64), layout, path, cache)
        is None
    )
    r = execute_plan(plan, record, layout, source, cache=cache)
    assert r["attempts"][-1]["receipt"]["cached"] and r["costs"]["live_roi_cells"] == 0
    payload["result"]["results"][0]["bbox"][0] = 100
    path.write_text(json.dumps(payload))
    with pytest.raises(ValueError, match="invalid_cell_checkpoint"):
        import_cell_checkpoint(request, layout, path, cache)


def test_micro_box_never_consumes_roi_budget(tmp_path):
    _, identity, layout, record = fixture(tmp_path)
    key = identity.record()["id"]
    e = Evidence(
        key, "ocr", "malformed_clock", "punch", (0.5, 0.4, 0.501, 0.401), confidence=15
    ).record()
    record["evidence"].append(e)
    record["obligations"].append(
        Obligation(key, "document_layout", "malformed_clock", (e["id"],), "check_crop").record()
    )
    p = plan_page(record, identity, layout, budget=Budget(max_roi_cells=1), reader_version=VERSION)
    assert "roi_below_readable_geometry" in p.deferred
    assert [r.bbox for r in p.requests if r.strategy == "REREAD_ROI"] == [
        (99 / 400, 68 / 200, 145 / 400, 81 / 200)
    ]
