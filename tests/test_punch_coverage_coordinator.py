"""M3 crash/resume, budget and immutable diagnostic journals; synthetic only."""

from dataclasses import replace
import json

import pymupdf
import pytest

from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.task_store import run_lease
from core.punch_coverage.contract import Identity
from core.punch_coverage.visual import render
from core.punch_coverage.validation import validate
from core.punch_coverage.recovery_contract import Limitation
from core.punch_coverage import coordinator as c

VERSION = "f" * 64


def fixture(tmp_path, two=False):
    pdf = tmp_path / "case.pdf"
    with pymupdf.open() as doc:
        page = doc.new_page(width=400, height=200)
        page.insert_text((100, 80), "E08:19")
        if two:
            page.insert_text((100, 110), "E08:19")
        doc.save(pdf)
    words = [
        dict(word_index=0, text="E08:19", confidence=22, x0=99, x1=145, y0=68, y1=81, line_id="r0")
    ]
    if two:
        words.append(
            dict(
                word_index=1,
                text="E08:19",
                confidence=22,
                x0=99,
                x1=145,
                y0=98,
                y1=111,
                line_id="r1",
            )
        )
    layout = dict(page_no=1, width=400, height=200, words=words, lines=[])
    i = Identity("a" * 64, file_digest(pdf), fingerprint(layout), 1, 0, 400, 200)
    gray, _, _ = render(pdf, i)
    page = dict(quality=dict(functional_state="READY"), entities=[])
    record = validate(i, layout, {"parsed": page, "effective": page}, gray)
    return c.PageInput(i, layout, record, pdf)


class Reader:
    version = VERSION

    def __init__(self, crash=False):
        self.calls = 0
        self.crash = crash

    def __call__(self, page, layout, bbox):
        self.calls += 1
        if self.crash:
            raise KeyboardInterrupt
        return [
            dict(variant="raw", dpi=300, text="E08:19", score=0.95),
            dict(variant="contrast", dpi=450, text="E08:19", score=0.98),
        ]


def run(page, work, **kw):
    return c.run_pages([page], work, reader_version=VERSION, **kw)


def page_result(result):
    return next(iter(result["pages"].values()))


def test_pause_resume_final_id_and_no_replay(tmp_path):
    p = fixture(tmp_path)
    work = tmp_path / "work"
    r = Reader()
    start = run(p, work, reader=r, allow_reread=True, step_limit=1)
    assert start["diagnostic_status"] == "PAUSED" and r.calls == 0
    with pytest.raises(ValueError, match="resume_required"):
        run(p, work, reader=r, allow_reread=True)
    final = run(p, work, reader=r, allow_reread=True, resume=True)
    assert final["diagnostic_status"] == "DIAGNOSTIC_FINISHED" and r.calls == 1
    assert final["costs"]["live_roi_cells"] == 1 and final["costs"]["admitted_roi_cells"] == 1
    result = page_result(final)
    assert result["reevaluation"]["obligations_closed"] == 0 and result["admitted_events"] == 0
    assert result["state"] == "HOLD_EVIDENCE"
    assert result["reevaluation"]["novel_unverified_candidates"] == 0
    root = work / "runs" / final["run_id"]
    before = {f.name: file_digest(f) for f in (root / "journal").glob("*.json")}
    assert run(p, work, reader=r, allow_reread=True, resume=True) == final
    assert r.calls == 1 and before == {
        f.name: file_digest(f) for f in (root / "journal").glob("*.json")
    }
    assert (
        file_digest(p.source) == p.identity.source_digest
        and fingerprint(p.record) == result["reevaluation"]["baseline_record_digest"]
    )


def test_crash_after_cached_result_no_repeated_ocr(tmp_path, monkeypatch):
    p = fixture(tmp_path)
    work = tmp_path / "work"
    reader = Reader()
    real = c.execute_plan

    def crash(*args, **kwargs):
        result = real(*args, **kwargs)
        if any(a["receipt"]["method"] == "REREAD_ROI" for a in result["attempts"]):
            raise KeyboardInterrupt
        return result

    monkeypatch.setattr(c, "execute_plan", crash)
    with pytest.raises(KeyboardInterrupt):
        run(p, work, reader=reader, allow_reread=True)
    assert reader.calls == 1
    monkeypatch.setattr(c, "execute_plan", real)
    final = run(p, work, reader=reader, allow_reread=True, resume=True)
    assert reader.calls == 1
    assert final["costs"]["admitted_roi_cells"] == 1
    assert final["costs"]["recovered_cached_live_cells_unknown"] == 1
    assert page_result(final)["attempts"] == 2
    assert page_result(final)["reevaluation"]["obligations_closed"] == 0


def test_interrupted_live_read_without_cache_is_not_repeated(tmp_path):
    p = fixture(tmp_path)
    work = tmp_path / "work"
    reader = Reader(crash=True)
    with pytest.raises(KeyboardInterrupt):
        run(p, work, reader=reader, allow_reread=True)
    assert reader.calls == 1
    reader.crash = False
    result = run(p, work, reader=reader, allow_reread=True, resume=True)
    assert reader.calls == 1 and page_result(result)["state"] == "HOLD_UNCERTAIN_INTERRUPTED"
    assert result["costs"]["admitted_roi_cells"] == 1 and result["costs"]["live_roi_cells"] == 0


def test_geometry_failed_attempt_resumes_with_bounded_retry(tmp_path, monkeypatch):
    p = fixture(tmp_path)
    work = tmp_path / "work"
    from core.punch_coverage import recovery

    real = recovery._reused_evidence
    calls = []

    def broken(*args, **kwargs):
        calls.append(True)
        if len(calls) == 1:
            raise RuntimeError("reversible")
        return real(*args, **kwargs)

    monkeypatch.setattr(recovery, "_reused_evidence", broken)
    paused = run(p, work, step_limit=1)
    assert paused["diagnostic_status"] == "PAUSED" and len(calls) == 1
    final = run(p, work, resume=True)
    assert len(calls) == 2 and page_result(final)["attempts"] == 2
    assert page_result(final)["state"] == "HOLD_EVIDENCE"


def test_limitation_zero_attempts_and_global_budget(tmp_path):
    p = fixture(tmp_path)
    limit = Limitation(
        p.identity.record()["id"],
        p.identity.source_digest,
        p.identity.layout_revision,
        1,
        "1" * 64,
        "no_printed_day",
    )
    held = run(replace(p, limitation=limit), tmp_path / "hold", allow_reread=True, reader=Reader())
    assert page_result(held)["state"] == "HOLD_LIMITATION" and held["costs"]["attempts"] == 0
    # Second page with distinct identity key but same corpus-independent source.
    i = replace(p.identity, page_key="b" * 64)
    gray, _, _ = render(p.source, i)
    q = replace(
        p,
        identity=i,
        record=validate(
            i, p.layout, {"parsed": {"entities": []}, "effective": {"entities": []}}, gray
        ),
    )
    work = tmp_path / "cap"
    bounded = c.run_pages(
        [p, q], work, reader_version=VERSION, run_budget=c.RunBudget(max_attempts=1)
    )
    assert bounded["costs"]["attempts"] == 1 and bounded["counts"] == {"STOP_BUDGET": 2}
    assert bounded["admitted_events"] == 0


def test_no_progress_cuts_off_more_rereads(tmp_path):
    p = fixture(tmp_path, two=True)
    reader = Reader()
    r = run(
        p,
        tmp_path / "work",
        allow_reread=True,
        reader=reader,
        run_budget=c.RunBudget(max_no_progress=1),
    )
    assert reader.calls == 1 and page_result(r)["state"] == "STOP_NO_PROGRESS"
    assert page_result(r)["reevaluation"]["novel_unverified_candidates"] == 0
    assert page_result(r)["reevaluation"]["obligations_closed"] == 0


def test_invalidation_and_corrupt_journal(tmp_path):
    p = fixture(tmp_path)
    work = tmp_path / "work"
    paused = run(p, work, step_limit=1)
    with pytest.raises(ValueError, match="no_exact_run_to_resume"):
        run(p, work, resume=True, run_budget=c.RunBudget(max_attempts=2))
    with pytest.raises(ValueError, match="stale_layout_content"):
        run(replace(p, layout=dict(p.layout, lines=[{}])), work, resume=True)
    root = work / "runs" / paused["run_id"]
    file = sorted((root / "journal").glob("*.json"))[-1]
    row = json.loads(file.read_bytes())
    row["payload"]["wall_ms"] = 999
    file.write_text(json.dumps(row))
    with pytest.raises(ValueError, match="invalid_journal_chain"):
        run(p, work, resume=True)


def test_concurrent_writer_lease(tmp_path):
    p = fixture(tmp_path)
    work = tmp_path / "work"
    with run_lease(work / "coordinator.lock"):
        with pytest.raises(RuntimeError, match="Another extraction coordinator"):
            run(p, work)


def test_pause_resume_without_any_new_ocr(tmp_path):
    p = fixture(tmp_path)
    reader = Reader()
    work = tmp_path / "work"
    r = run(p, work, reader=reader)
    assert reader.calls == 0 and r["costs"]["live_roi_cells"] == 0
    assert any(v == "live_reread_disabled" for v in page_result(r)["deferred"].values())
    assert r["admitted_events"] == 0


def test_changed_budget_new_run_reuses_exact_immutable_cache(tmp_path):
    p = fixture(tmp_path)
    work = tmp_path / "work"
    reader = Reader()
    first = run(p, work, reader=reader, allow_reread=True, run_budget=c.RunBudget(max_attempts=2))
    assert reader.calls == 1
    old = work / "runs" / first["run_id"] / "final.json"
    old_digest = file_digest(old)
    second = run(p, work, reader=reader, allow_reread=True, run_budget=c.RunBudget(max_attempts=3))
    assert second["run_id"] != first["run_id"] and reader.calls == 1
    assert second["costs"]["live_roi_cells"] == 0 and file_digest(old) == old_digest


def test_terminal_artifact_reconstructed_from_journal(tmp_path):
    p = fixture(tmp_path)
    work = tmp_path / "work"
    reader = Reader()
    first = run(p, work, reader=reader, allow_reread=True)
    final = work / "runs" / first["run_id"] / "final.json"
    sha = file_digest(final)
    final.unlink()  # emulate interruption strictly before final artifact publication
    restored = run(p, work, reader=reader, allow_reread=True, resume=True)
    assert restored == first and reader.calls == 1 and file_digest(final) == sha


def test_global_roi_budget_is_admission_guard(tmp_path):
    p = fixture(tmp_path)
    reader = Reader()
    result = run(
        p,
        tmp_path / "work",
        reader=reader,
        allow_reread=True,
        run_budget=c.RunBudget(max_live_roi_cells=0),
    )
    assert reader.calls == 0 and result["costs"]["admitted_roi_cells"] == 0
    assert "global_roi_cap" in page_result(result)["deferred"].values()


def test_invalidated_source_is_not_resumed(tmp_path):
    p = fixture(tmp_path)
    work = tmp_path / "work"
    run(p, work, step_limit=1)
    p.source.write_bytes(p.source.read_bytes() + b"changed")
    with pytest.raises(ValueError, match="source_mismatch"):
        run(p, work, resume=True)


def test_checkpoint_proof_changed_during_admission_is_refused(tmp_path, monkeypatch):
    from contextlib import contextmanager

    p = fixture(tmp_path)
    file = tmp_path / "historical.json"
    file.write_text("{}")
    real = c.run_lease

    @contextmanager
    def changed(path):
        file.write_text('{"changed":true}')
        with real(path):
            yield

    monkeypatch.setattr(c, "run_lease", changed)
    with pytest.raises(ValueError, match="historical_checkpoint_changed"):
        run(p, tmp_path / "work", import_checkpoints=(file,))


def test_interrupted_geometry_can_retry_without_ocr(tmp_path, monkeypatch):
    p = fixture(tmp_path)
    work = tmp_path / "work"
    from core.punch_coverage import recovery

    real = recovery._reused_evidence
    calls = []

    def interrupted(*args, **kwargs):
        calls.append(True)
        if len(calls) == 1:
            raise KeyboardInterrupt
        return real(*args, **kwargs)

    monkeypatch.setattr(recovery, "_reused_evidence", interrupted)
    with pytest.raises(KeyboardInterrupt):
        run(p, work)
    final = run(p, work, resume=True)
    assert (
        len(calls) == 2 and final["costs"]["attempts"] == 2 and page_result(final)["attempts"] == 1
    )
    assert final["costs"]["live_roi_cells"] == 0
