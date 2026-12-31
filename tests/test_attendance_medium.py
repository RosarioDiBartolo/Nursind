import gzip
import json
import sqlite3

import pytest

from core.pipeline.fingerprints import file_digest, fingerprint
from core.workspace.attendance_medium import archive_index, compare_ocr_readings, load_receipt
from core.workspace.attendance_preview import build_preview
from core.workspace.attendance_queue import run_pass
from test_attendance_preview import workspace_fixture


def archive_fixture(tmp, source):
    raw = json.loads(source.read_bytes())
    layout = raw['layout']['pages'][0]
    digest = raw['extraction']['source_sha256']
    root = tmp/'medium'
    root.mkdir()
    row = dict(sha256=digest,physical_page=1,aliases=[dict(lot='lot')])
    manifest = root/'manifest.jsonl.gz'
    manifest.write_bytes(gzip.compress((json.dumps(row)+'\n').encode()))
    scope = dict(manifest_sha256=file_digest(manifest),decisions={f'{digest}-1':dict(scope='eligible')})
    (root/'kaggle-plan-b').mkdir()
    (root/'kaggle-plan-b/review-exclusion-20261228.json').write_text(json.dumps(scope))
    layout = dict(layout,rotation_ccw=0)
    # Bind to the original, unmodified layout, not the normalized new one.
    old = raw['layout']['pages'][0]
    producer = dict(model='fixture')
    rec = dict(schema='nursind.diagnostic_page_ocr.v1',pdf_sha256=digest,physical_page=1,
               input_manifest_row_sha256=fingerprint(row),producer=producer,producer_sha256=fingerprint(producer),
               binding=dict(current_review_evidence=False,geometry=dict(layout_revision=fingerprint(old))),
               frame=dict(rotation_ccw=0,oriented_points=[595,842],layout_revision=fingerprint(old),original_rgb_sha256='a'*64),
               layout=dict(pages=[layout]))
    rec['receipt_sha256'] = fingerprint(rec)
    path = root/'pages'/digest/'00001.json.gz'
    path.parent.mkdir(parents=True)
    path.write_bytes(gzip.compress(json.dumps(rec).encode()))
    return root,path,old,digest


def test_medium_to_effective_preview_and_resume_without_repeating_ocr(tmp_path):
    ws,doc,ref,source = workspace_fixture(tmp_path)
    root,path,old,digest = archive_fixture(tmp_path,source)
    receipt = path.read_bytes()
    before = ws.page('lot',ref)
    result,_ = build_preview(ws.path,'lot',doc,[ref],medium_archive=root)
    assert result['pages'][0]['delta']['after']==4
    assert result['pages'][0]['medium_delta'] is not None
    assert result['medium'][ref]['previous_layout']==fingerprint(old)
    assert path.read_bytes()==receipt and ws.page('lot',ref)==before
    report,_ = run_pass(ws.path,root,limit=1)
    assert report['processed']==1
    again,_ = run_pass(ws.path,root,limit=1)
    assert again['processed']==0 and again['reused']==1


def test_receipt_rejects_reviewed_and_tampered_layout(tmp_path):
    _,_,_,source = workspace_fixture(tmp_path)
    root,path,old,digest = archive_fixture(tmp_path,source)
    index = archive_index(root)
    with pytest.raises(ValueError,match='protected'):
        load_receipt(index,digest,1,'lot',old,reviewed=True)
    rec = json.loads(gzip.decompress(path.read_bytes()))
    rec['layout']['pages'][0]['words'][0]['text']='changed'
    path.write_bytes(gzip.compress(json.dumps(rec).encode()))
    with pytest.raises(ValueError,match='invalid'):
        load_receipt(index,digest,1,'lot',old)


def test_inactive_review_still_protects_medium_page(tmp_path):
    ws,doc,ref,source = workspace_fixture(tmp_path)
    root,_,_,_ = archive_fixture(tmp_path,source)
    with sqlite3.connect(ws.path) as db:
        db.execute('insert into sources values(?,?,?,?,?,?,?)',
                   ('historical-review','lot',ref,'review','fixture','{}',0))
    with pytest.raises(ValueError,match='protected'):
        build_preview(ws.path,'lot',doc,[ref],medium_archive=root)


def _reading(clocks, offset=0, period="text"):
    words, lines, events, links, dates = [], [], [], {}, []
    for pos, (x, y, day, sign, clock) in enumerate(clocks):
        index = offset + pos
        line = f"line{index}"
        words.append(dict(word_index=index, line_id=line, text=sign+clock,
                          x0=x, x1=x+24, y0=y, y1=y+10))
        lines.append(dict(line_id=line, word_indices=[index]))
        stamp = f"2023-02-{day:02d}"
        dates.append(dict(line_id=line, date=stamp, weekday_mismatch=False))
        links[line] = dict(line_id=line)
        events.append(dict(event_id=line, event_ts=stamp+" "+clock+":00", event_kind=sign,
                           event_time_hhmm=clock, source_line_id=line, source_page_no=1,
                           source_event_ref=f"input#p1:line={line}:w0"))
    layout = dict(page_no=1, words=words, lines=lines, width=600, height=800)
    evidence = dict(layout_revision=fingerprint(layout), source_digest="a"*64,
                    row_dates=dates, event_row_links=links)
    return layout, events, dict(page_no=1, year_month_source=period,
                                events_extracted=len(events), _evidence=evidence)


def _compare(first, second):
    proof = dict(previous_layout=fingerprint(first[0]), layout=fingerprint(second[0]))
    return compare_ocr_readings(first, second, proof)


def test_ocr_readings_pair_location_not_word_index_and_preserve_repeated_cells():
    first = _reading([(40, 30, 2, "E", "08:00"), (100, 30, 2, "E", "08:00"),
                      (160, 30, 2, "U", "14:00")])
    second = _reading([(161, 30, 2, "U", "14:00"), (41, 31, 2, "E", "08:00")], 70)
    before = fingerprint([first, second])
    result = _compare(first, second)
    assert fingerprint([first, second]) == before
    assert result["status"] == "DIAGNOSTIC_ONLY"
    assert len(result["shared"]) == 2 and not result["held"]
    assert result["additions"] == ["input#p1:line=line1:w0"]


@pytest.mark.parametrize("day,sign,time", [(3, "E", "08:00"), (2, "U", "08:00"), (2, "E", "08:08")])
def test_ocr_readings_hold_both_sides_of_a_conflict(day, sign, time):
    result = _compare(_reading([(40, 30, 2, "E", "08:00")]),
                      _reading([(41, 30, day, sign, time)], 70))
    assert result["conflicts"] == ["input#p1:line=line70:w0"]
    assert list(result["held"].values()) == ["conflicting_cell"]
    assert not result["additions"]


def test_ocr_readings_hold_ambiguous_multiplicity_and_filename_dates():
    first = _reading([(40, 30, 2, "E", "08:00"), (44, 30, 2, "E", "08:02")])
    result = _compare(first, _reading([(41, 30, 2, "E", "08:00")], 70))
    assert len(result["held"]) == 2 and not result["shared"] and not result["additions"]
    first = _reading([(40, 30, 2, "E", "08:00")])
    result = _compare(first, _reading([(85, 30, 2, "E", "08:00")], 70))
    assert list(result["held"].values()) == ["unpaired_repeat"]
    first[2]["year_month_source"] = "filename"
    result = _compare(first, _reading([(85, 30, 2, "U", "12:45")], 70))
    assert list(result["held"].values()) == ["unproven_date"]


def test_ocr_readings_reject_unbound_links_and_geometry():
    first = _reading([(40, 30, 2, "E", "08:00")])
    second = _reading([(41, 30, 2, "E", "08:00")], 70)
    second[2]["_evidence"]["source_digest"] = "b"*64
    with pytest.raises(ValueError, match="incompatible_ocr_frames"):
        _compare(first, second)
    second[2]["_evidence"]["source_digest"] = "a"*64
    second[0]["rotation_ccw"] = 90
    with pytest.raises(ValueError, match="incompatible_ocr_frames"):
        _compare(first, second)
    del second[0]["rotation_ccw"]
    second[1][0]["source_event_ref"] = "input#p1:line=line70:w2"
    with pytest.raises(ValueError, match="unbound_word"):
        _compare(first, second)
    first[0]["words"][0]["y1"] = 900
    with pytest.raises(ValueError, match="invalid_ocr_geometry"):
        _compare(first, second)
