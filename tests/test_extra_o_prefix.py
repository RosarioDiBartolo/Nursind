"""Frozen OCR regression: an extra letter O after an intact E/U marker."""
from copy import deepcopy

import pytest
from core.events.extraction.parsers.explicit_punches import ExplicitPunchesEngine, EXTRA_O_NORMALIZATION
from core.semantic.parser_compatibility import SELECTORS
from tests.test_structural_engines import document, punches
from tests.test_punch_column_geometry import _parse, _evidence


def fixture(token="UO07:29", confidence=40, peers=("U07:20", "U07:21"), x=60):
    d = document([[(10, "17"), (25, "Lu"), (60, peers[0])],
                  [(10, "18"), (25, "Ma"), (60, peers[1])],
                  [(10, "19"), (25, "Me"), (x, token)]])
    if confidence is not None:
        d["layout"]["pages"][0]["words"][-1]["confidence"] = confidence
    return d


@pytest.mark.parametrize("token", ["UO07:29", "Uo07:29"])
def test_extra_o_is_recovered_in_proven_lane(token):
    d = fixture(token); prior = deepcopy(d)
    rows = ExplicitPunchesEngine().parse_document(d)
    assert punches(rows) == [(17,"U","07:20"),(18,"U","07:21"),(19,"U","07:29")]
    event = rows[-1].events[0]
    assert event.event_raw == token and event.normalized_from == token
    assert event.normalization_kind == EXTRA_O_NORMALIZATION
    assert event.source_word_start == event.source_word_end == 2
    assert event.source_bbox_x0 == 60 and event.source_bbox_x1 == 70
    evidence = _evidence(d)
    assert evidence["punches"][-1]["normalization_kind"] == EXTRA_O_NORMALIZATION
    events, page = _parse(d)
    assert len(events) == page["candidate_punches"] == 3
    assert d == prior


@pytest.mark.parametrize("kwargs", [dict(confidence=None), dict(confidence=65), dict(x=200),
    dict(peers=("U07:20", "E07:21")), dict(peers=("UO07:20","UO07:21")),
    dict(token="Ãƒâ€šÃ‚Â£07:29"), dict(token="U007:29"), dict(token="UO0729"),
    dict(token="UO07:79"), dict(token="UO17:29"), dict(token="UO07:29X")])
def test_extra_o_not_inferred_without_precise_proof(kwargs):
    d = fixture(**kwargs)
    rows = ExplicitPunchesEngine().parse_document(d)
    assert all(e.event_pattern != "explicit_punches:extra_o_prefix" for row in rows for e in row.events)
    assert not any(e.get("normalization_kind") == EXTRA_O_NORMALIZATION for e in _evidence(d)["punches"])


def test_selector_includes_exact_raw_family_even_high_confidence():
    assert SELECTORS["explicit_extra_o.v1"](fixture(confidence=99)["layout"]["pages"][0])
    assert SELECTORS["d11_lecco_continuation_short_date_extra_o.v1"](fixture()["layout"]["pages"][0])
    assert not SELECTORS["explicit_extra_o.v1"](fixture(token="Ãƒâ€šÃ‚Â£07:29")["layout"]["pages"][0])


def test_extra_o_declaration_requires_exact_protected_additions():
    from core.events.extraction.versioning import new_run, parser_config
    from core.pipeline.fingerprints import fingerprint
    from core.semantic.parser_compatibility import choose_patch
    prior = dict(new_run(parser_config(5)),status="complete")
    current = dict(prior)
    current.update(parser_version="different", code_fingerprint="a"*64)
    descriptor = {k: current[k] for k in ('parser_version','code_fingerprint','calendar_year','engines')}
    current['parser_fingerprint'] = fingerprint([descriptor,current['config']])
    patch = dict(schema="nursind.parser_patch.v1",id="extra-o",selector="explicit_extra_o.v1",scope="page",
                 **{"from":prior['parser_fingerprint'],"to":current['parser_fingerprint']},
                 hold=dict(workspace_revision=1,generation="x",pages={},expected_ready_added=1))
    assert choose_patch([patch],prior,current)[0] is None
    proof=dict(source_digest="b"*64,layout_revision="c"*64,
               events={"event:"+"a"*64:dict(new_ts="2024-06-17 07:21:00",time="07:21",direction="U",anchor_digest="d"*64)})
    patch['hold']['additions']={"fixture#p1":proof}
    assert choose_patch([patch],prior,current)[0] == patch


def test_protected_additions_reject_existing_ordinal_reassignment():
    from core.workspace.parsed import _check_hold_result
    ref = "fixture#p1"
    previous_id = "event:" + "a"*64
    added_id = "event:" + "b"*64
    prior = {(ref,previous_id):("2024-06-17 20:52:00","E","20:52")}
    safe = dict(prior)
    safe[(ref,added_id)] = ("2024-06-17 08:08:00","U","08:08")
    swapped = {(ref,previous_id):safe[(ref,added_id)],(ref,added_id):prior[(ref,previous_id)]}
    proof = dict(source_digest="c"*64,layout_revision="d"*64,
                 events={added_id:dict(new_ts="2024-06-17 08:08:00",time="08:08",direction="U",anchor_digest="f"*64)})
    hold = dict(workspace_revision=1,generation="x",pages={},expected_ready_added=1,additions={ref:proof})
    sources = {("s","payload")}
    _check_hold_result((prior,sources),(safe,sources),hold)
    with pytest.raises(ValueError):
        _check_hold_result((prior,sources),(swapped,sources),hold)


def test_extra_o_first_in_row_does_not_change_original_event_ordinal():
    d = document([[(10,"17"),(25,"Lu"),(60,"U07:20")],
                  [(10,"18"),(25,"Ma"),(60,"U07:21")],
                  [(10,"19"),(25,"Me"),(60,"UO07:29"),(120,"E20:52")]])
    before, _ = _parse(d)
    d["layout"]["pages"][0]["words"][-2]["confidence"] = 40
    after, _ = _parse(d)
    previous = {e['event_id']:(e['event_ts'],e['event_kind'],e['event_time_hhmm'],e['source_event_ref']) for e in before}
    new = {e['event_id']:(e['event_ts'],e['event_kind'],e['event_time_hhmm'],e['source_event_ref']) for e in after}
    assert {k:new[k] for k in previous} == previous
    assert len(new.keys()-previous.keys()) == 1
    assert next(new[k] for k in new.keys()-previous.keys())[:3] == ('2024-06-19 07:29:00','U','07:29')
