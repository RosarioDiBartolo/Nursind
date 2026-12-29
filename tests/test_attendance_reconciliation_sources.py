import pytest

from core.pipeline.fingerprints import fingerprint
from core.workspace.attendance_reconciliation_sources import bind_unchanged_calendar, compare_readings, link_row


def event(source, i=1, clock="07:00", slot=1):
    return dict(id=f"{source}-{i}", source_id=source, date_bound=True, aligned_slot=slot,
                literal=["2023-02-01", clock, "E"], line_id="L", tokens=[dict(index=i)])


def test_joint_repeat_preserves_baseline_and_deduplicates_copies():
    a, b = event("B"), event("C", 3)
    readings = dict(B=[a], C=[b], alias=[a])
    decisions, additions = compare_readings("page", [], readings)
    assert len(additions) == len(decisions) == 1
    assert len(decisions[0]["reading_witnesses"]) == 2
    assert compare_readings("page", [], dict(C=[b], B=[a])) == (decisions, additions)
    repeated, more = compare_readings("page", additions, readings)
    assert not more and repeated[0]["reason_code"] == "already_present"
    assert repeated[0]["eligibility"] == "HOLD"


@pytest.mark.parametrize("other,reason", [
    (event("C", clock="07:01"), "source_conflict"),
    (event("C", slot=2), "documentary_duplicate_event"),
    (event("B", 2), "documentary_duplicate_event"),
    (dict(event("C"), date_bound=False), "insufficient_evidence"),
])
def test_competing_witnesses(other, reason):
    rows, additions = compare_readings("page", [], dict(B=[event("B")], C=[other]))
    assert not additions and {r["reason_code"] for r in rows} == {reason}


def test_unbound_slots_are_not_independent_and_alias_holds():
    a, b = event("B", slot=None), event("C", slot=None)
    rows, additions = compare_readings("page", [], dict(B=[a], C=[b]))
    assert not additions and rows[0]["reason_code"] == "unverified_alignment"
    assert not compare_readings("page", [], dict(B=[a]), blocked="alias_unresolved")[1]


def test_rejected_token_cannot_return_with_changed_slot_id_or_derived_frame():
    rejected = [dict(event("C", 53), rejection="pair_excluded")]
    changed = dict(event("derived", 53, slot=2), original_source="C")
    with pytest.raises(ValueError, match="rejected_occurrence"):
        compare_readings("page", [], dict(DC=[changed]), rejected=rejected)


def test_local_link_requires_bound_frame_and_line_and_preserves_no_cell():
    row = dict(line_id="L", word_indices=[1], physical_row_id="r", date_bound=False,
               search_ids=["s"], reference_ids=["gap"], fragment_ids=[])
    page = dict(identity=dict(layout_revision="B"), hypotheses=dict(rows=[row]),
                searches=[dict(search_id="s", physical_row_id="r", cell=None)], signature="sig")
    result = link_row(page, event("B"))
    assert not result["bound"] and not result["cells"] and result["gaps"] == ["gap"]
    with pytest.raises(ValueError, match="unbound_reading"):
        link_row(page, event("C"))
    with pytest.raises(ValueError, match="unbound_row"):
        link_row(page, event("B", 2))
    page["searches"].clear()
    with pytest.raises(ValueError, match="unbound_search"):
        link_row(page, event("B"))


def test_existing_slot_cannot_be_replaced_by_another_reading():
    rows, additions = compare_readings("page", [event("B")], dict(C=[event("C", clock="08:00")]))
    assert not additions
    assert {r["reason_code"] for r in rows} == {"source_conflict", "removal_rejected"}


def test_reused_parse_binds_the_original_calendar_without_mutating_the_control():
    layout = dict(words=[dict(word_index=0, line_id="L", text="ME"),
                         dict(word_index=1, line_id="L", text="07:00")])
    source = fingerprint(layout)
    e = dict(event(source), original_source=source, date_bound=False,
             tokens=[dict(index=1, raw="07:00")])
    probe = dict(edits=[], rows={"L": dict(index=0, inferred="2023-02-01")})
    assert bind_unchanged_calendar([e], layout, probe)[0]["date_bound"]
    assert not e["date_bound"]
    assert not bind_unchanged_calendar([e], layout, dict(probe, rows={}))[0]["date_bound"]
    with pytest.raises(ValueError, match="edited_layout"):
        bind_unchanged_calendar([e], layout, dict(probe, edits=[1]))
    with pytest.raises(ValueError, match="unbound_reading"):
        bind_unchanged_calendar([e], dict(layout, page_no=2), probe)
    with pytest.raises(ValueError, match="unbound_clock"):
        bind_unchanged_calendar([dict(e, tokens=[dict(index=1, raw="07:01")])], layout, probe)
