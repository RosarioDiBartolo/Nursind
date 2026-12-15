"""Opposite directions at one minute are not temporal integration conflicts."""
from core.integration.service import event_key, protected_times
from core.integration.validation import incompatible, parser_status


DAY = "2020-11-12"


def proposal(direction, target, word=None):
    evidence = dict(line_id="line1", time="07:30", direction=direction)
    if word is not None:
        evidence["word_index"] = word
    return dict(page_ref="page1", source_file_id="card", kind="event",
                target=target, line="line1", date=DAY, time="07:30",
                direction=direction, evidence=evidence)


def test_global_legacy_index_distinguishes_entry_and_exit():
    record = dict(source_employee="Test", source_file_id="card")
    pages = {"page2": {"page": record, "protected_events": [
        dict(event_ts=DAY+" 07:30:00", event_kind="E")]}}
    times = protected_times(pages)
    assert times.get(event_key(record, proposal("E", "first"))) == {"page2"}
    assert event_key(record, proposal("U", "second")) not in times


def test_same_minute_legacy_proposals_only_conflict_for_same_direction_or_anchor():
    entry = proposal("E", "first", 2)
    assert not incompatible(entry, proposal("U", "second", 5))
    assert incompatible(entry, proposal("E", "second", 5))
    assert incompatible(entry, proposal("U", "second", 2))
    assert incompatible(entry, proposal("U", "first", 5))


def test_parser_protection_distinguishes_time_from_explicit_anchor(monkeypatch):
    # Isolate temporal/anchor protection from the separately tested admission policy.
    monkeypatch.setattr("core.integration.validation.materialization_allowed", lambda *_: True)
    record = dict(source_file_id="card")
    target = dict(kind="event", evidence={})
    view = dict(page=record, period="2020-11",
                row_dates={"line1": {"date": DAY}}, targets={"first": target, "second": target},
                protected_events=[dict(event_ts=DAY+" 07:30:00", event_kind="E",
                    event_time_hhmm="07:30", source_event_ref="page1:w2", source_line_id="line1")])
    assert parser_status(proposal("U", "second", 5), view) == "active"
    assert parser_status(proposal("U", "second"), view) == "active"
    assert parser_status(proposal("U", "second", 2), view) == "conflicting"
    assert parser_status(proposal("E", "first", 2), view) == "redundant"
