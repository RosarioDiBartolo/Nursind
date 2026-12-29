from core.events.extraction.parsers.column_punches import ColumnPunchesEngine
from tests.test_structural_engines import document
from core.parsing import parse_day_header


def test_doubled_day_and_weekday_do_not_move_events_to_the_eleventh_or_twenty_second():
    assert parse_day_header("0011 DDoo 8,00p") == (1, "DO")
    assert parse_day_header("0022 DDoo 8,00p") == (2, "DO")
    assert parse_day_header("11 Do 8,00p") == (11, "DO")
    assert parse_day_header("22 Do 8,00p") == (22, "DO")


def parse(*rows):
    header = [(0, "Data"), (55, "Ent-1"), (95, "Usc-1"), (135, "Ent-2"),
              (175, "Usc-2"), (230, "Calc"), (270, "Cont.")]
    doc = document([header, *rows])
    return [event for row in ColumnPunchesEngine().parse_document(doc) for event in row.events]


def test_observed_card_cells_keep_markers_and_skip_empty_columns():
    events = parse(
        [(0, "10"), (20, "Lu"), (55, "20,00p")],
        [(0, "11"), (20, "Ma"), (95, "8,00p"), (135, "14,29i"), (175, "16,40i")],
        [(0, "12"), (20, "Me"), (55, "6,46"), (95, "14,18"),
         (135, "14,30a"), (175, "17,45a!"), (230, "3,15p")],
        [(0, "13"), (20, "Gi"), (55, "14,41B"), (95, "15,27s")],
    )
    assert [(e.event_kind, e.event_time_hhmm) for e in events] == [
        ("E", "20:00"), ("U", "08:00"), ("E", "14:29"), ("U", "16:40"),
        ("E", "06:46"), ("U", "14:18"), ("E", "14:30"), ("U", "17:45"),
        ("E", "14:41"), ("U", "15:27")]
    assert events[7].normalized_from == events[7].event_raw == "17,45a!"


def test_qualified_cells_never_replace_a_clock_or_resolve_competing_values():
    events = parse(
        [(0, "10"), (20, "Lu"), (55, "8,00"), (56, "8,01p"), (95, "26,71p")],
        [(0, "11"), (20, "Ma"), (55, "8,00a"), (56, "8,01a"), (95, "12,00pm")],
        [(0, "12"), (20, "Me"), (75, "12,30p"), (230, "6,30i")],
    )
    assert [event.event_raw for event in events] == ["8,00"]


def test_unknown_marker_is_not_a_direction_or_a_reason_to_drop_a_clock():
    events = parse([(0, "11"), (20, "Ma"), (95, "12,00z"), (135, "13,01Fw!")])
    assert [(e.event_kind, e.event_time_hhmm) for e in events] == [("U", "12:00"), ("E", "13:01")]


def test_same_minute_in_different_columns_keeps_both_directions():
    events = parse([(0, "10"), (20, "Lu"), (95, "14,34"), (135, "14,34a")])
    assert [(e.source_slot, e.event_kind, e.event_time_hhmm) for e in events] == [
        ("usc_1", "U", "14:34"), ("ent_2", "E", "14:34")]


def test_column_does_not_reverse_an_explicit_exit():
    assert not parse([(0, "10"), (20, "Lu"), (43, "U"), (55, "07:11")],
                     [(0, "11"), (20, "Ma"), (43, "U"), (55, "07:11p")])
