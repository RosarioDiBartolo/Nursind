"""Conservative weekday-first day/month column grid regression."""
from copy import deepcopy

from core.events.extraction.page_evidence import analyze_page
from core.events.extraction.parsers.column_punches import ColumnPunchesEngine
from core.semantic.parser_compatibility import SELECTORS
from tests.test_structural_engines import document
from tests.test_punch_column_geometry import _parse


TITLE = [(10, "Stampa marcature + ore del periodo 01/06/2024 - 30/06/2024")]
HEADER = [(10,"Giorno"), *[(80+35*i, name+str(i//2+1)) for i,name in enumerate(("Ent.","Usc.")*4)], (370,"Ore"),(400,"presenza")]
ROWS = [[(10,"sab"),(24,"01/06"),(80,"07:12"),(115,"14:21"),(370,"07:00")],
        [(10,"dom"),(24,"02/06"),(80,"19:35+")],
        [(10,"lun"),(24,"03/06"),(115,"07:13$"),(150,"19:15*")],
        [(10,"mar"),(24,"04/06"),(80,"13:42"),(115,"20:00")]]
FOOTER = [[(10,"RIEPILOGO CONTATORI Teorico assenze"),(370,"07:00")]]


def fixture(rows=ROWS,title=TITLE,header=HEADER):
    return document([title,header,*rows,*FOOTER])


def test_calendar_and_geometry_keeps_qualified_tokens_as_gaps():
    d=fixture(); original=deepcopy(d)
    observed=[(r.printed_date.isoformat(),e.event_kind,e.event_time_hhmm) for r in ColumnPunchesEngine().parse_document(d) for e in r.events]
    assert observed==[("2024-06-01","E","07:12"),("2024-06-01","U","14:21"),
                      ("2024-06-04","E","13:42"),("2024-06-04","U","20:00")]
    events,page=_parse(d)
    assert len(events)==4 and page["quality_state"]=="PARTIAL"
    ev=analyze_page(d["layout"]["pages"][0],d["document"]["full_text"],extraction_meta={"has_text_layer":True,"method":"native"})
    assert ev["relevance"]=="attendance" and len(ev["rows"])==4
    assert {(g["text"],g["direction"]) for g in ev["uncertain"] if g["reason"]=="qualified_punch_semantics_unverified"}=={("19:35+","E"),("07:13$","U"),("19:15*","E")}
    assert d==original


def test_invalid_or_inadequate_period_never_guesses_date():
    bad=[fixture(title=[(10,"Stampa marcature")]),
         fixture(title=[(10,"Stampa marcature + ore del periodo 01/06/2024 - 31/07/2024")]),
         fixture(rows=ROWS[:2]),fixture(header=HEADER[:-4])]
    for d in bad:
        assert not [e for row in ColumnPunchesEngine().parse_document(d) for e in row.events]


def test_accounting_summary_control_and_selector():
    d=document(FOOTER); ev=analyze_page(d["layout"]["pages"][0],d["document"]["full_text"],extraction_meta={"has_text_layer":True,"method":"native"})
    assert ev["relevance"]=="non_attendance"
    target=SELECTORS["weekday_short_date_columns.v1"]
    assert target(fixture()["layout"]["pages"][0]);assert not target(d["layout"]["pages"][0]);assert not target(fixture(header=HEADER[:-4])["layout"]["pages"][0])
