"""Contract tests for the three structural engines and mixed-page reconciliation."""
from pathlib import Path
from core.events.extraction.parsers import load_parsers
from core.events.extraction.parser_comparison import choose_page_parser
from core.events.extraction.page_analysis import parse_document_pages

def document(rows, title="Giugno 2024"):
    words, lines = [], [{"line_id":"p1_l0","text":title,"word_indices":[]}]
    for n, items in enumerate(rows,1):
        indices = []
        for x, token in items:
            indices.append(len(words))
            words.append(dict(word_index=len(words),text=token,x0=x,x1=x+10,
                              y0=n*16,y1=n*16+12))
        lines.append(dict(line_id=f"p1_l{n}",text=" ".join(t for _,t in items),word_indices=indices))
    layout = dict(page_no=1,width=595,height=842,lines=lines,words=words)
    return {"document":{"full_text":"\n".join(l["text"] for l in lines),"page_count":1},
            "layout":{"pages":[layout]}}

def reconcile(d):
    layout = d.get("layout",{}).get("pages",[None])[0]
    return choose_page_parser(d,layout,d["document"]["full_text"],1,load_parsers()[0],[],None)

def punches(rows):
    return [(e.day,e.event_kind,e.event_time_hhmm) for row in rows for e in row.events]

def test_registry_has_exactly_three_engines():
    assert {p.parser_id for p in load_parsers()} == {
        "explicit_punches","column_punches","movement_list"
    }

def test_delimited_daily_row_continuation_and_accounting_clock():
    d = document([
        [(10,"Data"),(35,"Turno"),(70,"Ent1"),(110,"Usc1"),(150,"Totale")],
        [(10,"17"),(28,"Lu!B15!"),(70,"8,00"),(110,"12,00"),(150,"04,00")],
        [(10,"!"),(28,"!"),(70,"1_3_,_0_0_M"),(110,"15,12"),(150,"02,12")],
        [(10,"18"),(28,"Ma"),(110,"14,10"),(150,"06,10")],
    ])
    _, rows, _ = reconcile(d)
    assert punches(rows) == [(17,"E","08:00"),(17,"U","12:00"),
                             (17,"E","13:00"),(17,"U","15:12"),(18,"U","14:10")]

def test_same_anchor_agreement_and_complementary_column_event():
    d = document([
        [(10,"Giorno"),(70,"Ent1"),(110,"Usc1"),(150,"Totale")],
        [(10,"17"),(28,"Lu"),(70,"E08:00"),(110,"15:12"),(150,"07:12")],
    ])
    _, rows, comparison = reconcile(d)
    assert punches(rows) == [(17,"E","08:00"),(17,"U","15:12")]
    assert not comparison["disagreement"]
    assert any(len(item["engines"]) == 2 for item in comparison["accepted"])

def test_direction_conflict_is_not_emitted():
    d = document([
        [(10,"Giorno"),(70,"Ent1"),(110,"Usc1")],
        [(10,"17"),(28,"Lu"),(70,"U08:00"),(110,"15:12")],
    ])
    _, rows, comparison = reconcile(d)
    assert punches(rows) == [(17,"U","15:12")]
    assert comparison["disagreement"]
    assert comparison["anchor_conflicts"]

def test_no_column_evidence_means_no_invented_directions():
    d = document([[(10,"17"),(28,"Lu"),(70,"08:00"),(110,"15:12")]])
    _, rows, _ = reconcile(d)
    assert not punches(rows)

def test_movement_with_complete_date():
    d = document([[(10,"17/06/2024"),(80,"08:00"),(120,"Entrata")]])
    _, rows, _ = reconcile(d)
    assert punches(rows) == [(17,"E","08:00")]
    assert rows[0].printed_date.isoformat() == "2024-06-17"

def test_page_checkpoint_skips_engines_after_final_page_is_cached(tmp_path, monkeypatch):
    d = document([[(10,"17"),(28,"Lu"),(70,"E08:00"),(110,"U15:12")]])
    kwargs = dict(document=d, source_context={"source_doc_json":"fixture.json"},
                  source_path=Path("fixture.pdf"),max_unmatched_examples_per_file=5,
                  checkpoint_dir=tmp_path)
    first, events, *_ = parse_document_pages(**kwargs)
    assert len(events) == 2
    def forbidden(*args, **kwargs):
        raise AssertionError("checkpoint should bypass engine execution")
    monkeypatch.setattr("core.events.extraction.page_analysis.choose_page_parser",forbidden)
    second, reused, *_ = parse_document_pages(**kwargs)
    assert events == reused
    assert second["pages_checkpoint_reused"] == 1
