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


def test_column_ocr_label_and_printed_card_marker_keep_numeric_time():
    d=document([[(10,'Giorno'),(90,'Ent-l'),(130,'Usc-l'),(180,'Totale')],
                [(10,'17'),(28,'Lu'),(90,'07:15o'),(130,'14:20o'),(180,'07:05')]])
    _,rows,_=reconcile(d)
    assert punches(rows)==[(17,'E','07:15'),(17,'U','14:20')]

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


def test_compact_terminal_suffix_preserves_valid_exit():
    d = document([[(10,"17"),(28,"Lu"),(175.2,"U2342-003")]])
    _, rows, _ = reconcile(d)
    events = [e for row in rows for e in row.events]
    assert [(e.event_kind,e.event_time_hhmm,e.event_raw) for e in events] == [
        ("U","23:42","U2342-003")]
    assert events[0].source_word_start == 2

def test_accounting_clock_shapes_are_not_unresolved_punch_candidates():
    from core.events.extraction.page_evidence import analyze_page
    d = document([
        [(10,"17"),(28,"Lu"),(128,"E0800"),(175,"U1512"),
         (443.301,"06.00"),(472.101,"07.12"),(507.301,"01.12")],
        [(10,"18"),(28,"Ma"),(443.301,"06.00"),(472.101,"06.00")],
    ])
    layout = d["layout"]["pages"][0]
    evidence = analyze_page(layout,d["document"]["full_text"])
    assert [(p["direction"],p["time"]) for p in evidence["punches"]] == [
        ("E","08:00"),("U","15:12")]
    assert not evidence["uncertain"]
    assert evidence["signals"]["unclassified_clock_signals"] == 5

def test_separated_eu_words_and_date_fragment_on_same_baseline():
    from core.events.extraction.page_evidence import analyze_page
    d = document([[(10,"17"),(25,"Lu")]])
    layout = d["layout"]["pages"][0]
    # The source fragment has the coordinates reported in the inspector.
    # Its date is represented by a separate left-hand physical line.
    for w in layout["words"]:
        w.update(y0=545.332,y1=553.332)
    coordinates = [
        ("E",128.15,132.638),("13:40",134.84,155.104),
        ("U",167.56,172.8),("21:05",174.61,194.874),
    ]
    indices = []
    for token,x0,x1 in coordinates:
        indices.append(len(layout["words"]))
        layout["words"].append(dict(text=token,word_index=indices[-1],
                                    x0=x0,x1=x1,y0=545.332,y1=553.332))
    # Deliberately scrambled reading order: geometry, not raw text, proves the pairs.
    layout["lines"].append(dict(line_id="p1_l34",text="13:40 E 21:05 U",word_indices=indices))
    d["document"]["full_text"] += "\n13:40 E 21:05 U"
    _, rows, _ = reconcile(d)
    assert punches(rows) == [(17,"E","13:40"),(17,"U","21:05")]
    events = [e for row in rows for e in row.events]
    assert [(e.line.line_id,e.source_word_start,e.source_word_end) for e in events] == [
        ("p1_l34",0,1),("p1_l34",2,3)]
    evidence = analyze_page(layout,d["document"]["full_text"])
    assert [(p["direction"],p["time"]) for p in evidence["punches"]] == [
        ("E","13:40"),("U","21:05")]
    assert any(r["line_id"]=="p1_l34" for r in evidence["rows"])
    result, output, *_ = parse_document_pages(
        document=d,source_context={"source_doc_json":"fixture.json"},
        source_path=Path("fixture.pdf"),max_unmatched_examples_per_file=5)
    assert [(e["event_kind"],e["event_ts"]) for e in output] == [
        ("E","2024-06-17 13:40:00"),("U","2024-06-17 21:05:00")]

def test_bare_day_numbers_require_label_and_sequence():
    d = document([
        [(10,"Giorno"),(128,"Timbrature")],
        [(10,"17"),(128,"E0800")],
        [(10,"18"),(128,"U1512")],
        [(10,"19"),(128,"E1340")],
    ],title="Rilevazione del mese di giugno 2024")
    _, rows, _ = reconcile(d)
    assert punches(rows)==[(17,"E","08:00"),(18,"U","15:12"),(19,"E","13:40")]

def test_unanchored_explicit_pair_is_not_assigned_an_invented_day():
    from core.events.extraction.page_evidence import analyze_page,validate_page
    d = document([[(128,"E"),(140,"13:40")]])
    _, rows, _ = reconcile(d)
    assert not punches(rows)
    evidence = analyze_page(d["layout"]["pages"][0],d["document"]["full_text"])
    validate_page(evidence,rows,[],"error_unrecognized_page")
    assert not evidence["punches"]
    assert evidence["uncertain"][0]["reason"] == "unrecognized_daily_row"


def test_compact_wrapped_punches_inherit_previous_printed_day_and_keep_source():
    from core.events.extraction.parsers.explicit_punches import ExplicitPunchesEngine
    for tokens, expected in (
        ([(40, "e1645-00REP"), (90, "E1943-0040")], [("E", "16:45"), ("E", "19:43")]),
        ([(40, "E2002")], [("E", "20:02")]),
        ([(40, "U2114-00REP")], [("U", "21:14")]),
    ):
        d = document([
            [(10, "17 Lu"), (40, "E0800"), (90, "U1400")],
            tokens,
            [(10, "18 Ma"), (40, "E0755"), (90, "U1410")],
        ])
        rows = ExplicitPunchesEngine().parse_document(d)
        events = [e for row in rows for e in row.events if e.line.line_id == "p1_l2"]
        assert [(e.day, e.event_kind, e.event_time_hhmm) for e in events] == [
            (17, kind, clock) for kind, clock in expected]
        assert [e.source_word_start for e in events] == list(range(len(tokens)))
        assert [e.source_bbox_x0 for e in events] == [x for x, _ in tokens]
        _, reconciled, _ = reconcile(d)
        assert [(e.day, e.event_kind, e.event_time_hhmm)
                for row in reconciled for e in row.events if e.line.line_id == "p1_l2"] == [
            (17, kind, clock) for kind, clock in expected]


def test_wrapped_compact_punch_not_inherited_across_missing_day_or_summary():
    from core.events.extraction.parsers.explicit_punches import ExplicitPunchesEngine
    for rows in (
        [[(10, "17 Lu"), (40, "E0800")],
         [(40, "E2002")],
         [(10, "19 Me"), (40, "E0755")]],
        [[(10, "17 Lu"), (40, "E0800")],
         [(10, "Totale")],
         [(40, "E2002")],
         [(10, "18 Ma"), (40, "E0755")]],
        [[(10, "17 Lu"), (40, "E0800")],
         [(40, "E2002")]],
    ):
        parsed = ExplicitPunchesEngine().parse_document(document(rows))
        assert not any(e.event_time_hhmm == "20:02" for row in parsed for e in row.events)


def test_trailing_zero_card_marker_requires_observed_punch_slot_and_daily_row():
    from core.events.extraction.page_evidence import analyze_page
    d = document([[(10,"Giorno"),(70,"Ent1"),(110,"Usc1"),(150,"Totale")],
                  [(10,"17"),(28,"Lu"),(70,"07:060"),(110,"14:00"),(150,"06:570")],
                  [(10,"18"),(28,"Ma"),(70,"29:990"),(110,"06:570")],
                  [(10,"Note"),(70,"07:060")]])
    _, rows, _ = reconcile(d)
    assert punches(rows) == [(17,"E","07:06"),(17,"U","14:00"),(18,"U","06:57")]
    normalized = [e for row in rows for e in row.events if e.normalization_kind]
    assert [(e.event_raw,e.normalization_kind) for e in normalized] == [
        ("07:060","ocr_card_marker_zero_suffix"),("06:570","ocr_card_marker_zero_suffix")]
    e = analyze_page(d['layout']['pages'][0], d['document']['full_text'])
    assert [(p['time'],p['direction']) for p in e['punches']] == [("07:06","E"),("14:00","U"),("06:57","U")]
    assert sum(p.get('normalization_kind') == 'ocr_card_marker_zero_suffix' for p in e['punches']) == 2
    no_header = document([[(10,"17"),(28,"Lu"),(70,"07:060"),(110,"06:570")]])
    assert not punches(reconcile(no_header)[1])
    assert not analyze_page(no_header['layout']['pages'][0],no_header['document']['full_text'])['punches']


def test_suffix_duplicate_cell_is_detectable_not_silently_emitted():
    from core.events.extraction.page_evidence import analyze_page, validate_page
    d = document([[(10,"Giorno"),(70,"Ent1"),(110,"Usc1"),(150,"Totale")],
                  [(10,"17"),(28,"Lu"),(65,"07:060"),(76,"07:15"),(110,"14:00")]])
    _, rows, _ = reconcile(d)
    assert punches(rows) == [(17,"E","07:15"),(17,"U","14:00")]
    e = analyze_page(d['layout']['pages'][0], d['document']['full_text'])
    assert len(e['punches']) == 3
    assert any(p.get('normalization_kind') == 'ocr_card_marker_zero_suffix' for p in e['punches'])
    _, events, pages, *_ = parse_document_pages(document=d, source_context={'source_doc_json':'synthetic.json'},
                                               source_path=Path('synthetic.pdf'), max_unmatched_examples_per_file=2)
    assert len(events) == 2
    assert pages[0]['unmatched_punches'] == 1 and pages[0]['review_required']


def test_already_read_o_card_marker_does_not_duplicate_punch():
    d = document([[(10,"Giorno"),(70,"Ent1"),(110,"Usc1"),(150,"Totale")],
                  [(10,"17"),(28,"Lu"),(70,"07:06"),(82,"o"),(110,"14:00O")]])
    assert punches(reconcile(d)[1]) == [(17,"E","07:06"),(17,"U","14:00")]


def test_two_discordant_suffixes_in_one_slot_remain_unmatched():
    from core.events.extraction.page_evidence import analyze_page
    d = document([[(10,"Giorno"),(70,"Ent1"),(110,"Usc1"),(150,"Totale")],
                  [(10,"17"),(28,"Lu"),(65,"07:060"),(76,"07:150"),(110,"14:00")]])
    assert punches(reconcile(d)[1]) == [(17,"U","14:00")]
    e = analyze_page(d['layout']['pages'][0], d['document']['full_text'])
    assert sum(p.get('normalization_kind') == 'ocr_card_marker_zero_suffix' for p in e['punches']) == 2
    _, events, pages, *_ = parse_document_pages(document=d, source_context={'source_doc_json':'synthetic.json'},
                                               source_path=Path('synthetic.pdf'), max_unmatched_examples_per_file=2)
    assert len(events) == 1 and pages[0]['unmatched_punches'] == 2 and pages[0]['review_required']


def test_d9_compact_and_explicit_fragments_only_in_observed_daily_cells():
    from core.events.extraction.page_evidence import analyze_page
    d=document([[(10,'Giorno'),(70,'Ent1'),(110,'Usc1'),(150,'Totale')],
                [(10,'17'),(28,'Lu'),(70,'06550'),(110,'14:00'),(150,'06550')],
                [(10,'18'),(28,'Ma'),(65,'07:'),(76,'050'),(110,'14:00')],
                [(10,'19'),(28,'Me'),(65,'00'),(76,'006'),(110,'14:00')],
                [(10,'20'),(28,'Gi'),(70,'29600'),(110,'14:00')],
                [(10,'Note'),(70,'06550')]])
    _,rows,_=reconcile(d); found=punches(rows)
    assert (17,'E','06:55') in found and (18,'E','07:05') in found
    assert (19,'E','00:00') not in found and (20,'E','29:60') not in found
    normalized=[e for r in rows for e in r.events if e.normalization_kind]
    assert [('06550','ocr_compact_card_marker_zero_suffix'),('07: 050','ocr_split_punch_clock')] == [(e.event_raw,e.normalization_kind) for e in normalized]
    e=analyze_page(d['layout']['pages'][0],d['document']['full_text'])
    assert any(g['reason']=='ambiguous_digit_fragments' for g in e['uncertain'])
    assert any(g['reason']=='unresolved_punch_clock_fragment' and g['text']=='29600' for g in e['uncertain'])
    assert not any(p['text']=='06550' and p['bbox'][0]==150 for p in e['punches'])
    _, _, pages, *_ = parse_document_pages(document=d,source_context={'source_doc_json':'synthetic.json'},
                                            source_path=Path('synthetic.pdf'),max_unmatched_examples_per_file=2)
    assert pages[0]['uncertain_signals'] >= 2 and pages[0]['review_required']
    assert not punches(reconcile(document([[(10,'17'),(28,'Lu'),(70,'06550')]]))[1])


def test_d9_fragment_separated_columns_or_blank_zero_are_not_invented():
    from core.events.extraction.page_evidence import analyze_page
    d=document([[(10,'Giorno'),(70,'Ent1'),(110,'Usc1'),(150,'Totale')],
                [(10,'17'),(28,'Lu'),(70,'07:'),(110,'050')],
                [(10,'18'),(28,'Ma'),(70,'00'),(150,'00')]])
    _,rows,_=reconcile(d)
    assert (17,'E','07:05') not in punches(rows) and (18,'E','00:00') not in punches(rows)
    e=analyze_page(d['layout']['pages'][0],d['document']['full_text'])
    assert not any(g['text']=='00' for g in e['uncertain'])


def test_d9_compact_left_anchor_requires_clean_observed_slot_and_no_crossing():
    from core.events.extraction.page_evidence import analyze_page
    d=document([[(106,'Turno'),(128,'Ent1'),(159,'Usc1'),(190,'Totale')],
                [(10,'17'),(28,'Lu'),(132,'06550'),(159,'14:00')],
                [(10,'18'),(28,'Ma'),(111,'06550'),(159,'14:00')],
                [(10,'19'),(28,'Me'),(132,'06550'),(159,'14:00')]])
    bad=[w for w in d['layout']['pages'][0]['words'] if w['text']=='06550']
    bad[0]['x1']=157; bad[1]['x1']=135; bad[2]['x1']=165
    _,rows,_=reconcile(d)
    assert (17,'E','06:55') in punches(rows)
    assert (18,'E','06:55') not in punches(rows) and (19,'E','06:55') not in punches(rows)
    e=analyze_page(d['layout']['pages'][0],d['document']['full_text'])
    assert sum(x.get('normalization_kind')=='ocr_compact_card_marker_zero_suffix' for x in e['punches'])==1
