from calendar import monthrange
from datetime import date

import pytest
from core.events.extraction.parsers.weekday_only_grid import prove
from core.events.extraction.parsers.structural_rows import daily_rows
from core.events.extraction.parsers.common import iter_preferred_lines
from core.events.extraction.parsers.column_punches import ColumnPunchesEngine
from core.events.extraction.page_analysis import parse_document_pages


def monthly_document(*, omitted=(), bad_day=None, footer=True, title=True, only_accounting=False, year=2023, month=2):
    words=[]; lines=[]
    def line(y, cells):
        indices=[]
        for text,x,width in cells:
            index=len(words);indices.append(index)
            words.append(dict(text=text,x0=x,x1=x+width,y0=y,y1=y+6,word_index=index,confidence=99.0))
        lines.append(dict(line_id=f'p1_l{len(lines)+1}',text=' '.join(c[0]for c in cells),x0=min(c[1]for c in cells),x1=max(c[1]+c[2]for c in cells),y0=y,y1=y+6,word_indices=indices))
    if title:
        months=('GENNAIO','FEBBRAIO','MARZO','APRILE','MAGGIO','GIUGNO','LUGLIO','AGOSTO','SETTEMBRE','OTTOBRE','NOVEMBRE','DICEMBRE')
        line(1,[(months[month-1],10,35),(str(year),55,20),('Cartellino',85,35),('Unico',125,18)])
    else:
        line(1,[('Contabilita',10,45),('2023',65,20)])
    header=[('Giorno',2,14),('Orario',36,18),('Anomalie',62,22)]
    if not only_accounting:
        header += [('Ent1',100,12),('Usc1',130,12),('Ent2',160,12),('Usc2',190,12)]
    header += [('Mensa',220,14),('Totale',250,14)]
    line(20,header)
    weekdays=('lun','mar','mer','gio','ven','sab','dom')
    for day in range(1,monthrange(year,month)[1]+1):
        if day in omitted:
            continue
        d=weekdays[date(year,month,day).weekday()]
        if day==bad_day:
            d='dom' if d!='dom' else 'lun'
        cells=[(d,2,9)] + ([('51139',36,18)] if day<=3 else [])
        if day==1:
            cells += [('06:34l',94,18),('14;01',124,16),('12:25',220,17),('07:27',249,17)]
        elif day==2:
            cells += [('06',94,7),('35',103,7),('14:02t',124,18)]
        elif day==3:
            cells += [('06:3608:50l',94,53)]  # multi-slot fused; do not fabricate either
        line(20+day*10,cells)
    if footer:
        line(30+monthrange(year,month)[1]*10,[('Ultimo',2,14),('calcolo',20,24),('effettuato',48,32),('il',84,6)])
    layout=dict(page_no=1,width=290,height=400,words=words,lines=lines)
    return {'layout':{'pages':[layout]},'document':{'full_text':'\n'.join(l['text']for l in lines)}}


def test_exact_full_calendar_not_printed_and_literal_punch_slots():
    doc=monthly_document(); lines=iter_preferred_lines(doc); proof=prove(lines)
    assert proof and len(proof['rows'])==28
    assert [r[1]for r in daily_rows(lines)]==list(range(1,29))
    assert all(r[3] is None for r in daily_rows(lines))
    rows=ColumnPunchesEngine().parse_document(doc)
    events=[e for r in rows for e in r.events]
    assert [(e.day,e.event_kind,e.event_time_hhmm)for e in events]==[(1,'E','06:34'),(1,'U','14:01'),(2,'E','06:35'),(2,'U','14:02')]
    assert events[0].event_raw=='06:34l' and events[2].event_raw=='06 35' and events[2].source_word_start!=events[2].source_word_end
    assert len(rows)==28


@pytest.mark.parametrize('kwargs',[{'omitted':(9,)},{'bad_day':12},{'footer':False},{'title':False},{'only_accounting':True}])
def test_no_calendar_inference_for_missing_or_accounting_evidence(kwargs):
    doc=monthly_document(**kwargs); assert prove(iter_preferred_lines(doc)) is None


def test_calendar_is_not_clock_coverage(tmp_path):
    doc=monthly_document(); result,events,pages,*_=parse_document_pages(document=doc,source_context={'source_doc_json':'synthetic.json'},source_path=tmp_path/'synthetic.json',max_unmatched_examples_per_file=5)
    page=pages[0]
    assert page['page_kind']=='events_table' and page['review_required']
    assert 'weekday_grid_content_coverage_unverified' in page['quality_reasons']
    assert any(g['reason']=='weekday_grid_merged_clock_cells' for g in page['_evidence']['uncertain'])
    assert all(d['inferred'] and d['raw_date'] is None for d in page['_evidence']['row_date_evidence'])


def append_cell(doc, row, text, x):
    layout=doc['layout']['pages'][0]; line=layout['lines'][row]
    index=len(layout['words'])
    layout['words'].append(dict(text=text,x0=x,x1=x+8,y0=line['y0'],y1=line['y1'],word_index=index,confidence=99))
    line['word_indices'].append(index);line['text']+=' '+text
    line['x1']=max(line['x1'],x+8)


def test_small_accounting_numbers_are_not_day_labels_and_keep_source_tokens():
    doc=monthly_document()
    append_cell(doc,5,'2',275);append_cell(doc,9,'30',275)
    views=iter_preferred_lines(doc)
    assert len(prove(views)['rows'])==28
    assert [r[1] for r in daily_rows(views)]==list(range(1,29))
    events=[e for r in ColumnPunchesEngine().parse_document(doc) for e in r.events]
    assert [(e.day,e.event_kind,e.event_raw) for e in events]==[
        (1,'E','06:34l'),(1,'U','14;01'),(2,'E','06 35'),(2,'U','14:02t')]


@pytest.mark.parametrize('bad',['missing','duplicate','unknown','order','lane','period','footer','ambiguous_title'])
def test_weekday_only_holds_never_fall_back_to_accounting_days(bad,tmp_path):
    from copy import deepcopy
    doc=monthly_document(omitted=(9,) if bad=='missing' else (),footer=bad!='footer')
    append_cell(doc,6,'2',275)
    layout=doc['layout']['pages'][0]
    if bad=='duplicate':layout['lines'].insert(7,deepcopy(layout['lines'][6]))
    if bad in ('unknown','order'):
        line=layout['lines'][7];word=layout['words'][line['word_indices'][0]]
        word['text']='???' if bad=='unknown' else 'dom';line['text']=word['text']
    if bad=='lane':layout['words'][layout['lines'][7]['word_indices'][0]]['x0']=30
    if bad=='period':append_cell(doc,0,'MARZO 2023',180)
    if bad=='ambiguous_title':append_cell(doc,0,'MARZO 2023 Cartellino Unico',180)
    diag={};views=iter_preferred_lines(doc)
    assert prove(views,diagnostics=diag) is None
    assert diag['weekday_only_candidate']
    assert not list(daily_rows(views))
    assert not [e for r in ColumnPunchesEngine().parse_document(doc) for e in r.events]
    _,events,pages,*_=parse_document_pages(document=doc,source_context={'source_doc_json':'synthetic.json'},source_path=tmp_path/'synthetic.json',max_unmatched_examples_per_file=5)
    assert not events
    assert any(g['reason'].startswith('weekday_calendar_') for g in pages[0]['_evidence']['uncertain'])


def test_explicit_numeric_day_inside_lane_is_not_calendar_inference():
    doc=monthly_document();append_cell(doc,5,'4',17)
    diag={}
    assert prove(iter_preferred_lines(doc),diagnostics=diag) is None
    assert diag['hold_reason']=='explicit_day_number_present'


@pytest.mark.parametrize('year,month',[(2023,2),(2024,2),(2026,4),(2023,10)])
def test_full_month_lengths_and_leap_year_have_unique_dates(year,month):
    doc=monthly_document(year=year,month=month)
    append_cell(doc,6,'7',275)
    proof=prove(iter_preferred_lines(doc))
    assert list(proof['rows'].values())==[date(year,month,d) for d in range(1,monthrange(year,month)[1]+1)]
