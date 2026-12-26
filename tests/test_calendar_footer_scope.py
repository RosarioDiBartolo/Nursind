"""Full printed calendar must not be invalidated by a proven accounting footer."""
import pytest
from core.events.extraction.parsers import structural_rows as rows
from core.semantic.parser_compatibility import SELECTORS, ADDITION_SELECTORS

def build(days,*,marker='RIEPILOGO',footer=None,title='Dicembre 2021',header='Giorno Timbrature',extra=None):
 words=[];ls=[]
 def append(tokens):
  row=len(ls);ids=[]
  for x,t in tokens:
   i=len(words);ids.append(i);words.append(dict(word_index=i,text=t,x0=x,x1=x+max(8,len(t)*5),y0=row*14,y1=row*14+10,line_id=f'p1_l{row}'))
  ls.append(dict(line_id=f'p1_l{row}',word_indices=ids,text=' '.join(t for _,t in tokens),x0=min(x for x,t in tokens),x1=max(x+max(8,len(t)*5)for x,t in tokens),y0=row*14,y1=row*14+10))
 append([(5,title)]);append([(5,header.split()[0]),(70,header.split()[1])]);
 for day in days:append([(6,f'{day:02d}'),(70,'E07:01'),(140,'U14:01')])
 if marker:append([(5,marker)])
 for n,t in footer if footer is not None else [(1,'ORE RICONOSCIUTE'),(5,'DOVUTO MENSILE'),(22,'FERIE RESIDUE')]:append([(6,str(n)),(70,t),(200,'15:15')])
 if extra:append(extra)
 return dict(page_no=1,width=595,height=900,words=words,lines=ls)
def get(l,period=(2021,12)):
 ls=next(iter(rows.pages({"layout":{"pages":[l]}})));return rows._day_column_anchors(ls,[rows._bbox(x)for x in ls],period)


def test_calendar_full_numeric_before_accounting_footer():
 l=build(range(1,32));assert list(d for d,_ in get(l).values())==list(range(1,32))
 ls=next(iter(rows.pages({'layout':{'pages':[l]}})));assert [d for _,d,_,_ in rows.daily_rows(ls)]==list(range(1,32))
 assert SELECTORS['calendar_footer_scope.v1'](l) and 'calendar_footer_scope.v1' in ADDITION_SELECTORS

@pytest.mark.parametrize('kwargs',[dict(marker=None),dict(footer=[(1,'unknown'),(5,'DOVUTO MENSILE')]),dict(extra=[(6,'01'),(70,'E07:15')]),dict(extra=[(6,'Giorno'),(70,'Timbrature')]),dict(title='Giugno 2021'),dict(header='Giorno Movimenti')])
def test_calendar_footer_ambiguity_not_admitted(kwargs):
 l=build(range(1,32),**kwargs);period=(2021,6)if kwargs.get('title') else (2021,12);assert not get(l,period)

def test_repeated_day_inside_table_and_partial_month_not_admitted():
 assert not get(build([*range(1,15),14,*range(15,32)]))
 assert not get(build(range(2,32)))

def test_clean_existing_monotone_no_footer_change():
 l=build(range(1,32),marker=None,footer=[]);assert len(get(l))==31
 assert not SELECTORS['calendar_footer_scope.v1'](l)

def test_selector_fails_closed_only_when_needed_geometry_unknown():
 sel=SELECTORS['calendar_footer_scope.v1'];l=build(range(1,32));l['words'][3]['x0']=None;assert sel(l)
 unrelated=build([],header='Giorno Movimenti',marker=None,footer=[]);unrelated['words'][0]['x0']=None;assert not sel(unrelated)
 assert sel({})
