import copy
from core.tools.clipped_day_lane_salvage import propose


def layout():
    p={'width':800,'height':500,'lines':[],'words':[]}
    def line(y,items):
        indices=[]
        for x,t in items:
            indices.append(len(p['words']));p['words'].append(dict(text=t,x0=x,x1=x+max(8,len(t)*4),y0=y,y1=y+8))
        p['lines'].append(dict(text=' '.join(t for _,t in items),word_indices=indices,y0=y,y1=y+8))
    line(12,[(60,'Febbraio 2016')]);line(26,[(300,'Presenza'),(600,'Assenza')]);
    for i in range(1,30):line(45+i*12,[(20,'xx'),(40,f'{i:02}'),(60,'E0652'),(100,'U14:00' if i!=3 else '13:57'),(630,'07:12')])
    return p


def test_literal_dates_and_explicit_directions_only():
    p=layout();r=propose(p);assert r['day_cells']==29 and len(r['explicit_candidates'])==57
    assert not any(e['date']=='2016-02-03' and e['direction']=='U' for e in r['explicit_candidates'])
    assert len(r['unmarked_clock_anchors'])==1
    assert all(p['words'][e['day_word']]['text']==e['date'][-2:] for e in r['explicit_candidates'])
    assert r['coverage_complete_claimed'] is False


def test_missing_day_never_imputed_from_neighbor():
    p=layout();x=p['lines'][9];w=p['words'][x['word_indices'][1]];w['text']='O8';r=propose(p)
    assert r and r['day_cells']==28 and not any(e['date']=='2016-02-08' for e in r['explicit_candidates'])


def test_accounting_or_ambiguous_period_rejected():
    p=layout();p['lines'][1]['text']='Contatori Totali';assert propose(p) is None
    p=layout();p['lines'][0]['text']='Febbraio 2016 Marzo 2016';assert propose(p) is None


def test_conflicting_day_and_direction_not_inferred():
    p=layout();x=p['lines'][9];p['words'][x['word_indices'][1]]['text']='09';assert propose(p) is None
    p=layout();
    for w in p['words']:
        if w['text'].startswith('U'):w['text']='14:00'
    assert propose(p) is None
