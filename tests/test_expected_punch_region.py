from core.tools.expected_punch_region import detect

def word(i,t,x,y,w=20,h=8,c=100,line='r3'):
 return dict(word_index=i,text=t,x0=x,y0=y,x1=x+w,y1=y+h,confidence=c,line_id=line)
def fixture(token='ABXZ',confidence=99,word_width=20):
 layout=dict(width=400,height=200,words=[word(1,'3',5,60,w=4),word(2,token,90,60,w=word_width,c=confidence),word(3,'07:12',210,60),word(4,'FERIE',300,60),word(5,'---',140,60),word(6,'CONG.',90,90,line='r4'),word(7,'FERIE',5,90,line='r4'),word(8,'E',90,110,line='header')],lines=[])
 rows=[dict(line_id='r3',line_no=3,date='2024-01-03',bbox=[5,60,9,68],word_indices=[1]),dict(line_id='r4',line_no=4,date='2024-01-04',bbox=[5,90,9,98],word_indices=[7])]
 cols=[dict(center=100,direction='E',geometry='observed',line_id='h',bbox=[95,10,105,18]),dict(center=150,direction='U',geometry='observed',line_id='h',bbox=[145,10,155,18])]
 # Supported peers on other days: two direction E and U each in corresponding physical lanes.
 for i in [1,2]:rows.append(dict(line_id='r'+str(i),date='2024-01-0'+str(i),bbox=[5,i*20,9,i*20+8],word_indices=[]))
 peers=[dict(line_id='r'+str(i),direction=di,status='matched',bbox=[x,i*20,x+20,i*20+8],source_origin='layout_explicit')for i in [1,2]for di,x in [('E',90),('U',140)]]
 return layout,dict(row_date_evidence=rows,columns=cols,punches=peers,uncertain=[])
def test_arbitrary_alpha_high_confidence():
 l,e=fixture();r=detect(l,e);assert [z['text']for z in r]==['ABXZ'];assert r[0]['possible_clock_cores']==[] and r[0]['possible_direction']=='E' and r[0]['confidence']==99
def test_glyph_only_high_confidence():
 l,e=fixture('?#?',98);r=detect(l,e);assert len(r)==1 and r[0]['text']=='?#?'
def test_no_candidate_for_blank_grid_absence_accounting_or_header():
 for t in ['', '---','FERIE','CONG.','50%','(173)']:
  l,e=fixture(t);assert not detect(l,e),t
def test_occupied_token():
 l,e=fixture();assert not detect(l,e,occupied_words=[2])
def test_no_direction_alternation():
 l,e=fixture();e['columns']=[];e['punches']=[];assert not detect(l,e)
