"""Deterministic injected-token benchmark for visual-gap candidate detection."""
import cv2
import numpy as np
from core.tools.structural_visual_gaps import diagnose, missing_calendar_rows, missing_paired_columns,GAP_STATES


def fixture():
    raster=np.full((220,480),255,np.uint8)
    cells=[];words=[]
    for i,(x,y,text) in enumerate(((20,25,'03'),(120,25,'08:35'),(260,25,'17:20'),(20,80,'04'),(120,80,'08:45'),(260,80,'17:30'),(20,135,'05'),(120,135,'08:40'),(260,135,'17:10'))):
        width=80 if i%3==0 else 130
        box=[x/480,y/220,(x+width)/480,(y+45)/220]
        cv2.putText(raster,text,(x+6,y+30),cv2.FONT_HERSHEY_SIMPLEX,.8,0,2)
        cells.append(dict(id=f'cell{i}',kind='cell',bbox=box))
        words.append(dict(bbox=[(x+5)/480,(y+7)/220,(x+width-4)/480,(y+35)/220],text=text,confidence=95))
    # Genuine blank and line/noise controls adjacent to the table.
    for ident,coords in (('empty',(405,25,470,70)),('line',(405,80,470,125)),('noise',(405,135,470,180))):
        x,y,a,b=coords;cells.append(dict(id=ident,kind='cell',bbox=[x/480,y/220,a/480,b/220]))
    cv2.line(raster,(407,80),(467,80),0,1);cv2.line(raster,(405,81),(405,122),0,1)
    for x,y in ((414,145),(435,160),(453,175)): cv2.circle(raster,(x,y),1,0,-1)
    return raster,cells,words


def scenarios():
    image,regions,words=fixture(); clock=[f'cell{i}' for i in range(9) if i%3]
    for name,deleted,edit,truth in (
        ('clean',set(),{},set()),('delete_one_clock',{1},{},{'cell1'}),
        ('delete_day_row',{3,4,5},{},{'cell3','cell4','cell5'}),
        ('delete_column',{2,5,8},{},{'cell2','cell5','cell8'}),
        ('delete_clock_digit',set(),{1:'08:3'},{'cell1'}),
        ('delete_leading_hour_digit_still_valid',set(),{2:'7:20'},{'cell2'}),
        ('low_confidence',set(),{1:35},{'cell1'}),
    ):
        changed=[]
        for i,w in enumerate(words):
            if i in deleted: continue
            item=dict(w)
            if i in edit: item['text' if isinstance(edit[i],str) else 'confidence']=edit[i]
            changed.append(item)
        results=diagnose(image,regions,changed,coordinate_verified=True,clock_cells=clock)
        found={r['id'] for r in results if r['status'] in GAP_STATES}
        yield dict(scenario=name,truth=sorted(truth),detected=sorted(found),tp=len(truth&found),fp=len(found-truth),fn=len(truth-found),tn=len(regions)-len(truth|found))


def structural_controls():
    a=dict(region_id='table',day=3,period='2026-01',verified=True,bbox=[.1,.2,.9,.25])
    b=dict(region_id='table',day=5,period='2026-01',verified=True,bbox=[.1,.3,.9,.35])
    group={'verified':True,'schema_reference':'fixture independent E/U header','members':{'E':{'id':'E','bbox':[.1,.1,.2,.8]},'U':{'id':'U','bbox':[.2,.1,.3,.8]}}}
    return dict(calendar_positive=missing_calendar_rows([a,b],verified_period='2026-01',pitch=.05),
                calendar_split_month=missing_calendar_rows([a,dict(b,period='2026-02')],verified_period='2026-01',pitch=.05),
                calendar_noncalendar=missing_calendar_rows([a,dict(b,verified=False)],verified_period='2026-01',pitch=.05),
                calendar_wrong_pitch=missing_calendar_rows([a,b],verified_period='2026-01',pitch=.1),
                column_pair=missing_paired_columns({'E'},[group]),
                column_single_legitimate=missing_paired_columns({'E'},[dict(group,verified=False)]),
                column_unpaired=missing_paired_columns({'E'},[dict(group,members={'E':group['members']['E']})]))
