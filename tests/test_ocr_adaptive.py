"""Synthetic, offline regression cases for adaptive OCR and anchored region recovery."""

import numpy as np
from PIL import Image, ImageDraw

from core.documents.ocr_image import clean_raster, deskew, restore_boxes
from core.documents.ocr_structure import day_band, evidence, rotation_improves
from core.documents.ocr_table import recover_table_regions
from core.pdf import group_words_into_lines


def layout_for(items):
    words=[dict(text=text,x0=x-5,x1=x+5,y0=y-3,y1=y+3,confidence=confidence,word_index=i)
           for i,(text,x,y,confidence) in enumerate(items)]
    return dict(page_no=1,width=250,height=200,words=words,
                lines=group_words_into_lines(words,page_index=1,y_tolerance=3))


def test_deskew_corrects_consistent_lines_without_moving_source_coordinates():
    with Image.new('RGB',(800,600),'white') as straight:
        draw=ImageDraw.Draw(straight)
        for y in range(60,540,60):
            draw.line((30,y,770,y),fill='black',width=3)
        with straight.rotate(2,expand=False,fillcolor='white') as tilted:
            corrected,inverse,angle=deskew(tilted)
            assert corrected is not tilted and inverse is not None
            assert abs(angle+2)<.5
            try:
                # Coordinates stay in the original tilted raster after inverse mapping.
                layout=layout_for([('07:30',100,60,95)])
                original=layout['words'][0].copy()
                restore_boxes(layout,corrected.size,inverse)
                assert layout['words'][0]['x0'] != original['x0']
                assert layout['lines'][0]['x0']==layout['words'][0]['x0']
                assert layout['lines'][0]['word_indices']==[0]
            finally:
                corrected.close()


def test_cleanup_removes_long_rules_and_colored_marks_without_erasing_short_ink():
    with Image.new('RGB',(360,250),'white') as image:
        draw=ImageDraw.Draw(image)
        draw.line((10,20,350,20),fill='black',width=3)
        draw.rectangle((30,70,42,90),fill='black')
        draw.rectangle((200,50,203,200), fill=(40,220,240))
        with clean_raster(image,remove_rules=True) as cleaned:
            pixels=np.asarray(cleaned)
            assert pixels[20,180]==255
            assert pixels[80,36]==0
            assert pixels[100,201]==255


def test_region_merge_preserves_correct_clocks_and_recovers_only_observed_slots():
    base=layout_for([('Marzo 2024',130,12,95),('Ent1',90,40,95),('Usc1',120,40,95),
                     ('Ent2',150,40,95),('Usc2',180,40,95),('1 ven',15,60,95),
                     ('07:20',90,60,95),('2 sab',15,70,95),('14:3O',120,80,40),
                     ('4 lun',15,90,95),('5 mar',15,100,95),('6 mer',15,110,95)])
    assert day_band(base).anchors==5
    calls=[]
    def read(box,psm,alphabet,rules):
        calls.append((box,alphabet,rules))
        if 'LUN' in alphabet:
            return layout_for([('3 dom',15,80,90)])
        return layout_for([('07:25',90,60,90),('14:30',120,80,90),
                           ('12:00',230,80,95),('17:00',150,80,20)])
    result=recover_table_regions(base,read)
    texts={w['text'] for w in result['words']}
    assert {'07:20','14:30','3 dom'}<=texts
    assert not {'07:25','14:3O','12:00','17:00'}&texts
    assert result['ocr_table_recovery']==dict(header_words=0,period_words=0,days=1,punch_words=1,conflicts=1)
    assert len(calls)==3
    assert sorted(w['word_index'] for w in result['words'])==list(range(len(result['words'])))


def test_rotation_does_not_accept_random_words_without_attendance_evidence():
    base=evidence(layout_for([('nonsense',20,30,20)]))
    rotated=evidence(layout_for([('recognized',20,30,99),('arbitrary',60,50,99)]))
    assert not rotation_improves(base,rotated)


def test_sideways_ranking_is_only_a_hint_and_ambiguous_raster_falls_back():
    from core.documents.ocr_orientation import sideways_candidates
    with Image.new('L',(240,180),'white') as plain:
        assert sideways_candidates(plain)==((90,270),'ambiguous_left_anchor',False)
        draw=ImageDraw.Draw(plain)
        for y in range(10,160,20):
            for x in range(10,60,8):
                draw.rectangle((x,y,x+3,y+8),fill='black')
        with plain.rotate(270,expand=True) as sideways:
            assert sideways_candidates(sideways)==((90,270),'left_anchored_ink',True)
        with plain.rotate(90,expand=True) as opposite:
            assert sideways_candidates(opposite)==((270,90),'left_anchored_ink',True)


def test_selective_punch_recovery_skips_clear_whitespace_not_suspicious_slot():
    from copy import deepcopy
    from core.documents.ocr_profile import capture_profiles,profile_page
    base=layout_for([('Marzo 2024',130,12,95),('Ent1',90,40,95),('Usc1',120,40,95),
                     ('Ent2',150,40,95),('Usc2',180,40,95),
                     ('1 ven',15,60,95),('2 sab',15,70,95),('3 dom',15,80,95),
                     ('4 lun',15,90,95),('5 mar',15,100,95),('6 mer',15,110,95),
                     ('07:20',90,60,95),('14:3O',120,80,40)])
    calls=[]
    def read(box,psm,alphabet,rules):
        calls.append(box)
        return layout_for([('14:30',120,80,93)]) if box[0]<120<box[2] else layout_for([])
    legacy=recover_table_regions(deepcopy(base),read)
    assert len(calls)==2
    calls.clear()
    with capture_profiles() as profiles, profile_page(1):
        candidate=recover_table_regions(deepcopy(base),read,has_ink=lambda _:False)
    assert len(calls)==1 and profiles[1]['table_groups_skipped']==1
    assert candidate['words']==legacy['words']
    assert '14:30' in {w['text'] for w in candidate['words']}
    calls.clear()
    recover_table_regions(deepcopy(base),read,has_ink=lambda box:box[0]>=130)
    assert len(calls)==2  # unrecognized ink is a reason for an extra pass


def test_movement_skip_requires_reliable_anchors_and_no_unaccounted_ink():
    from core.documents.ocr_region_policy import reliable_movement_strip,has_ink
    with Image.new('RGB',(90,80),'white') as strip:
        draw=ImageDraw.Draw(strip)
        box={'x0':10,'x1':25,'y0':15,'y1':30,'confidence':95}
        draw.rectangle((10,15,25,30),fill='black')
        assert reliable_movement_strip(strip,[box],left=0,slope=0,sx=1,sy=1)
        assert not reliable_movement_strip(strip,[{**box,'confidence':60}],left=0,slope=0,sx=1,sy=1)
        assert not has_ink(strip,(30,30,60,60))
        draw.rectangle((40,40,45,46),fill='black')
        assert has_ink(strip,(30,30,60,60))
        assert not reliable_movement_strip(strip,[box],left=0,slope=0,sx=1,sy=1)


def test_orientation_geometry_accepts_upright_explicit_punch_rows_without_day_headers():
    from core.documents.ocr_structure import sideways_clock_evidence
    items=[('Cartellino',100,15,99)] + [(text,x,y,99) for y in (40,60,80,100)
                 for text,x in (('E06:43',80),('U14:11',130))]
    upright=layout_for(items)
    vertical=layout_for(items)
    for w in vertical['words'][1:]:
        x,y=(w['x0']+w['x1'])/2,(w['y0']+w['y1'])/2
        w.update(x0=x-3,x1=x+3,y0=y-12,y1=y+12)
    for w in upright['words'][1:]:
        x=(w['x0']+w['x1'])/2
        w.update(x0=x-12,x1=x+12)
    base=evidence(vertical); corrected=evidence(upright)
    assert base['median']==99 and base['days']==0 and sideways_clock_evidence(base)
    assert corrected['horizontal_paired_rows']==4 and corrected['days']==0
    assert rotation_improves(base,corrected)
    assert rotation_improves(evidence({'words':[],'lines':[]}),corrected)
    assert not rotation_improves(corrected,base)
    assert not rotation_improves(corrected,corrected)
    flipped=layout_for([('Cartellino',100,15,99)] + [(text,x,y,99) for y in (40,60,80,100)
                 for text,x in (('U14:11',80),('E06:43',130))])
    for w in flipped['words'][1:]:
        x=(w['x0']+w['x1'])/2; w.update(x0=x-12,x1=x+12)
    assert not rotation_improves(base,evidence(flipped))
