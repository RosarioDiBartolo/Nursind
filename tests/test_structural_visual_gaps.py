import numpy as np
import pytest
from core.tools.structural_gap_fixtures import fixture,scenarios,structural_controls
from core.tools.structural_visual_gaps import diagnose


def test_known_token_corruptions_and_controls():
    report={r['scenario']:r for r in scenarios()}
    for name in ('delete_one_clock','delete_column','delete_clock_digit','low_confidence'):
        assert report[name]['fn']==0
    assert report['delete_day_row']['tp']==2  # two-digit day token is too short for conservative glyph detector
    assert report['delete_leading_hour_digit_still_valid']['fn']==1
    assert all(r['fp']==0 for r in report.values())
    assert sum(r['tp'] for r in report.values())==8


def test_abstain_without_coordinate_proof_or_ocr():
    image,regions,words=fixture()
    assert all(r['status']=='NOT_RUN' for r in diagnose(image,regions,None,coordinate_verified=True))
    assert all(r['status']=='NOT_RUN' for r in diagnose(image,regions,words,coordinate_verified=False))
    blank=np.full_like(image,255)
    assert all(r['status']=='EMPTY' for r in diagnose(blank,regions,[],coordinate_verified=True))
    with pytest.raises(ValueError): diagnose(image,[dict(id='x',kind='cell',bbox=[-1,0,1,1])],[],coordinate_verified=True)


def test_verified_calendar_and_column_schema_only():
    result=structural_controls()
    assert len(result['calendar_positive'])==1 and result['calendar_positive'][0]['day']==4
    assert result['column_pair'][0]['expected_role']=='U'
    for k in ('calendar_split_month','calendar_noncalendar','calendar_wrong_pitch','column_single_legitimate','column_unpaired'):
        assert result[k]==[]
    assert 'time' not in result['calendar_positive'][0]


def test_known_miss_overlap_veto_stays_conservative():
    image,regions,words=fixture()
    target=regions[1]
    # The target contains physical clock glyphs; after deleting its token,
    # a neighboring token still overlaps the left edge without center inside.
    shifted=dict(words[0],bbox=[.05,.14,.27,.25])
    result=diagnose(image,[target],[shifted],coordinate_verified=True)[0]
    assert result['status']=='UNRESOLVED' and result['visible_text_evidence']
    assert result['token_count']==0
