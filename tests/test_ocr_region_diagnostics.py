import cv2
import numpy as np

from core.tools.ocr_region_diagnostics import visible_unread_regions


def image_with_text():
    image = np.full((100, 220), 255, dtype=np.uint8)
    cv2.putText(image, '07:30', (22, 38), cv2.FONT_HERSHEY_SIMPLEX, .65, 0, 2)
    return image


def test_visible_text_without_word_box_is_only_a_candidate():
    image = image_with_text()
    regions = [(10, 10, 100, 48)]
    results = visible_unread_regions(image, layout_size=(220, 100), regions=regions,
                                    words=[], geometry_verified=True)
    assert results == [{'kind': 'ocr_quality', 'reason': 'ocr_region_visible_ink_without_tokens',
                        'bbox': [10, 10, 100, 48], 'confidence': None, 'status': 'candidate'}]
    assert not visible_unread_regions(image, layout_size=(220, 100), regions=regions,
                                     words=[dict(x0=20,y0=20,x1=60,y1=40)], geometry_verified=True)


def test_blank_lines_and_mark_placeholders_are_not_text():
    image = np.full((100, 220), 255, dtype=np.uint8)
    cv2.rectangle(image, (10, 10), (99, 48), 0, 1)
    cv2.putText(image, '---', (20, 38), cv2.FONT_HERSHEY_SIMPLEX, .65, 0, 2)
    cv2.putText(image, '...', (125, 38), cv2.FONT_HERSHEY_SIMPLEX, .65, 0, 2)
    cv2.putText(image, '|||', (22, 86), cv2.FONT_HERSHEY_SIMPLEX, .65, 0, 2)
    assert not visible_unread_regions(image, layout_size=(220,100),
              regions=[(10,10,100,49),(110,10,210,49),(10,60,100,95)], words=[], geometry_verified=True)


def test_unverified_or_incompatible_geometry_abstains():
    image = image_with_text()
    region = [(10, 10, 100, 48)]
    assert not visible_unread_regions(image, layout_size=(220,100), regions=region, words=[])
    assert not visible_unread_regions(image, layout_size=(100,220), regions=region, words=[], geometry_verified=True)
    assert not visible_unread_regions(image, layout_size=(220,100), regions=region,
                                      words=[dict(x0=10)], geometry_verified=True)
    assert not visible_unread_regions(image, layout_size=(220,100), regions=[(-1,10,100,48)], words=[], geometry_verified=True)
