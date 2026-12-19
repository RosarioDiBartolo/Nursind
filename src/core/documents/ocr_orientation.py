"""Lightweight orientation ranking for attendance forms; never proof of rotation."""
import numpy as np
from PIL import Image


def sideways_candidates(image):
    """Use left-anchored printed content to rank 90/270, not to accept a reading.

    The page raster already includes PDF rotation. Avoid using neighbouring
    results as hard constraints or making outputs depend on worker scheduling.
    """
    with image.convert('L') as gray:
        gray.thumbnail((700,700),Image.Resampling.BILINEAR)
        ink = np.asarray(gray)<170
    # Ignore long borders/rules, which are not evidence of text direction.
    ink = ink.copy()
    ink[ink.mean(axis=1)>.75,:] = False
    ink[:,ink.mean(axis=0)>.75] = False
    rotated = np.rot90(ink)
    third = rotated.shape[1]//3
    if third < 4:
        return (90,270), 'insufficient_raster', False
    left,right = int(rotated[:,:third].sum()),int(rotated[:,-third:].sum())
    total = left+right
    if total < 100 or abs(left-right)/total < .20:
        return (90,270),'ambiguous_left_anchor',False
    return ((90,270) if left>right else (270,90)), 'left_anchored_ink', True


def confident_rotation(base, candidate):
    """Direct full-pass acceptance still requires the existing semantic evidence."""
    from core.documents.ocr_structure import rotation_improves
    return rotation_improves(base,candidate) and candidate['median']>=65
