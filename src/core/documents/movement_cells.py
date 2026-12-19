"""Record visible whitespace in the date column of clock movement printouts."""

import re
from datetime import datetime
from statistics import linear_regression, median

from PIL import Image
from core.pdf import group_words_into_lines
from core.documents.ocr_profile import profile_region, count_page
from core.documents.ocr_region_policy import reliable_movement_strip


def _valid_value(pattern, text):
    if not re.fullmatch(pattern, text, re.I):
        return False
    if "/" in text or ":" in text:
        try:
            datetime.strptime(text, "%d/%m/%Y" if "/" in text else "%H:%M")
        except ValueError:
            return False
    return True


def recover_movement_columns(image, layout, recognize_strip, *, selective=False):
    """Straighten the three text columns using positions from the full-page OCR."""
    words = layout["words"]
    if sum(w["text"].lower().startswith("verso") for w in words) < 2:
        return
    if not any("orologio" in w["text"].lower() for w in words):
        return
    sx, sy = image.width / layout["width"], image.height / layout["height"]
    for pattern, alphabet in ((r"\d{2}/\d{2}/\d{4}", "0123456789/"),
                              (r"\d{2}:\d{2}", "0123456789:"),
                              (r"entrata|uscita", "")):
        anchors = [w for w in words if _valid_value(pattern, w["text"])]
        if len(anchors) < 3 or len({w["y0"] for w in anchors}) < 2:
            continue
        slope, offset = linear_regression([w["y0"] for w in anchors], [w["x0"] for w in anchors])
        width = median(w["x1"] - w["x0"] for w in anchors)
        if abs(slope) > .12 or max(abs(w["x0"] - offset - slope*w["y0"]) for w in anchors) > width/2:
            continue
        left = offset - width * .12
        with image.transform((round(width * 1.3 * sx), image.height), Image.Transform.AFFINE,
                             (1, slope*sx/sy, left*sx, 0, 1, 0),
                             resample=Image.Resampling.BILINEAR, fillcolor="white") as strip:
            if selective and reliable_movement_strip(strip,anchors,left=left,slope=slope,sx=sx,sy=sy):
                count_page('movement_columns_skipped')
                continue
            with profile_region({"space": "oriented_raster_pixels", "affine": [1, slope*sx/sy, left*sx, 0, 1, 0],
                                 "height_px": image.height}):
                recovered = recognize_strip(strip, sx, sy, alphabet)
        for new in recovered:
            if not _valid_value(pattern, new["text"]):
                continue
            shift = left + slope * new["y0"]
            new["x0"] += shift
            new["x1"] += shift
            overlap = [w for w in words if min(new["x1"], w["x1"]) > max(new["x0"], w["x0"])
                       and min(new["y1"], w["y1"]) - max(new["y0"], w["y0"])
                       > .45 * (new["y1"] - new["y0"])]
            # Preserve disagreement between complete independent readings for review.
            if any(_valid_value(pattern, w["text"]) and w["text"].lower() != new["text"].lower()
                   for w in overlap):
                new["movement_conflict"] = True
            for w in overlap:
                words.remove(w)
            words.append(new)
    for index, word in enumerate(words):
        word["word_index"] = index
    layout["lines"] = group_words_into_lines(words, page_index=layout["page_no"], y_tolerance=3)


def mark_blank_date_cells(image, layout):
    words = layout["words"]
    dates = [w for w in words if re.fullmatch(r"\d{2}/\d{2}/\d{4}", w["text"])]
    if not dates or not any(w["text"].lower().startswith("verso") for w in words):
        return
    sx, sy = image.width / layout["width"], image.height / layout["height"]
    with image.convert("L") as gray:
        for clock in words:
            if not re.fullmatch(r"\d{1,2}[:.]\d{2}", clock["text"]):
                continue
            nearest = sorted(dates, key=lambda d: abs(d["y0"] - clock["y0"]))[:3]
            left = median(d["x0"] for d in nearest)
            width = median(d["x1"] - d["x0"] for d in nearest)
            height = median(d["y1"] - d["y0"] for d in nearest)
            if not (width < clock["x0"] - left < width * 2.5):
                continue
            box = (int((left + width * .2) * sx), max(0, int((clock["y0"] - height * 1.35) * sy)),
                   int((left + width * .8) * sx), int((clock["y1"] + height * .3) * sy))
            with gray.crop(box) as cell:
                ink = sum(cell.histogram()[:160])
                clock["blank_date_cell"] = ink < cell.width * cell.height * .012
