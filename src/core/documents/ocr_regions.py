"""Conservative raster blank detection and attendance period cell recovery."""

from datetime import date
import re

from PIL import ImageOps

from core.parsing import MONTH_WORDS, normalize_text
from core.pdf import group_words_into_lines


def raster_is_blank(image):
    """Ignore scanner edge shadows, but retain even sparse dark interior content."""
    width, height = image.size
    with image.convert("L") as gray:
        with gray.crop((int(width * .02), int(height * .02),
                        int(width * .98), int(height * .98))) as interior:
            histogram = interior.histogram()
            return sum(histogram[:180]) / (interior.width * interior.height) < .0002


def printed_period(text):
    months = {MONTH_WORDS[token] for token in re.findall(r"[a-z]+", normalize_text(text))
              if token in MONTH_WORDS and len(token) >= 4}
    years = {int(year) for year in re.findall(r"\b(?:19|20)\d{2}\b", text)
             if int(year) <= date.today().year}
    if len(months) == len(years) == 1:
        return next(iter(years)), next(iter(months))
    return None


def header_period(lines):
    """Recognize an explicit month/year pair even beside an unrelated print timestamp."""
    periods = set()
    for line in lines:
        text = normalize_text(line['text'])
        for month, year in re.findall(r'\b([a-z]{4,})\s*[,.-]?\s*(19\d{2}|20\d{2})\b', text):
            if month in MONTH_WORDS and int(year) <= date.today().year:
                periods.add((int(year), MONTH_WORDS[month]))
    return next(iter(periods)) if len(periods) == 1 else None


def recover_period_cell(image, layout, recognize):
    """Read isolated text bands in the upper-right monthly attendance header."""
    width, height = image.size
    top = " ".join(word["text"] for word in layout["words"]
                   if word["y0"] < layout["height"] * .15)
    if printed_period(top):
        return layout
    left, right, bottom = int(width * .78), int(width * .99), int(height * .15)
    with image.convert("L") as gray, gray.crop((left, 0, right, bottom)) as region:
        pixels = region.load()
        bands = []
        start = None
        for y in range(region.height):
            ink = sum(pixels[x, y] < 150 for x in range(region.width))
            active = 2 <= ink < region.width * .45  # Exclude horizontal table borders.
            if active and start is None:
                start = y
            if start is not None and (not active or y == region.height - 1):
                if 3 <= y - start <= height * .035:
                    bands.append((start, y))
                start = None
        candidates = []
        for first, last in bands[:8]:
            box = (left, max(0, first - 2), right, min(bottom, last + 2))
            with image.crop(box) as crop, ImageOps.expand(crop, border=8, fill="white") as padded:
                candidate = recognize(padded, box, 8)
            period = printed_period(" ".join(w["text"] for w in candidate["words"]))
            if period is None:
                # Vertical cell borders can become punctuation attached to the year.
                # Retry the same printed line inside the border, never invent digits.
                inset = (int(width * .805), first, int(width * .95), last)
                with image.crop(inset) as crop, ImageOps.expand(crop, border=8, fill="white") as padded:
                    candidate = recognize(padded, inset, 8)
                period = printed_period(" ".join(w["text"] for w in candidate["words"]))
            if period:
                candidates.append((period, candidate))
        if len({period for period, _ in candidates}) != 1:
            return layout
        words = [*layout["words"], *candidates[0][1]["words"]]
        for index, word in enumerate(words):
            word["word_index"] = index
        return {**layout, "words": words,
                "lines": group_words_into_lines(words, page_index=layout["page_no"], y_tolerance=3.0),
                "period_header_recovered": True}
