"""Score observed clocks against manually labelled cells in upright PDF points."""

from math import isfinite
import re

from core.documents.ocr_structure import center, clock_value


def validate_grid(grid):
    if grid is None:
        return None
    if not isinstance(grid, dict) or grid.get("rotation_ccw") not in (0, 90, 180, 270):
        raise ValueError("Invalid reference orientation")
    for field in ("entry_x", "exit_x", "row_step", "first_y"):
        value = grid.get(field)
        if type(value) not in (int, float) or not isfinite(value) or value <= 0:
            raise ValueError("Invalid grid geometry")
    if grid["entry_x"] >= grid["exit_x"]:
        raise ValueError("Invalid grid columns")
    rows = grid.get("rows")
    if not isinstance(rows, list) or not rows or len(rows) > 31:
        raise ValueError("Expected 1-31 printed rows")
    for row in rows:
        if (
            not isinstance(row, list)
            or len(row) != 2
            or any(
                t is not None
                and (
                    not isinstance(t, str)
                    or not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d|24:00", t)
                )
                for t in row
            )
        ):
            raise ValueError("Invalid printed clock pair")
    return grid


def score_cells(layout, grid):
    """Match one clock per labelled slot. A row index never establishes a date."""
    if grid is None:
        return None
    expected = {
        (i, j): clock for i, row in enumerate(grid["rows"]) for j, clock in enumerate(row) if clock
    }
    aligned = layout.get("rotation_ccw", 0) == grid["rotation_ccw"]
    observed = {}
    if aligned:
        step = grid["row_step"]
        gap = grid["exit_x"] - grid["entry_x"]
        for word in layout["words"]:
            clock = clock_value(word["text"])
            if not clock:
                continue
            row = (center(word, "y") - grid["first_y"]) / step
            col = (center(word, "x") - grid["entry_x"]) / gap
            slot = round(row), round(col)
            if (
                0 <= slot[0] < len(grid["rows"])
                and slot[1] in (0, 1)
                and abs(row - slot[0]) < 0.48
                and abs(col - slot[1]) < 0.48
            ):
                observed.setdefault(slot, []).append(clock)
    correct = sum(observed.get(slot) == [value] for slot, value in expected.items())
    return dict(
        aligned=aligned,
        expected=len(expected),
        correct=correct,
        missed=len(expected) - correct,
        extra=sum(map(len, observed.values())) - correct,
        ambiguous=sum(len(v) > 1 for v in observed.values()),
    )
