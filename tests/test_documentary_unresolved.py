"""A discrepancy can withdraw publication, never invent a replacement clock."""
import pytest

from core.pipeline.fingerprints import fingerprint
from core.workspace.documentary_unresolved import unresolved_reason


def evaluate(page, ready, proof):
    payload = dict(pdf="a" * 64, page=1, crop_sha="b" * 64, **proof)
    issue = dict(proof=payload, reason=proof["reason"], evidence_sha256=fingerprint(payload))
    return unresolved_reason(dict(source_digest="a" * 64, page_no=1, issue=issue), page, ready)


@pytest.mark.parametrize("change", ["none", "separate", "manual", "repeat", "another_day"])
def test_same_exit_requires_both_sources_and_one_printed_position(change):
    box = [.2, .4, .25, .42]
    ai = [.2, .5, .25, .52] if change == "separate" else box
    ready = {"x": ("2022-05-01", "09:16", "U"), "y": ("2022-05-01", "09:18", "U")}
    if change == "another_day":
        ready["y"] = ("2022-05-02", "09:18", "U")
    obs = dict(type="event", day=1, direction="U", time="09:18", bbox=ai)
    items = [dict(type="period", value="2022-05"), obs]
    if change == "repeat":
        items.append(obs)
    origin = "manual" if change == "manual" else "parser"
    page = dict(ai_review=dict(observations=items), entities=[
        dict(id="x", provenance=dict(origin=origin), anchor=dict(boxes=[box])),
        dict(id="y", provenance=dict(origin="ai_integration")),
    ])
    proof = dict(reason="single_printed_exit_conflict", ids=list(ready), printed_count=1,
                 observed=list(map(list, ready.values())), parser_boxes=[box], ai_box=ai)
    assert evaluate(page, ready, proof) == (proof["reason"] if change == "none" else None)


@pytest.mark.parametrize("text", ["18", "41A", "60", "00:18", ""])
def test_fragment_does_not_assert_midnight(text):
    row = dict(date="2023-02-01")
    page = dict(integration_context=dict(row_dates={"line": row}))
    ready = {"x": ("2023-02-01", "17:20", "E")}
    proof = dict(reason="incomplete_printed_clock", line_id="line", date=row["date"],
                 row_sha=fingerprint(row), parts=[dict(column="Usc-1", text=text, box=[.1,.2,.3,.4])])
    assert evaluate(page, ready, proof) == (proof["reason"] if text in ("18", "41A") else None)
    proof["row_sha"] = "0" * 64
    assert evaluate(page, ready, proof) is None
