"""Regression tests for the new workspace contract, independent of source PDFs."""
import pytest
from core.integration.contract import canonical_reference, require_anchor, review_references
from core.semantic.models import entity_id


def view():
    return {
        "page": {"page_ref": "doc#p1"}, "revision": "rev",
        "targets": {"event:old": {"kind": "event", "line": "p1_l1",
                    "evidence": {"line_id": "p1_l1", "word_index": 0}}},
        "row_refs": {"abc": "p1_l1"}, "open_targets": ["event:old"],
        "spatial_context": {"width": 100, "height": 100,
            "words": [{"word_index": 1, "bbox": [10, 10, 20, 20]}],
            "lines": [{"line_id": "p1_l1", "word_indices": [1], "bbox": [10, 10, 40, 20]}]}
    }


def test_native_references_are_page_scoped():
    v = view()
    gap = entity_id("doc#p1", "gap", "event:old")
    row = entity_id("doc#p1", "daily_row", "p1_l1")
    assert canonical_reference(v, gap) == "event:old"
    assert canonical_reference(v, row) == "date:abc"
    assert canonical_reference(v, "new-event:" + row + ":1") == "new-event:abc:1"
    assert review_references(v)["open_gap_ids"] == [gap]
    with pytest.raises(ValueError):
        canonical_reference(v, entity_id("other#p1", "gap", "event:old"))


def test_known_candidate_can_inherit_but_new_punch_cannot():
    v = view()
    item = {"revision": "rev", "kind": "event", "target": "event:old", "line": "p1_l1"}
    assert require_anchor(v, dict(item))["spatial_anchor"]["method"] == "inherited_evidence"
    with pytest.raises(ValueError):
        require_anchor(v, dict(item, target="new-event:abc:1"))
    with pytest.raises(ValueError):
        require_anchor(v, dict(item, revision="old"))
    assert require_anchor(v, dict(item, kind="date"))["spatial_anchor"]["method"] == "inherited_row"
