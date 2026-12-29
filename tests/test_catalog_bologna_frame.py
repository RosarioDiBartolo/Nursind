from copy import deepcopy

import pytest

from core.events.extraction.bologna_layout import decode_bologna_layout
from core.integration.catalog import catalogue_records
from core.pipeline.fingerprints import fingerprint
from core.semantic.anchors import geometry
from core.workspace.canonical_page_state import POLICY
from core.workspace.saved_layout_delivery import check_aliases, prior_delivery


def example():
    text = "".join(f"(cid:{ord(c)-29})" for c in "ASL Bologna")
    word = dict(text=text, word_index=0, line_id="l", x0=1, y0=1, x1=8, y1=4)
    line = dict(text=text, line_id="l", word_indices=[0])
    layout = dict(page_no=1, width=10, height=10, words=[word], lines=[line])
    sha = "a" * 64
    raw = dict(source={"file_id": "original"}, extraction=dict(source_sha256=sha), document={},
               layout=dict(pages=[layout]))
    page = dict(source_doc_json="a.json", page_no="1", page_ref="a.json#p1",
                source_file_id="original", quality_state="READY",
                functional_state="READY", events_extracted="0", page_year="", page_month="")
    evidence = dict(page_ref="a.json#p1", source_digest=sha,
                    layout_revision=fingerprint(decode_bologna_layout(raw)["layout"]["pages"][0]))
    return raw, page, evidence


def catalog(root, raw, page, evidence):
    ref = evidence["page_ref"]
    return catalogue_records(root, {}, {ref: page.copy()}, {ref: []}, [evidence],
                             document_payload=raw)[ref].get("spatial_context")


def test_catalog_recovers_only_parser_bound_frame(tmp_path):
    raw, page, evidence = example()
    before = deepcopy(raw)
    decoded = decode_bologna_layout(raw)
    for payload in (raw, raw, decoded):
        assert catalog(tmp_path, payload, page, evidence) == decoded["layout"]["pages"][0]
    assert raw == before
    evidence["layout_revision"] = fingerprint(raw["layout"]["pages"][0])
    assert catalog(tmp_path, raw, page, evidence) == raw["layout"]["pages"][0]


@pytest.mark.parametrize("case", ["digest", "source", "missing", "alias", "duplicate",
                                  "geometry", "foreign", "page", "file"])
def test_reject_unproven_cid_context(tmp_path, case):
    raw, page, evidence = example()
    layout = raw["layout"]["pages"][0]
    if case == "digest":
        evidence["layout_revision"] = "0"*64
    elif case == "source":
        evidence["source_digest"] = "b"*64
    elif case == "missing":
        del evidence["source_digest"]
    elif case == "alias":
        evidence["page_ref"] = "other.json#p1"
    elif case == "file":
        page["source_file_id"] = "another"
    elif case == "duplicate":
        raw["layout"]["pages"].append(deepcopy(layout))
    elif case == "geometry":
        layout["words"][0]["x1"] = 20
        evidence["layout_revision"] = fingerprint(decode_bologna_layout(raw)["layout"]["pages"][0])
    elif case == "foreign":
        layout["lines"][0]["text"] = "(cid:32)"
    else:
        page["page_no"] = "2"
    assert catalog(tmp_path, raw, page, evidence) is None


def delivery():
    raw, record, diagnostic = example()
    sha, ref = diagnostic["source_digest"], record["page_ref"]
    record["source_digest"] = sha
    old = dict(ref=ref, page=1, source_sha256=sha, delivery_gap=False, state="READY")
    current = dict(old, page_state="READY", page_state_stage="effective",
                   page_state_policy=POLICY, legacy_functional_state="READY",
                   page_state_reason="published_delivery", published_delivery=True,
                   operational_queue_eligible=False, diagnostic_only=False, coverage_basis="unknown")
    page = dict(page_ref=ref, page_record=record, diagnostics=diagnostic, geometry=geometry({}),
                integration_context={}, entities=[{"time": "11:30"}], gaps=[])
    frame = decode_bologna_layout(raw)["layout"]["pages"][0]
    after = dict(deepcopy(page), geometry=geometry(frame), integration_context={"spatial_context": frame})
    return dict(archived_row=old, archived_page=page, archived_ready=[("e", "11:30")],
                current_row=current, current_page=deepcopy(page), current_ready=[("e", "11:30")],
                candidate_page=after, raw=raw)


def test_conserve_only_prior_publication():
    proof = delivery()
    bound = prior_delivery(**proof)
    assert bound.pop("published_delivery_binding")[2] == proof["archived_page"]["diagnostics"]["layout_revision"]
    assert bound == proof["current_row"] and bound["coverage_basis"] == "unknown"


@pytest.mark.parametrize("key,delta", [
    ("archived_row", {"delivery_gap": True}), ("current_row", {"page_state": "REVIEW_REQUIRED"}),
    ("current_row", {"manual_reviewed": True}), ("current_page", {"gaps": ["stale"]}),
    ("candidate_page", {"entities": [{"time": "11:31"}]}),
    ("candidate_page", {"geometry": geometry({})}), ("archived_row", {"page": 2}),
])
def test_refuse_unproven_continuity(key, delta):
    proof = delivery()
    proof[key].update(delta)
    with pytest.raises(ValueError):
        prior_delivery(**proof)


def test_delivery_tuple_and_alias_set_are_exact():
    proof = delivery()
    proof["current_ready"].append(("e", "11:30"))
    with pytest.raises(ValueError, match="preimage"):
        prior_delivery(**proof)
    a = prior_delivery(**delivery())
    b = dict(a, ref="second#p1")
    refs = [a["ref"], b["ref"]]
    check_aliases(refs, [a, b])
    for rows in ([a], [a, a], [a, dict(b, published_delivery_binding=["other"])]):
        with pytest.raises(ValueError, match="aliases"):
            check_aliases(refs, rows)
