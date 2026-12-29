from copy import deepcopy

import pytest

from core.events.extraction.bologna_layout import decode_bologna_layout
from core.integration.catalog import catalogue_records
from core.pipeline.fingerprints import fingerprint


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
