"""Source-local observations. Only current Effective is a publication baseline."""

from collections import Counter
from pathlib import Path

from core.events.extraction.page_analysis import parse_document_pages
from core.events.extraction.source_context import resolve_source_context
from core.pipeline.fingerprints import fingerprint
from core.workspace import global_parser_replay as replay, analyze_documents as analyze
from core.workspace import analysis_request_recovery as adapter
from core.workspace.analysis_expectations import evaluate_page
from core.workspace.documentary_additions import literal


def events(page):
    return [e for e in page["entities"] if e["type"] == "event" and not e.get("excluded")]


def counts(page):
    return Counter(map(literal, events(page)))


def parse(doc, original, payload, run, effective):
    row = dict(doc_json=str(Path(doc).resolve()))
    ctx = resolve_source_context(row, payload, input_dir=None)
    periods = {}
    for page in original["pages"]:
        n = str(page["page_record"]["page_no"])
        prior = set()
        for p in (page, effective[page["page_ref"]]):
            r = p["page_record"]
            y, m = r.get("page_year"), r.get("page_month")
            if y or m:
                prior.add((int(y or 0), int(m or 0)))
        periods[n] = list(next(iter(prior))) if len(prior) == 1 else [0, 0] if prior else None
    ctx["prior_periods"] = periods
    result, rows, pages, _, _ = parse_document_pages(
        document=payload,
        source_context=ctx,
        source_path=Path("frozen.json"),
        max_unmatched_examples_per_file=0,
    )
    replay.need(result["status"] == "ok", "parser_failed")
    converted = replay.convert_frozen(
        Path(doc).parents[2], doc, original, payload, run, pages, rows
    )
    return {p["page_ref"]: p for p in converted["pages"]}


def trace_page(lot, parsed, current, guard, history):
    layout = parsed["integration_context"]["spatial_context"]
    revision = fingerprint(layout)
    replay.need(revision == parsed["geometry"]["layout_revision"], "frame_mismatch")
    same = revision == current["geometry"].get("layout_revision")
    # Never carry word indices or absence claims across frames.
    target = current if same else dict(parsed, entities=[], gaps=[])
    result = analyze.evaluate(evaluate_page, parsed, target, layout, None)
    identity = dict(
        result["identity"],
        page_sha=fingerprint(current),
        predecessor=dict(parsed_sha256=fingerprint(parsed)),
    )
    requests = analyze.recovery_requests(result, identity)
    trace = dict(
        searches=[result["searches"]], candidates=result["candidates"], recovery_request=requests
    )
    regions = {}
    for req, c, s in adapter.atomic_requests(trace, identity, layout=layout):
        decision = adapter.decide(parsed, layout, req, c, s)
        i = adapter.make_identity(lot, parsed["page_ref"], parsed, identity, req, c, s)
        key = fingerprint([i["roi_id"], decision, i["search_ids"], i["candidate_ids"]])
        hits = [
            h["receipt_sha256"]
            for h in history
            if h["layout_revision"] == revision
            and (
                h["region"]["bbox"] == i["bbox"]
                or set(i["word_indices"]).intersection(h["region"]["word_indices"])
            )
        ]
        regions[key] = dict(
            roi=i["roi_id"],
            request=req["request_id"],
            search=i["search_ids"],
            bbox=i["bbox"],
            words=i["word_indices"],
            decision=decision,
            guard=guard(i, layout),
            history=hits,
            gaps=i["gap_ids"],
        )
    return dict(
        status=result["status"],
        reasons=result["stop_reasons"],
        trace=fingerprint(result),
        frame=revision,
        comparison="effective" if same else "source_only",
        rows=len(result["hypotheses"]["rows"]),
        searches=Counter(s.get("status") for s in result["searches"]),
        candidates=len(result["candidates"]),
        gaps=[g.get("gap_id") for g in result["gaps"]],
        requests=len(requests),
        regions=list(regions.values()),
    )


def additions(current, readings):
    existing = counts(current)
    union = Counter()
    for page in readings.values():
        union |= counts(page)
    result = []
    for stamp, n in (union - existing).items():
        evidence = {}
        for name, page in readings.items():
            anchors = []
            for e in events(page):
                if literal(e) != stamp:
                    continue
                a = e.get("anchor") or {}
                anchors.append(
                    dict(
                        id=e["id"],
                        frame=a.get("layout_revision"),
                        words=a.get("word_indices"),
                        boxes=a.get("boxes"),
                    )
                )
            if anchors:
                evidence[name] = anchors
        result.append(
            dict(
                stamp=stamp,
                extra=n,
                existing=existing[stamp],
                evidence=evidence,
                status="HOLD_DUPLICATE" if existing[stamp] or n > 1 else "HOLD_INDEPENDENT_PROOF",
            )
        )
    return result
