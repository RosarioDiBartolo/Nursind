"""Paired, in-memory localization checks. Solutions never enter detector input."""

from collections import Counter, defaultdict
from contextlib import closing
from copy import deepcopy
import json
import sqlite3

from core.pipeline.fingerprints import fingerprint
from core.workspace.analysis_expectations import evaluate_page
from core.workspace.document_expectations import events
from core.workspace.global_parser_replay import need


def cohort(root):
    diag = root / "diagnostics"
    excluded = {
        r["source_digest"]
        for f in (diag / "astra-coverage-acceptance-20261227").glob("freeze*/manifest.json")
        for r in json.loads(f.read_bytes())["records"]
    }
    folder = diag / "ocr-v6-medium-20261228/parser-incremental-v1"
    ids = set(json.loads((folder / "comparison-20261228-1423.json").read_bytes())["snapshot_ids"])
    with closing(
        sqlite3.connect((folder / "replay.sqlite").resolve().as_uri() + "?mode=ro", uri=True)
    ) as db:
        refs = {
            (l, d + "#p" + str(n))
            for l, d, s, raw in db.execute("select lot,doc,signature,receipt_ids from snapshots")
            if s in ids
            for n, _ in json.loads(raw)
        }
    truth = defaultdict(list)
    with closing(
        sqlite3.connect(
            (root / "workspace-pre-page-state.sqlite").resolve().as_uri() + "?mode=ro&immutable=1",
            uri=True,
        )
    ) as db:
        for lot, ref, raw in db.execute(
            "select lot,ref,payload from sources where origin='manual' and kind='history'"
        ):
            if (lot, ref) not in refs:
                continue
            item = json.loads(raw)
            sha = item["source_digest"]
            if item.get("action") == "CREATE" and sha not in excluded:
                proof = item["visual_proof"]
                truth[lot, ref].append(
                    (sha, proof["layout_revision"], proof.get("visual_bbox") or proof["ocr_bbox"])
                )
    need(
        len(refs) == 1338 and len(truth) == 18 and sum(map(len, truth.values())) == 29,
        "blind_reference_changed",
    )
    return truth, excluded | {r[0] for a in truth.values() for r in a}


def scrub(page, remove, affected):
    original = page["integration_context"]["spatial_context"]
    layout = {
        k: original[k] for k in ("page_no", "width", "height", "rotation_ccw") if k in original
    }
    layout["words"] = [deepcopy(w) for w in original["words"] if w["word_index"] not in remove]
    words = {w["word_index"]: w for w in layout["words"]}
    layout["lines"] = []
    for line in original["lines"]:
        ids = [i for i in line["word_indices"] if i in words]
        if ids:
            row = dict(
                line_id=line["line_id"],
                word_indices=ids,
                text=" ".join(words[i]["text"] for i in ids),
            )
            for k in ("x0", "y0", "x1", "y1"):
                row[k] = (min if k.endswith("0") else max)(words[i][k] for i in ids)
            layout["lines"].append(row)
    rev = fingerprint(layout)
    sha = page["diagnostics"]["source_digest"]
    diagnostics = dict(source_digest=sha, layout_revision=rev)
    for k in ("punches", "parser_trace", "row_date_evidence"):
        diagnostics[k] = [
            deepcopy(r)
            for r in page["diagnostics"].get(k, [])
            if r.get("line_id") not in affected
            and not remove.intersection(r.get("word_indices", []))
        ]
    return dict(
        page_ref=page["page_ref"],
        geometry=dict(page["geometry"], layout_revision=rev),
        diagnostics=diagnostics,
        entities=[],
        gaps=[],
        integration_context=dict(page=dict(source_digest=sha), spatial_context=layout),
    )


def iou(a, b):
    common = max(0, min(a[2], b[2]) - max(a[0], b[0])) * max(0, min(a[3], b[3]) - max(a[1], b[1]))

    def area(x):
        return (x[2] - x[0]) * (x[3] - x[1])

    return common / max(1e-12, area(a) + area(b) - common)


def match(regions, targets):
    available = set(regions)
    for box in targets:
        if not available:
            break
        best = max(sorted(available), key=lambda b: iou(b, box))
        if iou(best, box) >= 0.5:
            available.remove(best)
    return len(set(regions)) - len(available)


def score(page, targets, kind, controls=None):
    result = Counter()
    for flag, label in ((False, "old"), (True, "new")):
        trace = evaluate_page(page, page, physical_inventory=flag)
        prefix = f"{kind}_{label}_"
        if trace["status"] != "ANALYZED_FROZEN_EVIDENCE":
            result[prefix + "unscorable"] += len(targets) or 1
            continue
        boxes = {
            tuple(b)
            for s in trace["searches"]
            for b in [s.get("recovery_bbox"), *s.get("recovery_bboxes", [])]
            if b
        }
        boxes.update(tuple(c["bbox"]) for c in trace["candidates"] if c.get("bbox"))
        hits = match(boxes, targets)
        if controls is not None:
            if kind == "control":
                controls[label] = boxes
            elif label in controls:
                extra = boxes - controls[label]
                result[prefix + "new_false_alarms"] = len(extra) - match(extra, targets)
        layout = page["integration_context"]["spatial_context"]
        rows = [((r["y0"] + r["y1"]) / 2) / layout["height"] for r in layout["lines"]]
        result[prefix + "multi_line"] = sum(sum(b[1] <= y <= b[3] for y in rows) > 1 for b in boxes)
        result.update(
            {
                prefix + "pages": 1,
                prefix + "signals": len(boxes),
                prefix + "localized": hits,
                prefix + "missed": len(targets) - hits,
                prefix + "unmatched": len(boxes) - hits,
            }
        )
    return result


def trials(page, truth, simulate):
    layout = page["integration_context"]["spatial_context"]

    def norm(box):
        return tuple(
            v / (layout["width"] if j % 2 == 0 else layout["height"]) for j, v in enumerate(box)
        )

    if truth:
        if any(
            sha != page["diagnostics"]["source_digest"] or rev != fingerprint(layout)
            for sha, rev, _ in truth
        ):
            return Counter(real_unscorable=len(truth))
        return score(
            scrub(page, set(), set()),
            [norm(box) if max(box) > 1 else box for _, _, box in truth],
            "real",
        )
    if not simulate:
        return Counter()
    dates = {
        r["line_id"]: r
        for r in page["diagnostics"].get("row_date_evidence", [])
        if r.get("word_indices") and r.get("bbox")
    }
    lines = {r["line_id"]: r for r in layout["lines"]}
    for event in events(page):
        a = event.get("anchor") or {}
        ids = a.get("word_indices")
        line_ids = a.get("line_ids")
        if not ids or not line_ids or len(line_ids) != 1 or len(a.get("boxes") or []) != 1:
            continue
        line = line_ids[0]
        if line not in dates or line not in lines:
            continue
        row = lines[line]
        controls = {}
        result = score(scrub(page, set(), set()), [], "control", controls)
        for kind, remove, target in [
            ("time", ids, a["boxes"][0]),
            ("date", dates[line]["word_indices"], norm(dates[line]["bbox"])),
            ("row", row["word_indices"], norm([row[k] for k in ("x0", "y0", "x1", "y1")])),
        ]:
            result.update(score(scrub(page, set(remove), {line}), [target], kind, controls))
        result["simulated_pages"] = 1
        return result
    return Counter()
