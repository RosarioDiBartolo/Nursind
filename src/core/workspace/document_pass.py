"""One read-only document snapshot and its saved source variants."""

from collections import defaultdict, Counter
from copy import deepcopy
import gzip
import json
from time import perf_counter
from pathlib import Path

from core.pipeline.fingerprints import fingerprint, file_digest
from core.workspace import global_parser_replay as replay, attendance_medium as medium
from core.workspace.document_expectations import parse, trace_page, additions, counts
from core.workspace.attendance_saved_snapshot import protected
from core.workspace.analysis_request_recovery import receipt_view, previous_history
from core.workspace.geometry_recovery import verify
from core.workspace.document_blind import trials
from core.workspace.analysis_recovery import source_paths, normalized


def inventory(db, folder):
    index = json.loads((folder / "OP-B1-index.json").read_bytes())
    first = folder / "OP-B1-selector.jsonl.gz"
    order = folder / "OP-B3-selector.json.gz"
    replay.need(
        file_digest(first) == index["selector"]
        and file_digest(order)
        == "bbed4eb8a04169a7fdd1b43caa3eddd8623cad25ee06e10ae61cbc4a853a6f5a",
        "selector_changed",
    )
    with gzip.open(first) as f:
        rows = list(map(json.loads, f))
    with gzip.open(order) as f:
        groups = json.load(f)["groups"]
    replay.need(
        sorted(i for g in groups for i in g["lines"]) == list(range(1, len(rows) + 1)), "partition"
    )
    replay.need(protected(db) == index["protected"], "documentary_preimage_changed")
    docs = {
        (l, k): s
        for l, k, s in db.execute(
            "select lot,id,json_extract(payload,'$.source_digest') from documents"
        )
    }
    refs = {(l, k, n): r for l, k, n, r in db.execute("select lot,doc,number,ref from pages")}
    reviewed = set(
        map(
            tuple,
            db.execute(
                "select lot,ref from sources where origin in ('manual','ai') union select lot,ref from canonical_review_history where status='REVIEWED'"
            ),
        )
    )
    aliases = defaultdict(list)
    for r in rows:
        l, k, n = r["lot"], r["doc"], r["page"]
        r["ref"] = refs.pop((l, k, n))
        replay.need(docs[l, k] == r["sha"], "pdf_changed")
        aliases[r["sha"], n].append(r)
    replay.need(
        not refs and len(rows) == 72590 and len(groups) == len(docs) == 17556, "scope_changed"
    )
    for a in aliases.values():
        restricted = any(
            r["state"] == "protected" or r["blind"] or (r["lot"], r["ref"]) in reviewed for r in a
        )
        for r in a:
            r["diagnostic"] = restricted or any(x["state"] == "diagnostic" for x in a)
            r["hold"] = any(
                x["old_hold"] or x["state"] == "hold" or x["aliases"] != len(a) for x in a
            )
    result = []
    for group in groups:
        batch = sorted((rows[i - 1] for i in group["lines"]), key=lambda r: r["page"])
        replay.need(
            {r["sha"] for r in batch} == {group["pdf"]}
            and len({(r["lot"], r["doc"]) for r in batch}) == 1,
            "group_changed",
        )
        result.append(batch)
    return result, aliases


def regional(root, targets):
    history = previous_history(root, targets)
    for path in source_paths(root):
        h = normalized(json.loads(path.read_bytes()), path)
        history[h["source_digest"], h["region"]["page_no"]].append(h)
    count = 0
    for path in (root / "diagnostics/analysis-request-recovery").glob("*/report-3381-*.json"):
        report = verify(json.loads(path.read_bytes()))
        ids = set(report["receipt_ids"])
        for f in (path.parent / "regions").glob("*.json"):
            raw = json.loads(f.read_bytes())
            if raw["checksum"] not in ids:
                continue
            h = receipt_view(raw, f)
            ids.remove(raw["checksum"])
            h["new_ocr"] = bool(raw.get("readings"))
            count += int(h["new_ocr"])
            history[h["source_digest"], h["region"]["page_no"]].append(h)
        replay.need(not ids, "regional_receipts_missing")
    replay.need(count == 161, "regional_scope_changed")
    return history


def document(db, rows, archive, history, run, guard, manifest, truth, simulate, *, profile=None):
    def timed(stage, fn, *args):
        start = perf_counter()
        try:
            return fn(*args)
        finally:
            if profile is not None:
                profile[stage] += perf_counter() - start

    first = rows[0]
    lot, doc, sha = first["lot"], first["doc"], first["sha"]
    (original,) = replay.Workspace._baseline(None, db, lot, doc, parsed=manifest)[0]
    replay.need(
        fingerprint(replay.validate_document(original)) == manifest["document_hashes"][doc],
        "baseline_changed",
    )
    original["pages"].sort(key=lambda p: int(p["page_record"]["page_no"]))
    current = {
        r: replay.unpack(v)["page"]
        for r, v in db.execute(
            "select d.ref,d.payload from pages p join detail_projection d on p.lot=d.lot and p.ref=d.ref where p.lot=? and p.doc=?",
            (lot, doc),
        )
    }
    replay.need(
        set(current) == {r["ref"] for r in rows} and original["source_digest"] == sha, "scope"
    )
    raw = json.loads(Path(doc).read_bytes())
    try:
        payload = replay.frozen_input(raw, original)
    except ValueError as exc:
        if str(exc) == "frozen_layout_unbound":
            layouts = {int(x["page_no"]): x for x in raw.get("layout", {}).get("pages", [])}
            exc.unbound = []
            for page in original["pages"]:
                number = int(page["page_record"]["page_no"])
                rev = page.get("geometry", {}).get("layout_revision")
                context = page.get("integration_context", {}).get("spatial_context")
                if not any(
                    x and fingerprint(x) == rev and int(x["page_no"]) == number
                    for x in (context, layouts.get(number))
                ):
                    exc.unbound.append(number)
        raise
    baseline = {p["page_ref"]: p for p in original["pages"]}
    published = timed("parse", parse, doc, original, payload, run, current)
    variants = [{}, {}]
    proofs = {}
    errors = {}
    alternate = {}
    for j, r in enumerate(rows):
        n = r["page"]
        old = payload["layout"]["pages"][j]
        replay.need(
            int(old["page_no"]) == n
            and fingerprint(old) == current[r["ref"]]["geometry"]["layout_revision"],
            "frame_mismatch",
        )
        if not r["medium_present"]:
            continue
        if baseline[r["ref"]].get("diagnostics", {}).get("signals", {}).get("native_text"):
            errors[n] = "KEEP_NATIVE"
            continue
        try:
            layout, proofs[n] = medium.load_receipt(archive, sha, n, lot, old)
            variants[n % 2][j] = layout
        except (ValueError, OSError) as exc:
            errors[n] = type(exc).__name__
    # Adjacent-period proof always needs the published predecessor.
    for changes in variants:
        if not changes:
            continue
        data = deepcopy(payload)
        for j, layout in changes.items():
            data["layout"]["pages"][j] = layout
        data["document"]["full_text"] = "\n".join(
            str(l["text"]) for x in data["layout"]["pages"] for l in x["lines"]
        )
        parsed = (
            published
            if fingerprint(data) == fingerprint(payload)
            else timed("parse", parse, doc, original, data, run, current)
        )
        for j in changes:
            ref = rows[j]["ref"]
            alternate[ref] = parsed[ref]
    pages = []
    for r in rows:
        n, ref = r["page"], r["ref"]
        effective = current[ref]
        readings = {"published": published[ref]}
        if ref in alternate:
            readings["medium"] = alternate[ref]
        prior = history.get((sha, n), [])
        metrics = Counter()
        if (lot, ref) in truth or (simulate and not r["diagnostic"] and not r["hold"]):
            try:
                metrics = timed(
                    "simulations", trials, baseline[ref], truth.get((lot, ref)), simulate
                )
                if metrics["simulated_pages"]:
                    simulate = False
            except (TypeError, KeyError, ValueError, IndexError, AttributeError):
                metrics["unscorable"] = 1
        traces = {}
        for k, p in readings.items():
            if k == "medium" and p is published[ref]:
                traces[k] = traces["published"]
            else:
                traces[k] = timed("expectations", trace_page, lot, p, effective, guard, prior)
        for k, t in traces.items():
            t.update(
                parsed=sum(counts(readings[k]).values()),
                missing_effective=sum((counts(effective) - counts(readings[k])).values()),
            )
        pages.append(
            dict(
                page=n,
                validation=metrics,
                diagnostic=r["diagnostic"],
                hold=r["hold"],
                history=r["history"],
                aliases=r["aliases"],
                medium=proofs.get(n),
                medium_reason=errors.get(n),
                preimage=fingerprint(effective),
                effective=sum(counts(effective).values()),
                baseline=sum(counts(baseline[ref]).values()),
                gaps=[g.get("gap_id") for g in effective["gaps"]],
                traces=traces,
                regional=[
                    dict(
                        id=h["receipt_sha256"],
                        status=h["status"],
                        ocr=h.get("new_ocr"),
                        binding=(
                            "HOLD_CONTEXT"
                            if h.get("page_ref") != ref
                            or h.get("lot") != lot
                            or h.get("page_sha") != fingerprint(effective)
                            else "HOLD_FRAME"
                            if h["layout_revision"] != effective["geometry"]["layout_revision"]
                            else "CURRENT_PAGE"
                        ),
                        frames=[k for k, t in traces.items() if h["layout_revision"] == t["frame"]],
                    )
                    for h in prior
                ],
                proposals=additions(effective, readings),
            )
        )
    return pages


def summarize(pages):
    totals = Counter(
        refs=len(pages), integrated=0, confirmed=0, gaps_closed=0, new_ready=0, lost=0, executable=0
    )
    for p in pages:
        totals.update(p["validation"])
        totals["diagnostic" if p["diagnostic"] else "candidate"] += sum(
            a["extra"] for a in p["proposals"]
        )
        for t in p["traces"].values():
            totals["readings"] += 1
            for region in t["regions"]:
                if region["decision"] in ("LOCAL_OCR", "CHECK_LOCAL_INK"):
                    totals[
                        "PROTECTED"
                        if p["diagnostic"]
                        else region["guard"]
                        or ("PRIOR" if region["history"] else region["decision"])
                    ] += 1
    return totals
