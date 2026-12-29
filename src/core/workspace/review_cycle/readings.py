"""Inspect frozen layouts without transferring word positions between OCR readings."""

from collections import Counter, defaultdict
from hashlib import sha256

from core.documents.ocr_recovery_policy import explicit_clock
from core.events.extraction.parsers.explicit_punches import _COMPACT
from core.pipeline.fingerprints import fingerprint
from core.workspace.attendance_medium import diagnostic_receipt
from core.workspace.global_parser_replay import unpack


def reading(db, page, archive):
    sha, n = page["sha"], page["page"]
    refs = page["_refs"]
    if archive and archive[1].get((sha, n), {}).get("blind"):
        page["hold"] = page["hold"] or "reserved"
    if page["hold"]:
        return None
    details = []
    for lot, ref in refs:
        row = db.execute(
            "SELECT payload FROM detail_projection WHERE lot=? AND ref=?", (lot, ref)
        ).fetchone()
        if not row:
            raise ValueError("missing_detail")
        effective = unpack(row[0])["page"]
        layout = effective["integration_context"]["spatial_context"]
        record = effective["page_record"]
        rev = fingerprint(layout)
        if (
            effective["page_ref"] != ref
            or record["source_digest"] != sha
            or record.get("source_mismatch")
            or int(record["page_no"]) != n
            or layout["page_no"] != n
            or rev != effective["geometry"]["layout_revision"]
        ):
            raise ValueError("unbound_detail")
        details.append((rev, sha256(row[0]).hexdigest()))
    page["details"] = details
    if len({r for r, _ in details}) != 1:
        page["hold"] = "different_alias_layout"
        return None
    original = layout
    page["source"] = "ocr" if any(w.get("confidence") is not None for w in layout["words"]) else "native"
    if archive and page["source"] == "ocr":
        path = archive[0] / "pages" / sha / f"{n:05d}.json.gz"
        if path.is_file():
            try:
                layout, proof = diagnostic_receipt(archive, sha, n, *refs[0], original)
                page["receipt"] = proof["receipt_sha256"]
                page["source"] = "medium"
            except ValueError as exc:
                if str(exc) not in {
                    "medium_diagnostic_reference_changed",
                    "medium_diagnostic_excluded",
                    "medium_old_layout_changed",
                }:
                    raise
                page["medium_hold"] = str(exc)
    page["layout"] = fingerprint(layout)
    return layout, original, effective


def observations(layout):
    """Describe actual signed word positions. Bands are only a sampling feature."""
    bands = defaultdict(set)
    signals = Counter()
    width = layout["width"]
    for word in layout["words"]:
        text = word["text"].strip()
        clock = explicit_clock(text, exact=True)
        if clock:
            signals["literal" if clock[3] else "malformed"] += 1
        elif _COMPACT.fullmatch(text):
            signals["with_accessory_or_border"] += 1
        else:
            continue
        if word.get("line_id") and 0 <= word["x0"] < word["x1"] <= width:
            bands[int(10 * (word["x0"] + word["x1"]) / width)].add(word["line_id"])
    return dict(
        signals=signals,
        bands=sorted(k for k, lines in bands.items() if len(lines) >= 2),
        rotation=layout.get("rotation_ccw"),
        words=len(layout["words"]),
    )


def describe(page):
    obs = page.get("observations", {})
    causes = sorted({reason for a in page["aliases"] for reason in a["diagnostic"]})
    obligations = sorted({reason for a in page["aliases"] for reason in a["delivery"]})
    page["stratum"] = fingerprint(
        [page.get("source"), obs.get("rotation"), obs.get("bands"), obligations, causes, page["hold"]]
    )
    page["input"] = fingerprint(
        [
            page["sha"],
            page["page"],
            page["aliases"],
            page["other_states"],
            page.get("details"),
            page.get("receipt"),
            page["hold"],
        ]
    )
