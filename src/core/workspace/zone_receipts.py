"""Adapters for the existing sealed document, regional and ink formats."""
from core.pipeline.fingerprints import fingerprint
from core.workspace.geometry_recovery import need, verify
from core.workspace.zone_index import HISTORY


def location(row):
    return dict(roi=row["roi"], bbox=row["bbox"], line_id=row.get("line_id"),
                date=row.get("date"), column=row.get("column"), search=row.get("search_id", row.get("search")))


def regional(index, receipt, *, search=None, observed_at=None):
    r = verify(receipt)
    if "identity" in r:
        i = r["identity"]
        pdf, number, frame = i["source_digest"], i["page_no"], i["layout_revision"]
        task = dict(i, roi=i["roi_id"])
        source = i["page_sha"]
    else:
        pdf, number = r["key"].rsplit("-", 1)
        frame, task, source = r["frame"], r["task"], r["source"]
    need((pdf, int(number)) == (index.pdf, index.page), "a2_scope")
    zone = location(task)
    zone["search"] = search
    reads = bool(r.get("readings"))
    index.add(frame, zone, "OCR" if reads else "ink", {"policy": r["policy"]},
              {"effective": source}, source="A2", receipt=r["checksum"], outcome=r["status"],
              reason="Detector storico non affidabile" if "no_glyph" in r["status"].lower() else r["status"],
              reusable=reads and len(r["readings"]) == 2 and r["status"] == "local_review", observed_at=observed_at)


def checkpoint(index, page, digest, policy, source, load):
    need(fingerprint(page) == digest, "checkpoint")
    for row in page["regions"]:
        if not row.get("bbox") or not row.get("roi"):
            continue
        if row["status"] in ("local_review", "reused_local_review", "native_parser_check_ink", "reused_native_parser_check_ink"):
            ref = row.get("receipt")
            r = ref if isinstance(ref, dict) else load(row["roi"])
            need(ref is None or isinstance(ref, dict) or r["checksum"] == ref, "receipt_link")
            need(r["source"] == source and r["policy"] == policy and r["frame"] == page["frame"]
                 and r["status"] == row["status"].removeprefix("reused_")
                 and all(row[k] == v for k, v in r["task"].items()), "task_link")
            regional(index, r, search=row["search"])
            continue
        status = row["status"]
        index.add(page["frame"], location(row), "parser" if status.endswith("parser_recheck") else "A2",
                  {"policy": policy}, {"effective": source, "search": page["search_sha"]},
                  source="A2", receipt=row["receipt"] if isinstance(row.get("receipt"), str) else digest, outcome=status,
                  reason={"prior_overlap": "Sovrapposizione, zona non verificata",
                          "reused_no_glyph_unverified": "Detector storico non affidabile",
                          "no_glyph_unverified": "Detector storico non affidabile"}.get(status, status))


def document(index, record):
    """Pass only documents verified by e2.storage.read."""
    row, = (r for r in record["rows"] if r["page"] == index.page)
    page, = (p for p in record["pages"] if p["page"] == index.page)
    need(row["sha"] == index.pdf and record["dep"] == fingerprint([record["state"], record["source"]]),
         "e2_scope")
    if row["diagnostic"] or page["diagnostic"]:
        return
    seal = fingerprint(record)
    for name, trace in page["traces"].items():
        searches = fingerprint(trace["searches"])
        for r in trace["regions"]:
            if not r.get("bbox"):
                continue
            index.add(trace["frame"], location(r), "parser", {"parser": record["producer"]},
                      {"trace": searches}, source="E2/" + name,
                      receipt=seal, outcome=r["decision"], reason=r["guard"], event=r.get("event_id"))


def ink(index, archive, *, observed_at=None):
    r = verify(archive)
    i = r["identity"]
    need(r["schema"] == "nursind.ink.archive.v1" and r["publication"] == "none"
         and (i["pdf"], i["page"]) == (index.pdf, index.page), "ink_scope")
    pilot = i["schema"] == "ink.pilot.3"
    need(pilot or i["schema"] == "nursind.ink.diagnostic.4", "detector")
    versions = {"detector": i["schema"] if pilot else i["detector"],
                "criterion": i.get("policy"), "scale": i["scale"], "halo": i.get("halo_px")}
    need(pilot or (i["policy"] and i["detector"] and i["search_sha"]), "ink_versions")
    for group in ("regions", "revalidation"):
        for z in r[group]:
            reason = z["reason"]
            negative = reason in ("uniform", "white")
            expected = "negative" if negative else "positive" if reason == "glyph" else "ambiguous"
            need(z["outcome"] == expected, "ink_outcome")
            if negative:
                need(z.get("raster") and not z.get("effective_hits") and not z["glyph"]
                     and not z["context_glyph"] and z.get("same_raster", True), "ink_negative")
            index.add(i["layout"], location(z), "ink", versions,
                      {"effective": i["effective"], "search": i.get("search_sha")},
                      source="INK/" + group, receipt=r["checksum"], outcome=expected,
                      reason=reason, event=z.get("event_id"), observed_at=observed_at,
                      reusable=not pilot and bool(i["policy"]) and reason not in HISTORY
                      and expected != "ambiguous" and bool(z.get("raster")))
