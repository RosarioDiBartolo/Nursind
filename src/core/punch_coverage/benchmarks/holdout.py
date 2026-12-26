"""Freeze a label-blind, disjoint holdout from a read-only Workspace snapshot."""

import argparse
from collections import Counter, defaultdict
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import zlib

from core.integration.revision_values import event_attributes
from core.pipeline.fingerprints import fingerprint, file_digest, code_digest
from core.semantic.models import event_pairing_status
from core.punch_coverage.audit import _publish

SCHEMA = "nursind.punch_coverage.independent_holdout.v1"
POLICY = "m5.holdout.1"
SEED = "20261226-M5-locked-before-labels-v1"
BLOCKS = ("Blocco 1", "Blocco 2-input")
ARMS = {"ready_reference": (4, 60), "ready_risk": (2, 30), "not_ready_challenge": (2, 30)}
POOL_PER_LOT_ARM = 24


def digest(value):
    return (
        isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)
    )


def document_key(ref):
    return ref.rsplit("#p", 1)[0]


def source_alias(ref):
    name = Path(document_key(ref)).name
    return name.rsplit("__", 1)[0] if "__" in name else None


def exclusion_inventory(paths):
    """Only identity fields imported; no classifications or expected events influence ordering."""
    docs, hashes, aliases, evidence = set(), set(), set(), []
    for path in paths:
        raw = json.loads(path.read_bytes())
        rows = (
            raw
            if isinstance(raw, list)
            else [
                x
                for key in (
                    "records",
                    "cases",
                    "verified_pages",
                    "holds",
                    "documents",
                    "previously_verified_records",
                )
                for x in raw.get(key, [])
                if isinstance(x, dict)
            ]
        )
        count = 0
        for row in rows:
            if not isinstance(row, dict):
                continue
            ref = row.get("ref") or row.get("source_ref")
            sha = (
                row.get("source_digest")
                or row.get("source_sha256")
                or row.get("pdf_sha256")
                or row.get("sha")
            )
            if isinstance(ref, str) and ref:
                docs.add(document_key(ref))
                alias = source_alias(ref)
                if alias:
                    aliases.add(alias)
            if digest(sha):
                hashes.add(sha)
            if ref or digest(sha):
                count += 1
        if not count:
            raise ValueError("exclusion_file_has_no_identity")
        evidence.append(dict(file=str(path), sha256=file_digest(path), identity_rows=count))
    return docs, hashes, aliases, evidence


def risk_signals(row):
    signals = []
    for key in (
        "issues",
        "operational_issues",
        "residual_gaps",
        "delivery_gap",
        "manual_remaining",
    ):
        if row.get(key):
            signals.append(key)
    if row.get("documentary_state") not in ("COMPLETE", None):
        signals.append("documentary_state_not_complete")
    if row.get("review_status") not in ("not_reviewed", None):
        signals.append("prior_review")
    if any(v for k, v in (row.get("ready_by_origin") or {}).items() if k != "parser"):
        signals.append("integration_origin")
    return signals


def candidate_pool(db, excluded, seed):
    docs, hashes, aliases, _ = excluded
    # Compact projection only, no PDF, pixels or raw OCR. One representative per source/arm/lot.
    counts = Counter()
    skipped = Counter()
    by_group = defaultdict(dict)
    for lot, ref, payload in db.execute(
        "SELECT lot,ref,payload FROM explorer_projection WHERE stage='effective' ORDER BY lot,ref"
    ):
        block = lot.split("/", 1)[0]
        if block not in BLOCKS:
            continue
        row = json.loads(payload)
        sha = row.get("source_sha256")
        doc = document_key(ref)
        if not digest(sha):
            skipped["missing_source"] += 1
            continue
        if sha in hashes or doc in docs or source_alias(ref) in aliases:
            skipped["known_document"] += 1
            continue
        state = row.get("state")
        signals = risk_signals(row)
        if not isinstance(state, str):
            skipped["missing_state"] += 1
            continue
        # All states remain eligible for challenge; READY sample is distinct from risk arm.
        arms = ["ready_reference"] if state == "READY" else ["not_ready_challenge"]
        if state == "READY" and signals:
            arms.append("ready_risk")
        for arm in arms:
            counts[(block, lot, arm)] += 1
            rank = fingerprint([seed, arm, sha, ref])
            candidate = dict(
                block=block,
                lot=lot,
                ref=ref,
                source_digest=sha,
                doc_key=doc,
                state=state,
                risk_signals=signals,
                page_kind=row.get("page_kind"),
                rank=rank,
                arm=arm,
            )
            group = by_group[(block, lot, arm)]
            if sha not in group or rank < group[sha]["rank"]:
                group[sha] = candidate
    pool = []
    source_counts = []
    for key, candidates in sorted(by_group.items()):
        source_counts.append(
            dict(
                block=key[0],
                lot=key[1],
                arm=key[2],
                eligible_pages=counts[key],
                eligible_sources=len(candidates),
            )
        )
        pool.extend(sorted(candidates.values(), key=lambda x: x["rank"])[:POOL_PER_LOT_ARM])
    return pool, source_counts, dict(skipped)


def shape(page):
    g = page["geometry"]
    w, h = g["width"], g["height"]
    orientation = "landscape" if w / h > 1.10 else "portrait" if h / w > 1.10 else "square"
    rotation = g.get("rotation_ccw") or 0
    return f"{orientation}:{rotation}"


def enrich(db, pool):
    good = []
    rejected = Counter()
    for c in pool:
        row = db.execute(
            "SELECT payload FROM pages WHERE lot=? AND ref=?", (c["lot"], c["ref"])
        ).fetchone()
        if row is None:
            rejected["missing_page"] += 1
            continue
        p = json.loads(row[0])
        context = p["integration_context"]["page"]
        geom = p["geometry"]
        parser = context.get("parser_run") or {}
        if (
            context.get("source_mismatch")
            or context["source_digest"] != c["source_digest"]
            or not digest(geom.get("layout_revision"))
            or not digest(parser.get("parser_fingerprint"))
        ):
            rejected["invalid_page_identity"] += 1
            continue
        if not geom.get("width") or not geom.get("height"):
            rejected["invalid_frame"] += 1
            continue
        good.append(
            dict(
                c,
                method=context.get("parser_id") or "unknown",
                layout_family=f"{c['page_kind'] or 'unknown'}:{shape(p)}",
                layout_revision=geom["layout_revision"],
                page_no=context["page_no"],
                rotation_ccw=geom.get("rotation_ccw") or 0,
                parser=parser,
                parsed_payload_digest=fingerprint(p),
            )
        )
    return good, dict(rejected)


def choose(pool):
    """Priority: balance lots; challenge also balances parser, proxy layout and state.
    Pilot and confirmatory split is frozen before labels. Never duplicate a PDF or doc.
    """
    used_source, set_docs = set(), set()
    result = []
    for split, quota_index in [("pilot", 0), ("confirmatory", 1)]:
        for block in BLOCKS:
            for arm, quotas in ARMS.items():
                eligible = [x for x in pool if x["block"] == block and x["arm"] == arm]
                lots, methods, layouts, states = Counter(), Counter(), Counter(), Counter()
                for n in range(quotas[quota_index]):
                    remaining = [
                        x
                        for x in eligible
                        if x["source_digest"] not in used_source and x["doc_key"] not in set_docs
                    ]
                    if not remaining:
                        raise ValueError(f"quota_unfilled:{split}:{block}:{arm}:{n}")

                    def rank(x):
                        # READY reference arm only balances lots and seeded page/source rank; no risk or parser score.
                        if arm == "ready_reference":
                            return lots[x["lot"]], x["rank"]
                        return (
                            lots[x["lot"]],
                            states[x["state"]],
                            methods[x["method"]],
                            layouts[x["layout_family"]],
                            x["rank"],
                        )

                    selected = min(remaining, key=rank)
                    used_source.add(selected["source_digest"])
                    set_docs.add(selected["doc_key"])
                    lots[selected["lot"]] += 1
                    methods[selected["method"]] += 1
                    layouts[selected["layout_family"]] += 1
                    states[selected["state"]] += 1
                    result.append(dict(selected, split=split))
    return result


def freeze_predictions(db, row):
    args = row["lot"], row["ref"]
    raw = db.execute("SELECT payload FROM pages WHERE lot=? AND ref=?", args).fetchone()[0]
    parsed = json.loads(raw)
    assert fingerprint(parsed) == row["parsed_payload_digest"]
    parsed["entities"] = [
        json.loads(x[0])
        for x in db.execute(
            "SELECT payload FROM parsed_entities WHERE lot=? AND ref=? ORDER BY ordinal", args
        )
    ]
    detail = db.execute(
        "SELECT payload FROM detail_projection WHERE lot=? AND ref=?", args
    ).fetchone()
    if detail is None:
        raise ValueError("missing_snapshot_effective")
    effective = json.loads(zlib.decompress(detail[0]))["page"]
    if (
        effective["geometry"]["layout_revision"] != row["layout_revision"]
        or effective["integration_context"]["page"]["source_digest"] != row["source_digest"]
    ):
        raise ValueError("stale_snapshot")
    stages = {}
    for name, p in [("parsed", parsed), ("effective", effective)]:
        events = []
        unresolved = 0
        for e in p["entities"]:
            if e["type"] != "event" or e.get("excluded"):
                continue
            if event_pairing_status(e) != "READY":
                unresolved += 1
                continue
            attrs = event_attributes(e)
            events.append(
                dict(
                    date=attrs["date"],
                    time=attrs["time"],
                    direction=attrs["direction"],
                    id=e["id"],
                    origin=e.get("provenance", {}).get("origin"),
                )
            )
        stages[name] = dict(
            functional_state=p["quality"]["functional_state"],
            events=events,
            unresolved_events=unresolved,
            entity_digest=fingerprint(p["entities"]),
        )
    sources = db.execute(
        "SELECT id,kind,origin,active,payload FROM sources WHERE lot=? AND ref=? ORDER BY id", args
    ).fetchall()
    ready = db.execute(
        "SELECT entity_id,payload FROM ready_projection WHERE lot=? AND ref=? ORDER BY entity_id",
        args,
    ).fetchall()
    return dict(
        sample_id=row["sample_id"],
        source_digest=row["source_digest"],
        layout_revision=row["layout_revision"],
        parser=row["parser"],
        stages=stages,
        source_digest_set=fingerprint(sources),
        ready_projection_digest=fingerprint(ready),
    )


def freeze(db_path, revision, paths, seed=SEED):
    excluded = exclusion_inventory(paths)
    uri = Path(db_path).resolve().as_uri() + "?mode=ro&immutable=1"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        if db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone() != (revision,):
            raise ValueError("stale_snapshot_revision")
        pool, counts, skips = candidate_pool(db, excluded, seed)
        enriched, rejected = enrich(db, pool)
        selected = choose(enriched)
        records = []
        predictions = []
        # Sample ID uses a seeded independent order to hide risk/READY/lot allocation from annotators.
        order = sorted(selected, key=lambda x: fingerprint([seed, "blind-order", x["ref"]]))
        for i, row in enumerate(order):
            row = dict(row, sample_id=f"m5-{i:03d}")
            records.append(row)
            predictions.append(freeze_predictions(db, row))
    manifest = dict(
        schema=SCHEMA,
        policy=POLICY,
        seed=seed,
        revision=revision,
        snapshot=Path(db_path).name,
        selector_implementation=code_digest([Path(__file__)]),
        exclusions=excluded[3],
        excluded_unique_docs=len(excluded[0]),
        excluded_unique_source_digests=len(excluded[1]),
        excluded_source_aliases=len(excluded[2]),
        population=counts,
        skipped=skips,
        metadata_rejected=rejected,
        quotas=ARMS,
        pool_per_lot_arm=POOL_PER_LOT_ARM,
        records=records,
        independence="No labels or detector outputs used; disjoint from explicitly inventoried known documents and source digests. Other unregistered historical exposures not certified.",
        estimand="Seeded lot-balanced source-distinct reference and enriched challenge; not population-random page sample; no extrapolation without separate probability design.",
    )
    manifest = dict(id=fingerprint(manifest), **manifest)
    prediction = dict(
        schema="nursind.punch_coverage.frozen_predictions.v1",
        manifest_id=manifest["id"],
        revision=revision,
        records=predictions,
    )
    prediction = dict(id=fingerprint(prediction), **prediction)
    blind = [
        {k: r[k] for k in ("sample_id", "source_digest", "page_no", "rotation_ccw")}
        for r in records
        if r["split"] == "pilot"
    ]
    return (
        manifest,
        prediction,
        dict(
            schema="nursind.punch_coverage.blind_annotation_input.v1",
            manifest_id=manifest["id"],
            records=blind,
        ),
    )


def main(argv=None):
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--snapshot", type=Path, required=True)
    cli.add_argument("--revision", type=int, required=True)
    cli.add_argument("--exclude", type=Path, action="append", required=True)
    cli.add_argument("--out", type=Path, required=True)
    args = cli.parse_args(argv)
    output = args.out.resolve()
    root = (Path("runs") / "diagnostics").resolve()
    if not output.is_relative_to(root) or output == root or output.exists():
        raise ValueError("require_new_diagnostics_subdirectory")
    if (
        not args.snapshot.resolve().is_relative_to(root)
        or args.snapshot.name == ".workspace.sqlite"
    ):
        raise ValueError("require_frozen_backup")
    m, p, b = freeze(args.snapshot, args.revision, args.exclude)
    _publish(output / "manifest.json", m)
    _publish(output / "predictions-sealed.json", p)
    _publish(output / "blind-pilot.json", b)
    print(
        json.dumps(
            dict(
                manifest=m["id"],
                predictions=p["id"],
                counts=dict(Counter(r["split"] for r in m["records"])),
                lot_count=len({r["lot"] for r in m["records"]}),
                method_count=len({r["method"] for r in m["records"]}),
                proxy_layout_count=len({r["layout_family"] for r in m["records"]}),
            )
        )
    )


if __name__ == "__main__":
    main()
