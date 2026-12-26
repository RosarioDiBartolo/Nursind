"""Seal and serve exact shadow generations without mutating Workspace or projections."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3
import zlib

from core.documents.pdf_sources import PDFSources
from core.pipeline.fingerprints import fingerprint, code_digest
from core.punch_coverage.audit import _publish, _select
from core.punch_coverage.contract import POLICY as M1_POLICY, SCHEMA as M1_SCHEMA
from core.punch_coverage.coordinator import POLICY as M3_POLICY, SCHEMA as M3_SCHEMA, TERMINAL
from core.punch_coverage.coordinator_journal import SCHEMA as JOURNAL_SCHEMA
from core.punch_coverage.recovery import verify_record
from core.punch_coverage.snapshot import _identity

SCHEMA = "nursind.punch_coverage.explorer_shadow.v1"
POLICY = "m4.shadow.1"
MAX_BYTES = 64 * 1024 * 1024


def digest(value):
    return (
        isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)
    )


def sealed(value):
    return dict(id=fingerprint(value), **value)


def intact(value):
    return isinstance(value, dict) and value.get("id") == fingerprint(
        {k: v for k, v in value.items() if k != "id"}
    )


def diagnostic_path(runs, path):
    root = Path(runs).resolve() / "diagnostics"
    target = Path(path).resolve()
    if root.resolve() != root or not target.is_relative_to(root) or target == root:
        raise ValueError("diagnostics_path_required")
    return target


def read_json(path):
    with Path(path).open("rb") as handle:
        data = handle.read(MAX_BYTES + 1)
    if len(data) > MAX_BYTES:
        raise ValueError("diagnostic_artifact_too_large")
    import hashlib

    return json.loads(data), hashlib.sha256(data).hexdigest()


def workspace_snapshot(runs, selection, revision):
    """One query-only transaction seals Parsed, projection, gaps and all source identities."""
    args = selection["lot"], selection["ref"]
    uri = (Path(runs) / ".workspace.sqlite").resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=3)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        metadata = dict(
            db.execute("SELECT key,value FROM metadata WHERE key IN ('schema','revision')")
        )
        if metadata.get("schema") != 1:
            raise ValueError("workspace_schema")
        if metadata.get("revision") != revision:
            raise ValueError("workspace_revision")
        row = db.execute("SELECT payload FROM pages WHERE lot=? AND ref=?", args).fetchone()
        if row is None:
            raise ValueError("missing_page")
        page = json.loads(row[0])
        identity = _identity(page, selection)
        layout = page["integration_context"]["spatial_context"]
        if fingerprint(layout) != identity.layout_revision:
            raise ValueError("stale_layout_content")
        parser = page["integration_context"]["page"]["parser_run"]
        if (
            not digest(parser.get("parser_fingerprint"))
            or not parser.get("run_id")
            or not parser.get("parser_version")
        ):
            raise ValueError("missing_parser_identity")
        entities = db.execute(
            "SELECT id,payload FROM parsed_entities WHERE lot=? AND ref=? ORDER BY ordinal", args
        ).fetchall()
        gaps = db.execute(
            "SELECT id,payload FROM parsed_gaps WHERE lot=? AND ref=? ORDER BY ordinal", args
        ).fetchall()
        sources = db.execute(
            "SELECT id,kind,origin,active,payload FROM sources WHERE lot=? AND ref=? ORDER BY id",
            args,
        ).fetchall()
        projection = db.execute(
            "SELECT payload FROM detail_projection WHERE lot=? AND ref=?", args
        ).fetchone()
        if projection is None:
            raise ValueError("missing_effective_projection")
        detail = json.loads(zlib.decompress(projection[0]))
        effective = detail["page"]
        if _identity(effective, selection) != identity:
            raise ValueError("stale_effective")
        ready = db.execute(
            "SELECT entity_id,payload FROM ready_projection WHERE lot=? AND ref=? ORDER BY entity_id",
            args,
        ).fetchall()
        parsed = dict(page, entities=[json.loads(x[1]) for x in entities])
        seal = dict(
            identity=identity.record(),
            parser=parser,
            parsed_digest=fingerprint([page, entities, gaps]),
            effective_digest=fingerprint(detail),
            sources_digest=fingerprint(sources),
            ready_digest=fingerprint(ready),
            entity_count=len(entities),
            gap_count=len(gaps),
            source_count=len(sources),
            ready_count=len(ready),
        )
    # Cached PDF bytes verified separately; never render, repair or fetch missing source here.
    if PDFSources(Path(runs) / "sources").resolve(identity.source_digest) is None:
        raise ValueError("source_unavailable")
    return seal, identity, layout, {"parsed": parsed, "effective": effective}


def compare_metrics(record, stages):
    if set(record["metrics"]) != set(stages):
        raise ValueError("stale_stage_set")
    for name, stage in stages.items():
        metric = record["metrics"][name]
        if (
            fingerprint([e for e in stage["entities"] if e["type"] == "event"])
            != metric["events_digest"]
            or sum(e["type"] == "daily_row" and not e.get("excluded") for e in stage["entities"])
            != metric["recognized_rows"]
            or stage.get("quality", {}).get("functional_state") != metric["functional_state"]
        ):
            raise ValueError("stale_stage_evidence")


def load_m3(runs, run_dir, baseline_digest, sample_digest, revision, m1_implementation):
    run_dir = diagnostic_path(runs, run_dir)
    manifest, _ = read_json(run_dir / "manifest.json")
    result, _ = read_json(run_dir / "final.json")
    if (
        not intact(manifest)
        or not intact(result)
        or manifest["id"] != run_dir.name
        or result["run_id"] != manifest["id"]
        or manifest["schema"] != M3_SCHEMA
        or result["schema"] != M3_SCHEMA
        or manifest["policy"] != M3_POLICY
        or result["policy"] != M3_POLICY
        or result["diagnostic_status"] != "DIAGNOSTIC_FINISHED"
        or result["admitted_events"] != 0
    ):
        raise ValueError("invalid_coordinator_generation")
    prov = manifest["provenance"]
    if (
        prov.get("revision"),
        prov.get("baseline_digest"),
        prov.get("sample_digest"),
        prov.get("m1_implementation"),
    ) != (
        revision,
        baseline_digest,
        sample_digest,
        m1_implementation,
    ):
        raise ValueError("stale_coordinator_generation")
    if not (run_dir / "journal").is_dir():
        raise ValueError("missing_journal")
    events = []
    for ordinal, path in enumerate(sorted((run_dir / "journal").glob("*.json")), 1):
        event, _ = read_json(path)
        if (
            ordinal > 4096
            or path.name != f"{ordinal:08d}.json"
            or event["seq"] != ordinal
            or event["previous"] != (events[-1]["id"] if events else None)
            or event["run_id"] != manifest["id"]
            or event["schema"] != JOURNAL_SCHEMA
            or not intact(event)
        ):
            raise ValueError("invalid_journal_chain")
        events.append(event)
    if not events or events[-1]["kind"] != "RUN_TERMINAL" or events[-1]["payload"] != result:
        raise ValueError("unsealed_coordinator_result")
    if result["journal_tip"] != events[-1]["previous"]:
        raise ValueError("coordinator_tip_mismatch")
    entries = {p["identity"]["page_key"]: p for p in manifest["pages"]}
    terminals = {e["page_id"]: e["payload"] for e in events if e["kind"] == "PAGE_TERMINAL"}
    if (
        {p["identity"]["id"] for p in entries.values()} != set(result["pages"])
        or len(entries) != len(manifest["pages"])
        or terminals != result["pages"]
    ):
        raise ValueError("coordinator_page_mismatch")
    return manifest, result, entries


def build_generation(runs, sample_path, baseline_path, run_dir=None):
    sample, sample_digest = read_json(diagnostic_path(runs, sample_path))
    baseline, baseline_digest = read_json(diagnostic_path(runs, baseline_path))
    revision = baseline["revision"]
    if (
        type(revision) is not int
        or sample["revision"] != revision
        or baseline["schema"] != M1_SCHEMA
        or baseline["policy"] != M1_POLICY
        or baseline["mode"] != "shadow"
        or not digest(baseline["implementation"])
        or not 1 <= len(baseline["records"]) <= 64
    ):
        raise ValueError("invalid_baseline")
    samples = {fingerprint([x["lot"], x["ref"]]): x for x in sample["records"]}
    if len(samples) != len(sample["records"]):
        raise ValueError("duplicate_sample")
    indices = {r["index"] for r in baseline["records"]}
    if (
        len(indices) != len(baseline["records"])
        or fingerprint(_select(sample, indices)) != baseline["selection_digest"]
    ):
        raise ValueError("stale_sample_selection")
    entries = {}
    recovery_entries = {}
    m3 = None
    if run_dir is not None:
        manifest, result, recovery_entries = load_m3(
            runs, run_dir, baseline_digest, sample_digest, revision, baseline["implementation"]
        )
        m3 = dict(
            run_id=manifest["id"],
            result_id=result["id"],
            policy=M3_POLICY,
            implementation=manifest["implementation"],
            recovery_implementation=manifest["recovery_implementation"],
        )
    for record in baseline["records"]:
        if record.get("status") not in ("ok", "partial"):
            raise ValueError("baseline_page_failed")
        key = record["identity"]["page_key"]
        if key in entries:
            raise ValueError("duplicate_record")
        selection = {k: samples[key][k] for k in ("lot", "ref", "source_digest")}
        selection["layout_revision"] = record["identity"]["layout_revision"]
        seal, identity, layout, stages = workspace_snapshot(runs, selection, revision)
        verify_record(record, identity, layout)
        compare_metrics(record, stages)
        for obligation in record["obligations"]:
            if obligation["stage"] in stages and set(obligation["entity_ids"]) - {
                fingerprint([identity.record()["id"], e["id"]])
                for e in stages[obligation["stage"]]["entities"]
            }:
                raise ValueError("stale_entity_witness")
        suspect = any(o["status"] in ("OPEN", "CONFLICTING") for o in record["obligations"])
        if (
            record["coverage_status"] != ("SUSPECT" if suspect else "INDETERMINATE")
            or record["scope"] != "partial"
        ):
            raise ValueError("unsupported_coverage_claim")
        recovery = None
        if m3:
            descriptor = recovery_entries[key]
            terminal = result["pages"][identity.record()["id"]]
            reevaluation = terminal["reevaluation"]
            unresolved = [
                o["id"]
                for o in record["obligations"]
                if o["status"] in ("OPEN", "CONFLICTING", "INDETERMINATE")
            ]
            if (
                descriptor["identity"] != identity.record()
                or descriptor["record_digest"] != fingerprint(record)
                or descriptor["layout_digest"] != fingerprint(layout)
                or terminal["state"] not in TERMINAL
                or not intact(reevaluation)
                or reevaluation["baseline_record_digest"] != fingerprint(record)
                or reevaluation["unresolved_digest"] != fingerprint(unresolved)
                or reevaluation["unresolved_obligations"] != len(unresolved)
                or terminal["admitted_events"] != 0
                or reevaluation["admitted_events"] != 0
                or reevaluation["obligations_closed"] != 0
            ):
                raise ValueError("stale_recovery_page")
            recovery = dict(
                state=terminal["state"],
                attempts=terminal["attempts"],
                pending_requests=len(terminal["pending_requests"]),
                candidate_support=reevaluation["candidate_support"],
                limitation=descriptor["limitation"],
                obligations_closed=0,
            )
        entries[key] = sealed(
            dict(selection=selection, snapshot=seal, baseline=record, recovery=recovery)
        )
    if m3 and set(entries) != set(recovery_entries):
        raise ValueError("coordinator_selection_mismatch")
    # A revision advance during build invalidates the batch, never partly publish it.
    last = next(reversed(entries.values()))
    workspace_snapshot(runs, last["selection"], revision)
    return sealed(
        dict(
            schema=SCHEMA,
            policy=POLICY,
            revision=revision,
            mode="shadow_read_only",
            bridge_implementation=code_digest([Path(__file__)]),
            m1_policy=M1_POLICY,
            m1_implementation=baseline["implementation"],
            baseline_digest=baseline_digest,
            sample_digest=sample_digest,
            m3=m3,
            pages=entries,
        )
    )


def generation_path(runs, generation):
    if not digest(generation):
        raise ValueError("invalid_generation")
    return diagnostic_path(
        runs, Path(runs) / "diagnostics" / "punch-coverage-explorer" / (generation + ".json")
    )


def publish_generation(runs, generation):
    if not intact(generation):
        raise ValueError("invalid_generation")
    path = generation_path(runs, generation["id"])
    if path.exists():
        old, _ = read_json(path)
        if old != generation:
            raise ValueError("generation_collision")
    else:
        _publish(path, generation)
    return path


def lookup(runs, *, enabled=False, generation=None, lot=None, ref=None, expected_revision=None):
    """No file or DB access when disabled; never expose stale evidence as current."""
    base = dict(
        schema=SCHEMA,
        policy=POLICY,
        diagnostic_only=True,
        canonical_changed=False,
        gaps_closed=0,
        events_admitted=0,
    )
    if not enabled:
        return dict(base, status="DISABLED")
    if not generation:
        return dict(base, status="UNAVAILABLE", reason="generation_not_configured")
    try:
        value, _ = read_json(generation_path(runs, generation))
        if (
            not intact(value)
            or value["id"] != generation
            or value["schema"] != SCHEMA
            or value["policy"] != POLICY
            or value["mode"] != "shadow_read_only"
            or value["m1_policy"] != M1_POLICY
        ):
            raise ValueError("invalid_generation")
        if value.get("bridge_implementation") != code_digest([Path(__file__)]):
            return dict(base, status="STALE", reason="bridge_policy_changed")
        if type(expected_revision) is not int or value["revision"] != expected_revision:
            return dict(base, status="STALE", reason="generation_revision_mismatch")
        uri = (Path(runs) / ".workspace.sqlite").resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=3)) as db:
            db.execute("PRAGMA query_only=ON")
            current_revision = db.execute(
                "SELECT value FROM metadata WHERE key='revision'"
            ).fetchone()
        if current_revision != (value["revision"],):
            return dict(base, status="STALE", reason="workspace_revision")
        entry = value["pages"].get(fingerprint([lot, ref]))
        if entry is None:
            return dict(base, status="NOT_ANALYZED")
        if not intact(entry) or (entry["selection"]["lot"], entry["selection"]["ref"]) != (
            lot,
            ref,
        ):
            raise ValueError("invalid_page_seal")
        current, identity, layout, stages = workspace_snapshot(
            runs, entry["selection"], value["revision"]
        )
        if current != entry["snapshot"]:
            raise ValueError("stale_snapshot")
        record = entry["baseline"]
        verify_record(record, identity, layout)
        compare_metrics(record, stages)
        witnesses = {
            name: {fingerprint([identity.record()["id"], e["id"]]): e["id"] for e in p["entities"]}
            for name, p in stages.items()
        }
        refs = {
            name: {
                w: witnesses[name][w]
                for o in record["obligations"]
                if o["stage"] == name
                for w in o["entity_ids"]
            }
            for name in stages
        }
        return dict(
            base,
            status="AVAILABLE",
            generation=generation,
            workspace_revision=value["revision"],
            identity=identity.record(),
            parser_identity=current["parser"],
            coverage_state=record["coverage_status"],
            scope=record["scope"],
            limits=record["limits"],
            evidence=record["evidence"],
            structure=record["structure"],
            obligations=record["obligations"],
            entity_witnesses=refs,
            metrics=record["metrics"],
            recovery=entry["recovery"],
            provenance=dict(m1_implementation=value["m1_implementation"], m3=value["m3"]),
            operational_state={
                name: p["quality"]["functional_state"] for name, p in stages.items()
            },
        )
    except FileNotFoundError:
        return dict(base, status="UNAVAILABLE", reason="artifact_missing")
    except ValueError as exc:
        reason = str(exc)
        if reason in {
            "workspace_revision",
            "missing_page",
            "stale_page_identity",
            "stale_layout_content",
            "stale_effective",
            "source_unavailable",
            "missing_parser_identity",
            "missing_effective_projection",
            "stale_snapshot",
            "stale_stage_evidence",
            "stale_stage_set",
        }:
            return dict(base, status="STALE", reason=reason)
        return dict(base, status="UNAVAILABLE", reason="invalid_artifact")
    except (OSError, sqlite3.Error, KeyError, TypeError, zlib.error):
        return dict(base, status="UNAVAILABLE", reason="snapshot_unavailable")
