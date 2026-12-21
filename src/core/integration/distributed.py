"""Lot-local batches; integration history is the sole merge input."""
import csv
import json
import re
from contextlib import ExitStack, closing
from hashlib import sha256
from pathlib import Path
from uuid import uuid4
from zipfile import ZIP_DEFLATED, ZIP_STORED, ZipFile

from core.drive.fs_utils import atomic_output
from core.drive.io_json import load_json, write_json
from core.events.extraction.versioning import utc_now
from core.integration.contract import CONTRACT
from core.integration.observation_contract import SCHEMA as OBSERVATIONS
from core.integration.agent_bundle import write_agent_contents
from core.integration.reporting import write_report
from core.integration.review import SCHEMA, CSV_FIELDS, INSTRUCTIONS, export_pages, select_lots
from core.integration.service import submission_session
from core.integration.validation import SPATIAL_FIELDS
from core.integration.workspace_review import managed_selections
from core.integration.workspace_review_receive import stage_response
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.pipeline.task_store import run_lease


def _batches(root):
    folder = root.parent / "review" / "batches"
    if folder.resolve() != folder:
        raise ValueError("Directory batch non sicura")
    return folder


def _packages(folder):
    return sorted((p for p in folder.glob("batch_*") if p.is_dir()
                   and p.name.rsplit("_", 1)[-1].isdigit()
                   and p.resolve() == p and (p / "batch.json").is_file()),
                  key=lambda p: int(p.name.rsplit("_", 1)[-1]))


def _chunks(pages, max_pages, budget):
    group, weight = [], 0
    for page, cost in pages:
        if group and (len(group) >= max_pages or weight + cost > budget):
            yield group
            group, weight = [], 0
        group.append(page)
        weight += cost
    if group:
        yield group


def _weight(page, context):
    targets = len(context.get("open_targets") or [])
    return min(6, max(2 if page["status"] in {"UNRECOGNIZED", "UNSUPPORTED"} else 1,
                      1 + targets // 10))


def _identity(run, lot, name, pages):
    return fingerprint([str(run), lot, name, [(p["page_ref"], p["revision"]) for p in pages]])


def _publish_batch(folder, run, entry, chunk):
    pages = [page for page, _, _ in chunk]
    lot = entry["lot"]
    slug = re.sub(r"[^a-zA-Z0-9_-]+", "_", lot).strip("_-")[:48] or "lot"
    numbers = [int(p.name.rsplit("_", 1)[-1]) for p in folder.glob("batch_*")
               if p.name.rsplit("_", 1)[-1].isdigit()]
    number = max(numbers, default=0) + 1
    name = f"batch_{slug}_{number}"
    package = folder / name
    package.mkdir()
    documentary=entry["integration_contract"]==OBSERVATIONS
    response_field="response" if documentary else "csv"
    csv_name=name+(".observations.json" if documentary else ".csv")
    manifest = dict(schema=SCHEMA, run=str(run), created_at=utc_now(), updated_at=utc_now(),
                    lots=[{**entry, response_field: csv_name}],
                    pages=[{**p, response_field: csv_name} for p in pages], errors=[])
    metadata = dict(batch_id=_identity(run, lot, name, pages), name=name, lot=lot,
                    number=number, **{response_field:csv_name}, pages=len(pages), created_at=utc_now(),
                    **({"observations":True} if documentary else {}),
                    **({"workspace":True} if 'workspace_revision' in pages[0] else {}))
    write_json(str(package / "manifest.json"), manifest)
    # A local CSV means a response was received; the template is only in the ZIP.
    with atomic_output(package / (name + ".zip"), mode="w+b") as stream:
        with ZipFile(stream, "w", compression=ZIP_DEFLATED) as archive:
            if documentary:
                write_agent_contents(archive,chunk)
            else:
                archive.write(package / "manifest.json", "manifest.json")
                archive.writestr(csv_name, ",".join([*CSV_FIELDS, *SPATIAL_FIELDS]) + "\r\n")
                archive.writestr("batch.json", json.dumps(metadata, ensure_ascii=False))
                archive.writestr("AGENTS.md", INSTRUCTIONS.replace("integration.csv", csv_name) +
                                 "\nRestituisci il CSV con lo stesso nome, anche se vuoto.\n")
                for page, pdf, context in chunk:
                    archive.writestr(page["pdf"], pdf, compress_type=ZIP_STORED)
                    archive.writestr(page["context"], json.dumps(context, ensure_ascii=False))
    write_json(str(package / "batch.json"), metadata)
    return {**metadata, "zip": str(package / (name + ".zip"))}


def _local_json(path):
    if path.resolve() != path:
        raise ValueError("File review non sicuro")
    return load_json(str(path))


def _batch(run, root, lot, folder):
    meta = _local_json(folder / "batch.json")
    manifest = _local_json(folder / "manifest.json")
    entry, = manifest["lots"]
    pages = manifest["pages"]
    documentary=entry["integration_contract"]==OBSERVATIONS
    response_field="response" if documentary else "csv"
    path=folder/(folder.name+(".observations.json" if documentary else ".csv"))
    if (manifest["schema"] != SCHEMA or Path(manifest["run"]).resolve() != run
            or entry["lot"] != lot or Path(entry["artifacts"]).resolve() != root
            or entry["integration_contract"] not in {CONTRACT,OBSERVATIONS}
            or meta["lot"] != lot or meta["name"] != folder.name
            or meta[response_field] != path.name or entry[response_field] != path.name
            or meta["pages"] != len(pages) or not pages
            or bool(meta.get('workspace')) != all('workspace_revision' in p for p in pages)
            or meta["batch_id"] != _identity(run, lot, folder.name, pages)
            or any(p["lot"] != lot or p[response_field] != path.name for p in pages)):
        raise ValueError("Manifest locale del batch non coerente")
    authorized = {(p["page_ref"], p["revision"]) for p in pages}
    if len(authorized) != len(pages) or path.resolve() != path:
        raise ValueError("Pagine duplicate o CSV non sicuro")
    return meta, path, authorized


def _records(folder, digest, *, all_attempts=False):
    if digest is None and not all_attempts:
        return []
    return [record for path in sorted(folder.glob("attempts/*/attempt.json"),
                                     key=lambda p: (p.stat().st_mtime_ns, p.as_posix()))
            if (record := _local_json(path))["digest"] == digest or all_attempts]


def _state(records):
    if not records:
        return "PENDING"
    record = next((r for r in reversed(records) if r["ingest"]), records[-1])
    result = record.get("result")
    if not result or result["blocked"]:
        return "ERROR"
    if record["ingest"]:
        return "PARTIAL" if result["rejected"] else "INGESTED"
    return "VALIDATED"


def _completed(records):
    return any(r["ingest"] and r.get("result") and not r["result"]["blocked"]
               for r in records)


def _assigned(run, root, lot, folder, *, observations=False):
    for package in _packages(folder):
        meta, path, authorized = _batch(run, root, lot, package)
        if observations is not None and bool(meta.get("observations")) != observations: continue
        if meta.get('workspace'):
            fulfilled = {tuple(pair) for record in _records(package, None, all_attempts=True)
                         if record['ingest'] for pair in record.get('result', {}).get('fulfilled', [])}
            yield from ((lot, ref, rev) for ref, rev in sorted(authorized - fulfilled))
            continue
        digest = sha256(path.read_bytes()).hexdigest() if path.is_file() else None
        if not _completed(_records(package, digest)):
            yield from ((lot, ref, rev) for ref, rev in authorized)


def generate(run, *, lot=None, limit=None, max_pages=30, budget=30, refs=(), observations=False,
             expected=None, criteria=None):
    if max_pages < 1 or budget < 1 or (limit is not None and limit < 1):
        raise ValueError("Dimensione, limite e budget devono essere positivi")
    if refs and lot is None:
        raise ValueError("--page richiede --lot")
    run = Path(run).resolve()
    roots = select_lots(run, lot)
    if refs and len(roots) != 1:
        raise ValueError("--page richiede un solo lotto")
    batches, errors, skipped = [], [], 0
    with progress_operation(f"Generate Review | {run} | {lot or 'tutti'}") as progress:
        progress.set_activity('risoluzione Workspace e selezione')
        selections = managed_selections(roots, expected=expected, refs=refs, criteria=criteria)
        if selections and not observations:
            raise ValueError('I batch Workspace richiedono il formato observations.v2')
        for name, root in roots.items():
            remaining = None if limit is None else limit - sum(b["pages"] for b in batches)
            if remaining == 0:
                break
            folder = _batches(root)
            with run_lease(folder / ".lock"):
                progress.phase(f"Generate Review | {name} | assegnazioni")
                report = dict(lot=name, errors=[], skipped=0, batches=[])
                entry = dict(lot=name, artifacts=str(root), integration_contract=OBSERVATIONS if observations else CONTRACT)
                selection = selections.get(name)
                options = {'selection': selection} if selection else {}
                with closing(export_pages(name, root, report, limit=remaining,
                             refs=refs, excluded=set(_assigned(run, root, name, folder,
                                                               observations=None if selection else observations)),
                             **options,
                             **({"documentary":True} if observations else {}))) as pages:
                    weighted = ((item, _weight(item[0], item[2])) for item in pages)
                    for chunk in _chunks(weighted, max_pages, budget):
                        with progress_operation(f"Generate Review | {name} | ZIP ({len(chunk)} pagine)") as batch_progress:
                            if selection:
                                selection.check()
                            batch = _publish_batch(folder, run, entry, chunk)
                            batch_progress.finish(details=f"batch={batch['name']} | pagine={batch['pages']}")
                        batches.append(batch)
                        report["batches"].append(batch)
                errors.extend(report["errors"])
                skipped += report["skipped"]
                write_json(str(folder / "generation-report.json"), report)
        progress.finish(status="partial" if errors else "success",
                        details=f"batch={len(batches)} | errori={len(errors)} | run={run}")
    return dict(batches=batches, added=len(batches), pages=sum(b["pages"] for b in batches),
                export_errors=errors, skipped=skipped, root=str(run))


def collect(run, *, lot=None, ingest=True, strict=False):
    run = Path(run).resolve()
    roots = select_lots(run, lot)
    results, errors = [], []
    with progress_operation(f"Collect Review | {run} | {lot or 'tutti'}") as progress:
        for name, root in roots.items():
            folder = _batches(root)
            if not folder.is_dir():
                continue
            with run_lease(folder / ".lock"), ExitStack() as stack:
                submit_batch = None
                packages = _packages(folder)
                progress.phase(f"Collect Review | {name}", total=len(packages))
                for package in packages:
                    try:
                        meta, path, authorized = _batch(run, root, name, package)
                        if not path.is_file():
                            continue
                        data = path.read_bytes()
                        digest = sha256(data).hexdigest()
                        records = _records(package, digest)
                        if any(r["ingest"] == ingest and r["strict"] == strict
                               and r.get("result") and not r["result"]["blocked"] for r in records):
                            results.append(dict(batch_id=meta["batch_id"], name=meta["name"], skipped=True))
                            continue
                        attempt = package / "attempts" / uuid4().hex
                        if attempt.resolve() != attempt:
                            raise ValueError("Cartella tentativo non sicura")
                        attempt.mkdir(parents=True)
                        archived = attempt / path.name
                        archived.write_bytes(data)
                        record = dict(batch_id=meta["batch_id"], digest=digest, ingest=ingest,
                                      strict=strict, updated_at=utc_now())
                        try:
                            if meta.get('workspace'):
                                result = stage_response(root, archived, authorized, ingest=ingest)
                                write_json(str(attempt / 'report.json'), result)
                            else:
                                if submit_batch is None:
                                    submit_batch = stack.enter_context(submission_session(root))
                                result = submit_batch(archived, ingest=ingest, strict=strict,
                                                authorized=authorized, anchored_contract=True,
                                                batch_id=meta["batch_id"])
                                write_report(attempt, result, observation_batch=path.suffix.lower()==".json")
                            record["result"] = {k: result[k] for k in
                                                ("total", "accepted", "rejected", "persisted", "blocked")}
                            if meta.get('workspace'):
                                record['result']['fulfilled'] = result['fulfilled']
                        except (ValueError, KeyError, OSError, RuntimeError, csv.Error) as exc:
                            record["error"] = str(exc)
                            write_json(str(attempt / "attempt.json"), record)
                            raise
                        write_json(str(attempt / "attempt.json"), record)
                        results.append(dict(batch_id=meta["batch_id"], name=meta["name"],
                                            skipped=False, report_dir=str(attempt), **record["result"]))
                        if result["blocked"]:
                            errors.append(dict(batch=package.name, error="strict_blocked"))
                    except (ValueError, KeyError, OSError, RuntimeError, csv.Error) as exc:
                        errors.append(dict(batch=package.name, error=str(exc)))
                    finally:
                        progress.advance()
        totals = {k: sum(r.get(k, 0) for r in results)
                  for k in ("total", "accepted", "rejected", "persisted")}
        progress.finish(status="failed" if errors and not totals["persisted"] else
                        "partial" if errors or totals["rejected"] else "success",
                        details=f"persistite={totals['persisted']} | errori={len(errors)}")
    return dict(results=results, errors=errors, skipped=sum(r["skipped"] for r in results), **totals)


def status(run, *, lot=None):
    run = Path(run).resolve()
    roots = select_lots(run, lot)
    batches = []
    for name, root in roots.items():
        folder = _batches(root)
        if not folder.is_dir():
            continue
        with run_lease(folder / ".lock"):
            for package in _packages(folder):
                meta, path, _ = _batch(run, root, name, package)
                digest = sha256(path.read_bytes()).hexdigest() if path.is_file() else None
                records = _records(package, digest)
                batches.append({**meta, "state": _state(records),
                                "zip": str(package / (package.name + ".zip")),
                                "latest": records[-1] if records else None})
    return dict(root=str(run), batches=batches, total=len(batches),
                counts={s: sum(b["state"] == s for b in batches)
                        for s in ("PENDING", "VALIDATED", "PARTIAL", "INGESTED", "ERROR")})
