"""Distributed review packaging and collection; the existing ingest service owns history."""
import csv
import json
import re
from collections import defaultdict
from hashlib import sha256
from pathlib import Path
from uuid import uuid4
from zipfile import ZIP_DEFLATED, ZipFile

from core.drive.fs_utils import atomic_output
from core.drive.io_json import load_json, write_json
from core.events.extraction.versioning import utc_now
from core.integration.contract import CONTRACT
from core.integration.review import SCHEMA, CSV_FIELDS, create_review, select_lots
from core.integration.validation import SPATIAL_FIELDS
from core.integration.workspace import _inside, submit_workspace
from core.pipeline.fingerprints import fingerprint
from core.pipeline.task_store import run_lease


def _root(run):
    run = Path(run).resolve()
    if not run.is_dir() or any(p.casefold() == "artifacts" for p in run.parts):
        raise ValueError("Indicare la directory della run, non gli artifacts")
    root = run / "reviews" / "distributed"
    if root.resolve() != root:
        raise ValueError("Directory distributed non valida")
    return run, root


def _packages(root):
    folder = root / "batches"
    return sorted(p for p in folder.iterdir()
                  if p.is_dir() and not p.is_symlink() and (p / "batch.json").is_file()
                  ) if folder.is_dir() else []


def _chunks(pages, max_pages, budget):
    """Stable document order, bounded effort; do not mix lots."""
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


def _batch_name(lot, workspace, pages):
    slug = re.sub(r"[^a-zA-Z0-9_-]+", "_", lot).strip("_-")[:48] or "lot"
    digest = fingerprint([str(workspace), lot, [(p["page_ref"], p["revision"]) for p in pages]])
    return f"{slug}_batch_{digest[:24]}"


def _prepare_batch_folder(folder, manifest, csv_name, zip_name):
    """Resume only an unpublished folder belonging to the exact same batch."""
    folder.mkdir(parents=True, exist_ok=True)
    if folder.is_symlink() or getattr(folder, "is_junction", lambda: False)():
        raise ValueError(f"Cartella batch non sicura: {folder}")
    allowed = {"manifest.json", csv_name, zip_name}
    for path in folder.iterdir():
        if (path.is_symlink() or not path.is_file()
                or (path.name not in allowed and not
                    (path.name.startswith(".write-") and path.name.endswith(".tmp")))):
            raise ValueError(f"Batch già presente o cartella non recuperabile: {folder.name}")
    local_manifest = folder / "manifest.json"
    if local_manifest.exists():
        previous = load_json(str(local_manifest))
        if any(previous.get(k) != manifest[k] for k in ("schema", "run", "lots", "pages")):
            raise ValueError(f"Manifest batch incompleto non coerente: {folder.name}")
    elif (folder / csv_name).exists() or (folder / zip_name).exists():
        raise ValueError(f"Batch incompleto senza manifest verificabile: {folder.name}")
    write_json(str(local_manifest), manifest)


def _publish_batch(root, workspace, source, entry, pages):
    batch_id = _batch_name(entry["lot"], workspace, pages)
    csv_name = batch_id + ".csv"
    zip_name = batch_id + ".zip"
    folder = root / "batches" / batch_id
    manifest = {**source, "lots": [{**entry, "csv": csv_name}],
                "pages": [{**p, "csv": csv_name} for p in pages], "errors": []}
    metadata = dict(batch_id=batch_id, lot=entry["lot"], workspace=str(workspace),
                    csv=csv_name, pages=len(pages), created_at=utc_now())
    # The distributed lease serializes publishers. A batch is discoverable only
    # once batch.json is published; no directory rename is needed on Windows.
    _prepare_batch_folder(folder, manifest, csv_name, zip_name)
    with atomic_output(folder / csv_name, encoding="utf-8", newline="") as stream:
        fields = [*CSV_FIELDS, *SPATIAL_FIELDS] if entry.get("integration_contract") == CONTRACT else CSV_FIELDS
        csv.writer(stream).writerow(fields)
    instructions = (workspace / "AGENTS.md").read_text(encoding="utf-8")
    instructions += (f"\n\n## Batch distribuito\n"
                     f"Compila esclusivamente {csv_name}, anche se sopra è indicato integration.csv. "
                     "Restituisci il CSV con questo esatto nome, anche se non contiene proposte. "
                     "Non aggiungere pagine o modificare il manifest. Un CSV vuoto non prova "
                     "che tutte le pagine siano state risolte.\n")
    with atomic_output(folder / zip_name, mode="w+b") as stream:
        with ZipFile(stream, "w", compression=ZIP_DEFLATED) as archive:
            archive.write(folder / "manifest.json", "manifest.json")
            archive.write(folder / csv_name, csv_name)
            archive.writestr("batch.json", json.dumps(metadata, ensure_ascii=False))
            archive.writestr("AGENTS.md", instructions)
            for page in pages:
                for key in ("pdf", "context"):
                    archive.write(_inside(workspace, page[key]), page[key])
    # Commit marker written last using the existing retrying atomic writer.
    write_json(str(folder / "batch.json"), metadata)
    return {**metadata, "zip": str(folder / zip_name)}


def _split(run, root, workspace, *, max_pages, budget):
    if max_pages < 1 or budget < 1:
        raise ValueError("Dimensione e budget devono essere positivi")
    workspace = Path(workspace).resolve()
    with run_lease(workspace.parent / ("." + workspace.name + ".lock")):
        source = load_json(str(workspace / "manifest.json"))
        if source.get("schema") != SCHEMA or Path(source["run"]).resolve() != run:
            raise ValueError("Manifest review non valido o appartenente a un'altra run")
        entries = {}
        for entry in source["lots"]:
            name = entry["lot"]
            if name in entries or select_lots(run, name)[name] != Path(entry["artifacts"]).resolve():
                raise ValueError("Lotto duplicato o percorso artefatti non valido")
            if entry.get("integration_contract") not in (None, CONTRACT):
                raise ValueError("Contratto integrazioni non supportato")
            entries[name] = entry
        assigned = set()
        for folder in _packages(root):
            metadata = load_json(str(folder / "batch.json"))
            if metadata["workspace"] == str(workspace):
                assigned.update((p["lot"], p["page_ref"], p["revision"])
                                for p in load_json(str(folder / "manifest.json"))["pages"])
        grouped = defaultdict(list)
        seen = set()
        for page in source["pages"]:
            key = page["lot"], page["page_ref"], page["revision"]
            if key in seen or page["csv"] != entries[page["lot"]]["csv"]:
                raise ValueError("Pagina duplicata o CSV non coerente con il lotto")
            seen.add(key)
            if key in assigned:
                continue
            context = load_json(str(_inside(workspace, page["context"])))
            if context["page"]["page_ref"] != page["page_ref"] or context["revision"] != page["revision"]:
                raise ValueError("Contesto pagina non coerente con il manifest")
            grouped[page["lot"]].append((page, _weight(page, context),
                                         context["page"]["source_doc_json"]))
        (root / "submissions").mkdir(parents=True, exist_ok=True)
        batches = []
        for lot, pages in sorted(grouped.items()):
            ordered = sorted(pages, key=lambda x: (x[2], x[0]["original_page"], x[0]["page_ref"]))
            for chunk in _chunks([(p, w) for p, w, _ in ordered], max_pages, budget):
                batches.append(_publish_batch(root, workspace, source, entries[lot], chunk))
        return dict(batches=batches, added=len(batches), pages=sum(b["pages"] for b in batches),
                    workspace=str(workspace), root=str(root), skipped=len(seen & assigned))


def split(run, workspace, *, max_pages=30, budget=30):
    run, root = _root(run)
    with run_lease(root / ".distributed.lock"):
        return _split(run, root, workspace, max_pages=max_pages, budget=budget)


def generate(run, *, lot=None, limit=None, max_pages=30, budget=30):
    """A fresh snapshot (also used for residual retry), never overwrite old reviews."""
    if max_pages < 1 or budget < 1:
        raise ValueError("Dimensione e budget devono essere positivi")
    run, root = _root(run)
    with run_lease(root / ".distributed.lock"):
        workspace = root / "workspaces" / ("review-" + uuid4().hex)
        result = create_review(run, lot=lot, limit=limit, out=workspace, require_semantic=True)
        return {**_split(run, root, workspace, max_pages=max_pages, budget=budget),
                "export_errors": result["errors"], "export_skipped": result["skipped"]}


def _receipt(folder, digest, ingest):
    return folder / "receipts" / (digest + ("-ingest.json" if ingest else "-validate.json"))


def collect(run, *, inbox=None, ingest=True):
    """Route by the unique filename to a trusted local manifest, never an agent manifest."""
    run, root = _root(run)
    inbox = Path(inbox).resolve() if inbox is not None else root / "submissions"
    if any(p.casefold() == "artifacts" for p in inbox.parts):
        raise ValueError("La cartella submission deve essere esterna agli artifacts")
    inbox.mkdir(parents=True, exist_ok=True)
    results, errors = [], []
    with run_lease(root / ".distributed.lock"):
        packages = {p.name + ".csv": p for p in _packages(root)}
        for path in sorted(inbox.glob("*.csv")):
            folder = packages.get(path.name)
            if folder is None or path.is_symlink():
                errors.append(dict(file=path.name, error="unknown_or_unsafe_submission"))
                continue
            try:
                metadata = load_json(str(folder / "batch.json"))
                manifest = load_json(str(folder / "manifest.json"))
                if (metadata["batch_id"] != folder.name or metadata["csv"] != path.name
                        or Path(manifest["run"]).resolve() != run
                        or len(manifest["lots"]) != 1 or manifest["lots"][0]["csv"] != path.name):
                    raise ValueError("Manifest locale del batch non coerente")
                data = path.read_bytes()
                digest = sha256(data).hexdigest()
                receipt = _receipt(folder, digest, ingest)
                if receipt.is_file():
                    previous = load_json(str(receipt))
                    if not previous["result"]["errors"] and not previous["result"]["blocked"]:
                        results.append(dict(batch_id=folder.name, skipped=True, digest=digest))
                        continue
                # Preserve the exact submitted bytes and keep all reports, even across retries.
                attempt = folder / "attempts" / (digest + "-" + uuid4().hex)
                attempt.mkdir(parents=True)
                (attempt / path.name).write_bytes(data)
                with atomic_output(folder / path.name, mode="wb") as stream:
                    stream.write(data)
                result = submit_workspace(folder, ingest=ingest, report_dir=attempt / "report")
                record = dict(batch_id=folder.name, digest=digest, ingest=ingest,
                              updated_at=utc_now(), result=result)
                receipt.parent.mkdir(parents=True, exist_ok=True)
                write_json(str(receipt), record)
                results.append(dict(batch_id=folder.name, skipped=False, digest=digest,
                                    **{k: result[k] for k in ("total", "accepted", "rejected", "persisted", "blocked", "report_dir")}))
                if result["errors"] or result["blocked"]:
                    errors.append(dict(file=path.name, error="submit_failed", details=result["errors"]))
            except (ValueError, KeyError, OSError, RuntimeError, csv.Error) as exc:
                errors.append(dict(file=path.name, error=str(exc)))
    return dict(results=results, errors=errors, skipped=sum(r["skipped"] for r in results),
                **{k: sum(r.get(k, 0) for r in results)
                   for k in ("total", "accepted", "rejected", "persisted")})


def status(run):
    """Submission status, not proof of page-level semantic completeness."""
    _, root = _root(run)
    batches = []
    with run_lease(root / ".distributed.lock"):
        for folder in _packages(root):
            metadata = load_json(str(folder / "batch.json"))
            records = [load_json(str(p)) for p in sorted((folder / "receipts").glob("*.json"),
                       key=lambda p: (p.stat().st_mtime_ns, p.name))]
            ingested = [r for r in records if r["ingest"]]
            latest = (ingested or records)[-1] if records else None
            state = "PENDING"
            if latest:
                result = latest["result"]
                state = ("ERROR" if result["errors"] or result["blocked"] else
                         "PARTIAL" if result["rejected"] else
                         "INGESTED" if latest["ingest"] else "VALIDATED")
            batches.append({**metadata, "state": state, "submissions": len(ingested),
                            "zip": str(folder / (folder.name + ".zip")),
                            "latest": latest})
    return dict(root=str(root), batches=batches, total=len(batches),
                counts={s: sum(b["state"] == s for b in batches)
                        for s in ("PENDING", "VALIDATED", "PARTIAL", "INGESTED", "ERROR")})
