"""Trace delivery files and employee folders to the current scan and event tables."""

import json
from collections import Counter, defaultdict

from core.pipeline.completion import track_progress
from core.drive.scan.inventory import read_inventory
from core.events.extraction.writers import write_rows_csv
from core.tools.recupero_lacune.inventory import read_rows
from .scopes import employee


def extraction_errors(path):
    # Extraction metadata precedes the much larger document layout.
    with path.open(encoding="utf-8-sig") as stream:
        prefix = []
        for line in stream:
            if line.startswith('  "document":'):
                metadata = json.loads("".join(prefix).rstrip().removesuffix(",") + "}")
                break
            prefix.append(line)
        else:
            metadata = json.loads("".join(prefix))
    return [str(item["page_no"]) for item in metadata.get("extraction", {}).get("page_errors", [])]


def lot_name(group, root):
    return root.parent.name if root.name == "artifacts" and root.parent.name != group else group


def inventory(group, roots, folder, additions=None, *, semantic_sources=None, allow_revisions=False):
    files, folders, links = [], {}, []
    additions = additions or Counter()
    for index, root in enumerate(roots, 1):
        inventory_data = read_inventory(root)
        scan = {"root_id": inventory_data["root_id"], "files": inventory_data["included"]}
        root_id = scan["root_id"]
        lot = lot_name(group, root)
        links.append(f"- [{lot}](https://drive.google.com/drive/folders/{root_id})")
        inc = json.loads((root / "documents/included_documents.index.json").read_bytes())["files"]
        exc = json.loads((root / "documents/excluded_documents.index.json").read_bytes())["files"]
        paths = semantic_sources[root] if semantic_sources else None
        events_dir = paths["parsed"] if paths else root / "events"
        pages, errors = Counter(), defaultdict(list)
        if isinstance(events_dir, dict):
            from core.semantic.publication import read_documents
            records = (p['page_record'] for doc in read_documents(root, 'parsed', events_dir)
                       for p in doc['pages'])
        else:
            records = read_rows(events_dir / "pages.csv")
        raw = Counter()
        for row in records:
            fid = row["source_file_id"]
            pages[fid] += 1
            if isinstance(events_dir, dict):
                raw[fid] += int(row["events_extracted"])
            if row["parse_error"] or row["decision"].startswith("error"):
                errors[fid].append(row["page_no"])
        if not isinstance(events_dir, dict):
            raw = Counter(r["source_file_id"] for r in read_rows(events_dir / "events.csv"))
        if paths:
            total_raw = Counter(r["source_file_id"] for r in read_rows(paths["effective"]/"events.csv"))
            clean = Counter(r["source_file_id"] for r in read_rows(paths["filtered"]/"events.cleaned.csv"))
            if raw - total_raw and not allow_revisions:
                raise ValueError(f"Eventi parser assenti dalla generazione effettiva: {root}")
        else:
            total_raw = raw
            clean = Counter(r["source_file_id"] for r in read_rows(events_dir / "events.cleaned.csv"))
        if clean - total_raw or total_raw.keys() - scan["files"].keys():
            raise ValueError(f"ID o eventi incoerenti in {root}")
        found = inventory_data["report"].get("employees_found", [])

        def register(meta):
            key = (root_id, meta.get("employee_id") or meta["employee"])
            if key not in folders:
                folders[key] = dict(
                    lotto=lot,
                    id_radice=root_id,
                    cartella=meta["employee"],
                    dipendente=employee(group, meta["employee"], meta.get("employee_id")),
                    id_cartella=meta.get("employee_id") or "",
                    link=f"https://drive.google.com/drive/folders/{meta.get('employee_id') or root_id}",
                    file_inclusi=0,
                    file_estratti=0,
                    file_con_eventi=0,
                )
            return folders[key]

        for meta in found:
            register(meta)
        # Partial OCR errors are recorded by the document stage separately from parsing errors.
        report_file = root / "documents/extract_documents_from_index.report.json"
        partial = defaultdict(list)
        if report_file.exists():
            for issue in json.loads(report_file.read_bytes()).get("issues", []):
                if issue.get("code") == "page_extraction_error":
                    partial[issue["source_file_id"]].append(str(issue["page_no"]))
        items = scan["files"].items()
        for fid, meta in track_progress(items, total=len(items), stage=f"{group} | Inventario file lotto {index}/{len(roots)} ({lot})"):
            record = register(meta)
            integrated = total_raw[fid] - raw[fid] if paths else additions[root, fid, "raw"]
            total = raw[fid] + integrated
            filtered = total - clean[fid] - (0 if paths else additions[root, fid, "clean"])
            if fid in inc and (doc := inc[fid]["outputs"].get("doc_json")):
                partial[fid] = extraction_errors(root / "documents" / doc)
            record["file_inclusi"] += 1
            record["file_estratti"] += int(fid in inc)
            record["file_con_eventi"] += int(total > 0)
            status = []
            if fid not in inc:
                status.append(exc.get(fid, {}).get("reason") or "Estrazione non disponibile")
            elif not total:
                status.append("Senza eventi estratti")
            if errors[fid]:
                status.append("Errore di parsing pagina")
            if partial[fid]:
                status.append("Estrazione parziale")
            if filtered:
                status.append("Timbrature di mezzanotte filtrate")
            files.append(
                dict(
                    lotto=lot,
                    dipendente=record["dipendente"],
                    nome=meta["file_name"],
                    id=fid,
                    id_cartella=record["id_cartella"],
                    percorso=meta["drive_path"],
                    link=f"https://drive.google.com/open?id={fid}",
                    pagine=pages[fid],
                    eventi=total,
                    eventi_parser=raw[fid],
                    eventi_integrati=integrated,
                    mezzanotte_filtrate=filtered,
                    pagine_errori=", ".join(errors[fid]),
                    pagine_errori_estrazione=", ".join(partial[fid]),
                    esito=" / ".join(status) or "Con eventi",
                )
            )
    if not files:
        raise ValueError(f"Indice vuoto: {group}")
    write_rows_csv(rows=files, columns=list(files[0]), out_csv=folder / "copertura_file.csv")
    write_rows_csv(
        rows=list(folders.values()),
        columns=list(next(iter(folders.values()))),
        out_csv=folder / "copertura_cartelle.csv",
    )
    return files, links
