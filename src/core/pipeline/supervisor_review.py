"""Export actionable source references for the supervised lots."""

from core.drive.io_json import load_json
from core.events.extraction.writers import write_rows_csv
from core.tools.recupero_lacune.inventory import read_rows


def export_review(block, runs, result, destination):
    rows = []
    lots = {run["folder"]: block / run["artifacts"] for run in runs}
    for lot in result["lots"]:
        name = lot["folder"]
        root = lots[name]
        scan = root / "scan/included.index.json"
        files = load_json(str(scan))["files"] if scan.is_file() else {}
        problems = {}

        def add(fid, page, reason):
            problems.setdefault((fid, str(page or "")), set()).add(reason)

        if lot["status"] == "blocked":
            add("", "", lot["error"])
        checked = {r["step"] for r in lot["stages"] if "check" in r}
        for record in lot["stages"]:
            if record["step"] == "scan":
                for issue in record.get("check", {}).get("issues", []):
                    if issue.get("file_id"):
                        fid = issue["file_id"]
                        files.setdefault(fid, issue)
                        add(fid, "", issue["code"])
        if "extract_documents" in checked:
            for record in lot["stages"]:
                if record["step"] == "extract_documents":
                    for issue in record["check"]["issues"]:
                        fid = issue.get("source_file_id") or issue.get("file_id")
                        if fid:
                            add(fid, issue.get("page_no"), issue.get("code") or "errore estrazione")
        if "extract_events" in checked:
            seen = set()
            with_events = set()
            for row in read_rows(root / "events/pages.csv"):
                fid = row["source_file_id"]
                seen.add(fid)
                if int(row["events_extracted"] or 0):
                    with_events.add(fid)
                if (row["decision"].startswith("error") or row["parse_error"]
                    or int(row.get("events_dropped_missing_year_month") or 0)
                    or int(row.get("rows_without_events") or 0)):
                    add(fid, row["page_no"], row["parse_error"] or row["decision_reason"] or "righe da verificare")
            for fid in seen - with_events:
                add(fid, "", "File senza eventi estratti, verificare la presenza di timbrature")
            for fid, meta in files.items():
                if meta.get("type") != "folder" and fid not in seen:
                    add(fid, "", "Nessuna pagina elaborata")
        for (fid, page), reasons in sorted(problems.items()):
            meta = files.get(fid, {})
            rows.append(dict(lotto=name, file_id=fid, dipendente=meta.get("employee"),
                             file=meta.get("file_name"), pagina=page,
                             link=f"https://drive.google.com/open?id={fid}" if fid else "",
                             motivo=" | ".join(sorted(reasons))))
    write_rows_csv(rows=rows, columns=["lotto", "file_id", "dipendente", "file", "pagina", "link", "motivo"],
                   out_csv=destination)
