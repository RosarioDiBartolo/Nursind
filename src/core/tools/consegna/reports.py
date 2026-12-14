"""Create delivery reports from indexed files and paired events."""

import hashlib
import logging
import json

from core.pipeline.completion import track_progress
from core.events.extraction.writers import write_rows_csv
from core.tools.recupero_lacune.inventory import read_rows
from core.tools.turni_custom_counts.delivery_pdf import export_counts_pdf
from core.tools.consegna.lacune import export_lacune


def finish_reports(scope, folder, files, links, cache, *, critical=None):
    group = scope.name
    used = set()
    paired_times = set()
    state = json.loads((cache / "conteggi.state.json").read_bytes())

    employees = state["employees"]
    for name in track_progress(employees, total=len(employees), stage=f"{group} | Verifica coppie per dipendente"):
        key = hashlib.sha256(name.encode()).hexdigest()[:20]
        (pairs,) = (cache / "dipendenti" / key / "shifts").glob("*.pairs.csv")
        for row in read_rows(pairs):
            if row["entry_ts"] >= row["exit_ts"]:
                continue
            for side, kind in (("entry", "E"), ("exit", "U")):
                if ref := row.get(side + "_event_ref"):
                    used.add(ref)
                paired_times.add((name, kind, row[side + "_ts"]))
    by_id = {r["id"]: r for r in files}
    for r in files:
        r["senza_coppia"] = 0
    gaps = {}
    for name in track_progress(employees, total=len(employees), stage=f"{group} | Verifica eventi per dipendente"):
        key = hashlib.sha256(name.encode()).hexdigest()[:20]
        for event in read_rows(cache / "dipendenti" / key / "events.cleaned.csv"):
            if (
                event["source_event_ref"] in used
                or (name, event["event_kind"], event["event_ts"]) in paired_times
            ):
                continue
            row = by_id[event["source_file_id"]]
            row["senza_coppia"] += 1
            gaps.setdefault(row["id"], set()).add(int(event["source_page_no"] or 1))
    for r in files:
        r["pagine_senza_coppia"] = ", ".join(map(str, sorted(gaps.get(r["id"], ()))))
        if r["senza_coppia"]:
            r["esito"] += " / Timbrature senza coppia"
    write_rows_csv(rows=files, columns=list(files[0]), out_csv=folder / "copertura_file.csv")
    logging.getLogger(__name__).info("%s | Scrittura rapporti e PDF", group)
    export_lacune(group, folder, files, critical=critical)
    if scope.rule == "in_attesa":
        total = None
        status = "Conteggio sospeso in attesa del criterio confermato."
    else:
        total = sum(int(r["totale"]) for r in read_rows(folder / "conteggi.csv"))
        status = f"{total:,} turni rispondenti al quesito.".replace(",", ".")
    (folder / "QUESITO.md").write_text(f"# {group}\n\n{scope.question}\n\n{status}\n", encoding="utf-8")
    (folder / "verifica_copertura.md").write_text(
        f"# Copertura di {group}\n\n{len(files)} file indicizzati, {sum(bool(r['eventi']) for r in files)} con eventi. "
        f"I turni sono attribuiti all'anno di ingresso. Il criterio di conteggio è riportato in QUESITO.md.\n\n"
        + ("Il CSV delle lacune indica soltanto file e pagine con lacune critiche aperte in Effective. "
           if critical is not None else
           "Il CSV delle lacune indica soltanto file a zero eventi ed errori di parsing o estrazione. ")
        +
        "Timbrature identiche dello stesso dipendente, verso e istante sono coperte dalla stessa coppia.\n\n"
        + "\n".join(links)
        + "\n",
        encoding="utf-8",
    )
    if total is not None:
        export_counts_pdf(folder, status, question=scope.question)
    return total
