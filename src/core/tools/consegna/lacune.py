"""Export critical Effective gaps; retain coverage-based export for legacy runs."""

from reportlab.lib.styles import getSampleStyleSheet
from reportlab.lib.units import mm
from reportlab.platypus import Paragraph, SimpleDocTemplate
from xml.sax.saxutils import escape

from core.events.extraction.writers import write_rows_csv
from core.tools.recupero_lacune.inventory import read_rows


def critical_selection(scope, sources=None):
    """Use exactly the same document/page selection as the Effective summary."""
    from core.semantic.publication import generation, manifest, published_summary
    from .coverage import lot_name

    selected = {}
    for root in scope.roots:
        info = manifest(root, "effective")
        if sources is not None and generation(root, "effective", info) != sources[root]["effective"]:
            raise ValueError(f"Effective cambiato durante la consegna: {root}")
        summary = published_summary(root, info)
        for fid, item in summary["delivery_files"].items():
            key = (lot_name(scope.name, root), fid)
            if key in selected:
                raise ValueError(f"Identità file duplicata nel gruppo {scope.name}: {key}")
            selected[key] = item
    return selected


def export_lacune(group, folder, files, *, critical=None):
    issues = []
    columns = list(files[0])
    if critical is not None:
        # Page diagnostics in coverage may refer to other, non-critical pages.
        columns = [c for c in columns if c not in {
            "pagine_errori", "pagine_errori_estrazione", "pagine_senza_coppia",
            "senza_coppia", "mezzanotte_filtrate"}]
        columns += ["pagine_da_rivedere", "pagine_lacune_critiche", "lacune_critiche",
                    "osservazioni_ai_non_integrate", "pagine_osservazioni_non_integrate", "motivi_osservazioni",
                    "pagine_review_incomplete", "errori_estrazione"]
        seen = set()
        for row in files:
            key = (row["lotto"], row["id"])
            if key not in critical:
                continue
            if key in seen:
                raise ValueError(f"File duplicato nella copertura: {key}")
            seen.add(key)
            item = critical[key]
            issue = {c: row[c] for c in columns if c in row}
            counts = item["counts"]
            details = item.get("page_details", {})
            def pages(kind):
                return ", ".join(str(n) for n in item["pages"]
                                 if details.get(str(n), {}).get("counts", {}).get(kind)
                                 or not details and counts.get(kind))
            reasons = {}
            for entry in details.values():
                for reason, count in entry.get("reasons", {}).items():
                    reasons[reason] = reasons.get(reason, 0) + count
            labels = {"critical": "Lacune critiche", "ai_not_recovered": "Osservazioni AI non integrate",
                      "review_pending": "Revisione da completare", "extraction_error": "Errore di estrazione",
                      "source_mismatch": "Sorgente non coerente"}
            issue.update(esito=" / ".join(labels.get(k, k) for k in counts),
                         pagine_da_rivedere=", ".join(map(str, item["pages"])),
                         pagine_lacune_critiche=pages("critical"),
                         lacune_critiche=counts.get("critical", 0),
                         osservazioni_ai_non_integrate=counts.get("ai_not_recovered", 0),
                         pagine_osservazioni_non_integrate=pages("ai_not_recovered"),
                         motivi_osservazioni="; ".join(f"{k}: {v}" for k, v in sorted(reasons.items())),
                         pagine_review_incomplete=pages("review_pending"),
                         errori_estrazione=counts.get("extraction_error", 0))
            issues.append(issue)
        if seen != critical.keys():
            raise ValueError(f"File con lacune critiche assenti dalla copertura di {group}")
    else:
        issues = _legacy_issues(files)
    write_rows_csv(rows=issues, columns=columns, out_csv=folder / "lacune_file.csv")
    styles = getSampleStyleSheet()
    story = [Paragraph(f"Lacune - {escape(group)}", styles["Title"])]
    for row in issues:
        detail = (f" | pagine {row['pagine_da_rivedere']} | lacune critiche {row['lacune_critiche']} "
                  f"| AI non integrate {row['osservazioni_ai_non_integrate']} {row['motivi_osservazioni']}"
                  if critical is not None else "")
        story.append(Paragraph(escape(
            f"{row['dipendente']} | {row['nome']} | {row['esito']} | eventi {row['eventi']}{detail}"
        ), styles["BodyText"]))
    if not issues:
        message = "Nessuna lacuna operativa registrata." if critical is not None else "Nessuna lacuna registrata."
        story.append(Paragraph(message, styles["BodyText"]))
    SimpleDocTemplate(str(folder / "lacune_file.pdf"),
                      leftMargin=14 * mm, rightMargin=14 * mm).build(story)
    return len(issues)


def _legacy_issues(files):
    issues = []
    for row in files:
        if not (int(row["eventi"]) == 0 or row["pagine_errori"].strip()
                or row["pagine_errori_estrazione"].strip()):
            continue
        issue = dict(row)
        issue["esito"] = " / ".join(
            part for part in row["esito"].split(" / ")
            if part not in {"Timbrature senza coppia", "Timbrature di mezzanotte filtrate"}
        )
        issues.append(issue)
    return issues


def regenerate(delivery, *, groups=None):
    """Read saved coverage and, for semantic runs, current Effective only."""
    scopes = {scope.name: scope for scope in groups} if groups is not None else None
    sources = sorted(delivery.glob("*/copertura_file.csv"))
    if not sources:
        raise ValueError(f"Nessuna copertura disponibile in {delivery}")
    for source in sources:
        files = list(read_rows(source))
        if not files:
            raise ValueError(f"Copertura vuota: {source}")
        group = source.parent.name
        if scopes is not None and group not in scopes:
            raise ValueError(f"Gruppo non presente nel blocco: {group}")
        critical = critical_selection(scopes[group]) if scopes is not None else None
        count = export_lacune(group, source.parent, files, critical=critical)
        print(f"{source.parent.name}: {count} file con lacune", flush=True)
