"""Export extraction gaps without treating pairing/filter diagnostics as gaps."""

from reportlab.lib.styles import getSampleStyleSheet
from reportlab.lib.units import mm
from reportlab.platypus import Paragraph, SimpleDocTemplate
from xml.sax.saxutils import escape

from core.events.extraction.writers import write_rows_csv
from core.tools.recupero_lacune.inventory import read_rows


def export_lacune(group, folder, files):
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
    write_rows_csv(rows=issues, columns=list(files[0]), out_csv=folder / "lacune_file.csv")
    styles = getSampleStyleSheet()
    story = [Paragraph(f"Lacune - {escape(group)}", styles["Title"])]
    for row in issues:
        story.append(Paragraph(escape(
            f"{row['dipendente']} | {row['nome']} | {row['esito']} | eventi {row['eventi']}"
        ), styles["BodyText"]))
    if not issues:
        story.append(Paragraph("Nessuna lacuna registrata.", styles["BodyText"]))
    SimpleDocTemplate(str(folder / "lacune_file.pdf"),
                      leftMargin=14 * mm, rightMargin=14 * mm).build(story)
    return len(issues)


def regenerate(delivery):
    """Read saved coverage only; never invoke extraction, filtering or counting."""
    sources = sorted(delivery.glob("*/copertura_file.csv"))
    if not sources:
        raise ValueError(f"Nessuna copertura disponibile in {delivery}")
    for source in sources:
        files = list(read_rows(source))
        if not files:
            raise ValueError(f"Copertura vuota: {source}")
        count = export_lacune(source.parent.name, source.parent, files)
        print(f"{source.parent.name}: {count} file con lacune", flush=True)
