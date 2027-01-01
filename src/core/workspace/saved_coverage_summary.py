"""Publish one verified, aggregate-only coverage snapshot at a fixed path."""
from contextlib import ExitStack
from collections import Counter
from datetime import datetime
import json
import os
import re

from core.pipeline.fingerprints import file_digest
from core.workspace.saved_coverage_delta import approved_keys, comparison_keys
from core.workspace.saved_coverage_io import readonly


_REVISION = r"^Workspace \*\*(\d+)\*\* · Archivio \*\*(\d+)\*\*"
_COLUMNS = ("confirmed", "conditional", "undetermined", "incomplete")
_HEADER = ("| Stato operativo | Confermate | Condizionali | Indeterminate | Incomplete dimostrate | Totale |",
           "|---|---:|---:|---:|---:|---:|")
_REASONS = {
    "independent_whole_page_evidence_missing": "Manca una prova indipendente di pagina intera",
    "user_attested_active_complete": "Attestazione manuale senza prova indipendente",
    "unbound_source_layout_projection": "Collegamento tra fonte, geometria e dati da verificare",
    "no_current_evidence": "Nessuna prova attuale",
    "historical_open_zones": "Zone senza verifica sufficiente",
    "historical_unresolved_inventory": "Inventario non risolto",
    "historical_calendar_repeat": "Giorni ripetuti",
    "historical_calendar_gap": "Salti di calendario",
    "historical_open_residual": "Anomalie residue",
    "historical_missing_inventory": "Corrispondenza mancante nel raccordo storico",
    "historical_calendar_or_hold": "Periodo o altro vincolo da chiarire",
    "historical_frame_or_binding": "Collegamento alla pagina da verificare",
    "historical_alias_review": "Riferimenti multipli",
    "ai_archive_scope_unproven": "Lettura archiviata senza prova di pagina intera",
    "ai_archive_binding_unproven": "Lettura archiviata senza vincolo attuale",
    "partial_review": "Revisione parziale",
}


def verified_inputs(accepted, cumulative, *, native_aliases=False):
    """The cumulative producer seals the exact CSV in its adjacent manifest."""
    manifest = cumulative.with_name("impronte.json")
    files = (accepted / "summary.json", accepted / "pages.csv", manifest, cumulative)
    hashes = tuple(file_digest(path) for path in files)
    if json.loads(manifest.read_bytes())["sha256"][cumulative.name] != hashes[-1]:
        raise ValueError("cumulative CSV digest mismatch")
    if native_aliases:
        return (*hashes, file_digest(accepted.parent / "REVISIONI.csv"))
    return hashes


def _n(value):
    return format(value, ",").replace(",", ".")


def _line(label, counts):
    return "| " + label + " | " + " | ".join(
        _n(counts[key]) for key in _COLUMNS) + " | " + _n(sum(counts.values())) + " |"


def _shares(label, counts):
    total = sum(counts.values())
    values = [f"{100 * counts[k] / total:.2f}%".replace(".", ",") if total else "—" for k in _COLUMNS]
    return f"| {label} | " + " | ".join(values) + (" | 100% |" if total else " | — |")


def _reasons(unresolved):
    principal = [(label, unresolved[key]) for key, label in _REASONS.items() if unresolved[key]]
    principal.sort(key=lambda item: -item[1])
    reasons = [f"- {label} · {_n(count)}" for label, count in principal[:5]]
    rest = unresolved.total() - sum(count for _, count in principal[:5])
    if rest:
        reasons.append(f"- Altri motivi · {_n(rest)}")
    return reasons or ["Nessuna pagina indeterminata."]


def _activity(label, counts):
    return (f"| {label} | {_n(counts['pages_with_events'])} | {_n(counts['events'])} | "
            f"{_n(counts['undetermined_without_events'])} |")


def _render(result):
    by_state, coverage = result["by_state"], result["coverage"]
    states = sorted(by_state)
    activity = result["activity_by_state"]
    active = result["attendance"]
    totals = result["coverage_reasons"]
    confirmed, conditional = totals["confirmed"], totals["conditional"]
    aliases = result.get("native_aliases")
    bound = result.get("native_text", {}).get("bound")
    monthly = result.get("native_text", {}).get("month")
    unresolved = totals["undetermined"]
    return "\n".join([
        "# Copertura documentale · ultima verifica",
        "",
        f"Workspace **{result['revision']}** · Archivio **{result['archive_revision']}** · "
        + datetime.now().astimezone().strftime("%d/%m/%Y alle %H:%M:%S %z") + " · [Criteri](CRITERI.md)",
        "",
        f"**Pagine fisiche · {_n(result['pages'])}** · Riferimenti · {_n(result['references'])} · "
        f"Riferimenti aggiuntivi alle stesse pagine · {_n(result['references'] - result['pages'])} · "
        f"Pagine in archivio · {_n(result['archived'])}",
        "",
        *_HEADER,
        *(_line(state, by_state[state]) for state in states),
        _line("**Totale pagine fisiche**", coverage),
        _shares("Quota su tutte le pagine", coverage),
        "",
        "Lo stato operativo serve a suddividere le pagine. La classificazione e l’assenza di eventi "
        "da sole non dimostrano la completezza. Il validatore considera incomplete dimostrate solo le "
        "pagine in cui manca una ripetizione stampata e documentata.",
        "",
        "## Eventi registrati per pagina fisica",
        "",
        "| Stato operativo | Pagine con eventi | Eventi | Pagine indeterminate senza eventi |",
        "|---|---:|---:|---:|",
        *(_activity(state, activity[state]) for state in states),
        _activity("**Totale**", sum(activity.values(), Counter())),
        "",
        f"Pagine con anomalie residue · {_n(result['pages_with_gaps'])}. "
        "Gli eventi sono contati una volta per pagina fisica, prima dell’abbinamento dei turni.",
        "",
        "## Fonti delle prove su tutte le pagine",
        "",
        f"- Revisioni AI attuali riuscite · {_n(confirmed['ai_review_success'])}",
        f"- Letture integrali attestate dal coordinatore nel Workspace · {_n(confirmed['ai_review_receipt'])}",
        f"- Revisioni AI archiviate con portata integrale verificata · {_n(confirmed['ai_archive_success'])}",
        f"- Letture integrali di archivio da indici approvati · {_n(confirmed['ai_whole_page_delta'])}",
        f"- Letture integrali da confronti approvati · {_n(confirmed['ai_whole_page_comparison'])}",
        f"- Conferme indipendenti · {_n(confirmed['independent_whole_page'])}",
        *([f"- Riscontro puntuale sul testo nativo · {_n(confirmed['native_text_match'])} "
           f"su {_n(result['native_text']['checked'])} controllate"] if "native_text" in result else []),
        *([f"  - Di cui su pagine archiviate con conteggio coincidente · {_n(bound['confirmed'])} "
           f"su {_n(bound['checked'])} controllate"] if bound else []),
        *([f"    - Di cui su mesi interi già indeterminati · {_n(monthly['confirmed'])} "
           f"su {_n(monthly['checked'])} controllate, {_n(monthly['events'])} timbrature"] if monthly else []),
        *([f"- Alias con celle e mese intero concordanti su tutti i riferimenti · "
           f"{_n(aliases['confirmed'])} su {_n(aliases['checked'])} controllate",
           f"  - Solo mese intero · {_n(aliases['month_only'])} escluse dalle conferme"]
          if aliases else []),
        f"- Copertura condizionale · {_n(conditional['archive_count_only'])} da archivio e "
        f"{_n(conditional['cumulative_count_only'])} da conferme cumulative",
        f"- Letture archiviate prive di prova della portata integrale, incluse nelle indeterminate · "
        f"{_n(unresolved['ai_archive_scope_unproven'])}",
        "",
        "## Principali motivi delle pagine indeterminate",
        "",
        *_reasons(unresolved),
        "",
        "## Confronto con il perimetro precedente",
        "",
        "Le pagine READY e REVIEW_REQUIRED sono già incluse nei totali sopra.",
        "",
        *_HEADER,
        _line("**Totale presenze**", active),
        _shares("Quota sulle presenze", active),
        "",
        f"Pagine di presenza con anomalie residue · {_n(result['attendance_with_gaps'])}",
        "",
        "### Motivi principali delle indeterminate READY e REVIEW_REQUIRED",
        "",
        *_reasons(result["attendance_reasons"]["undetermined"]),
        "",
        "I motivi storici indicano il primo ostacolo rilevato allora. Il problema potrebbe essere già risolto. "
        "Un conteggio coincidente non dimostra che orari e versi siano invariati. "
        "Le anomalie residue da sole non invalidano una revisione AI completa riuscita.",
        "Una lettura integrale attestata conferma la copertura anche se inattiva. L’integrazione delle timbrature "
        "e le decisioni operative restano separate.",
        *(["La segnalazione sulle 24:00 riguarda i dati già presenti e lascia valida la lettura integrale."]
          if result["comparison_midnight"] else []),
        *(f"<!-- whole-page-delta {digest} -->" for digest in result["whole_page_digests"]),
        *(f"<!-- whole-page-comparison {digest} -->" for digest in result["comparison_digests"]),
        *(["<!-- native-text v1 -->"] if "native_text" in result else []),
        *(["<!-- native-bound v1 -->"] if bound else []),
        *(["<!-- native-month v1 -->"] if monthly else []),
        *(["<!-- native-aliases v1 -->"] if aliases else []),
        "",
    ])


def publish(result, runs, accepted, cumulative, stamps, deltas, comparisons):
    """Exclusive sibling staging prevents two publishers from passing the revision check."""
    if (not result["pages"] or not result["cumulative_supplied"] or result["invalid_references"]
            or result["mixed_aliases"] or result["event_counts_unknown"]
            or result["missing_archived"] or result["missing_cumulative"]
            or result["reasons"]["archive_count_unavailable"] or result["revision"] < result["archive_revision"]
            or sum(result["coverage"].values()) != result["pages"]
            or sum(result["by_state"].values(), Counter()) != result["coverage"]
            or any(result["coverage_reasons"][k].total() != result["coverage"][k] for k in _COLUMNS)
            or sum(result["attendance"].values()) + result["outside_attendance"] != result["pages"]):
        raise ValueError("incomplete coverage snapshot")
    path = accepted.parent / "ULTIMA_RUN.md"
    staging = path.with_name(".ULTIMA_RUN.md.part")
    content = _render(result).encode("utf-8")
    stream = staging.open("xb")
    try:
        with stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        current = verified_inputs(accepted, cumulative, native_aliases="native_aliases" in result)
        if staging.read_bytes() != content or current != stamps:
            raise ValueError("coverage inputs or staged report changed")
        if (len(approved_keys(deltas)) != result["whole_page_matches"]
                or len(comparison_keys(comparisons)) != result["comparison_matches"]):
            raise ValueError("whole-page evidence changed")
        if path.exists():
            prior = path.read_text(encoding="utf-8")
            if "<!-- native-text v1 -->" in prior and "native_text" not in result:
                raise ValueError("Repeat --native-text to preserve the published coverage criteria")
            if "<!-- native-bound v1 -->" in prior and "bound" not in result.get("native_text", {}):
                raise ValueError("Repeat --native-bound to preserve the published coverage criteria")
            if "<!-- native-month v1 -->" in prior and "month" not in result.get("native_text", {}):
                raise ValueError("Repeat --native-month to preserve the published coverage criteria")
            if "<!-- native-aliases v1 -->" in prior and "native_aliases" not in result:
                raise ValueError("Repeat --native-aliases to preserve the published coverage criteria")
            seals = set(re.findall(r"<!-- whole-page-delta ([a-f0-9]{64}) -->", prior))
            comparison_seals = set(re.findall(r"<!-- whole-page-comparison ([a-f0-9]{64}) -->", prior))
            if (not seals.issubset(result["whole_page_digests"])
                    or not comparison_seals.issubset(result["comparison_digests"])):
                raise ValueError("whole-page evidence missing from summary update")
            previous = re.search(_REVISION, prior, flags=re.M)
            if (not previous or int(previous[1]) > result["revision"]
                    or int(previous[2]) > result["archive_revision"]):
                raise ValueError("newer or unrecognized coverage summary")
        with ExitStack() as stack:
            db = readonly(stack, runs / ".workspace.sqlite")
            revision, = db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()
            if int(revision) != result["revision"]:
                raise ValueError("Workspace revision changed")
            os.replace(staging, path)
    except BaseException:
        staging.unlink(missing_ok=True)
        raise
    return path
