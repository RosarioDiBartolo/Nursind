"""Positive, employer-independent evidence for non-attendance pages."""

import re

from core.parsing import normalize_text


def native_layout(meta):
    """The selected extraction must be native, not OCR over a text layer."""
    return bool(meta and meta.get("has_text_layer") is True
                and meta.get("method") in {"normal", "vertical", "native"}
                and not meta.get("error"))


def accounting_document(text):
    """Return a positive document family, never a decision based on zero events.

    These independent label combinations identify financial and balance tables.
    A punch-table title vetoes exclusion even if it happens to contain balances.
    Callers must additionally check the actual daily and movement evidence.
    """
    terms = set(re.findall(r"\b[a-z]+\b", normalize_text(text)))
    if terms & {"cartellino", "cartellini", "timbratura", "timbrature", "transiti"}:
        return None
    if {"competenze", "imponibile", "descrizione"} <= terms and (
            "matricola" in terms or {"cognome", "nome", "qualifica"} <= terms):
        return "payroll_statement"
    if ({"riepilogo", "contatori", "teorico", "assenze"} <= terms):
        return "attendance_balance_summary"
    if ({"azienda", "mese", "stampa", "motivi"} <= terms
            and len(terms & {"malattia", "permessi", "recupero", "anno", "ore"}) >= 2
            and not terms & {"giorno", "giorni"}):
        return "absence_balance_summary"
    return None


def header_print_timestamp(text, leading_text):
    """A bare header timestamp corroborated by a nearby printed-period label."""
    return bool(re.fullmatch(r"\s*[|!]*\s*\d{1,2}[/.-]\d{1,2}[/.-]\d{2,4}\s+"
                             r"\d{1,2}[:.,]\d{2}(?::\d{2})?\s*[|!]*\s*", text)
                and re.search(r"\bstampa\b", normalize_text(leading_text))
                and re.search(r"\bperiodo\b", normalize_text(leading_text)))
