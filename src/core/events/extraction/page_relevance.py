"""Positive, employer-independent evidence for non-attendance pages."""

import re

from core.parsing import normalize_text
from .parsers.explicit_punches import explicit_signals
from .parsers.structural_rows import daily_table_header, probable_daily_prefix


BALANCE_ROW = re.compile(
    r"^[A-Z][A-Z0-9]{2,9}\s+\(\s*"
    r"(?P<label>.+?)\s+(?P<credit>\d{1,5}(?:[.:]\d{2})?)\s+"
    r"(?P<used>\d{1,5}(?:[.:]\d{2})?)\s+(?P<balance>\d{1,5}(?:[.:]\d{2})?)$", re.I,
)
BALANCE_LABEL = re.compile(
    r"\b(?:ore|permess\w*|recuper\w*|ferie|malatti\w*|festivit\w*|"
    r"assenze?|riposo|conged\w*|visita\s+medica|saldo|maternit\w*)\b", re.I,
)
BALANCE_SEPARATOR = re.compile(r"[\s_\-–|=]+")


def _balance_amount(token):
    hours, *minutes = re.split(r"[.:]", token)
    if not minutes:
        return "integer", int(hours)
    if int(minutes[0]) < 60:
        return "duration", int(hours) * 60 + int(minutes[0])
    return None, 0


def _balance_row(text):
    match = BALANCE_ROW.fullmatch(text)
    if match is None or not BALANCE_LABEL.search(match["label"]):
        return False
    credit, used, balance = (_balance_amount(match[key]) for key in ("credit", "used", "balance"))
    return credit[0] is not None and credit[0] == used[0] == balance[0] and credit[1] - used[1] == balance[1]


def accounting_continuation(views):
    """Recognize a native monthly continuation with positive balance evidence."""
    lines = [view for view in views if view.text.strip()]
    texts = [view.text.strip() for view in lines]
    if not any(re.match(r"stampa\s+del\b", text, re.I) for text in texts[:3]):
        return False
    if not any(re.search(r"\brilevazione\s+del\s+mese\s+di\b", text, re.I) for text in texts[:8]):
        return False
    balances = [index for index, text in enumerate(texts) if _balance_row(text)]
    if len(balances) < 2 or balances[0] > 12:
        return False
    if any(probable_daily_prefix(text) or daily_table_header(text) or explicit_signals(view, 1, "")
           for view, text in zip(lines, texts)):
        return False
    return all(_balance_row(text) or BALANCE_SEPARATOR.fullmatch(text) for text in texts[balances[0]:])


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


def administrative_form(layout, text, views, meta):
    """Recognize positioned administrative forms with distinct positive labels."""
    normalized = normalize_text(text)
    terms = set(re.findall(r"\b[a-z]+\b", normalized))
    if (meta.get("error") or layout.get("tables")
            or terms & {"cartellino", "cartellini", "timbratura", "timbrature", "transiti"}
            or any(daily_table_header(view.text) for view in views)):
        return None

    # Text fragments alone cannot establish that the recognized form is
    # confined to the top of the page.
    if not layout.get("words"):
        return None
    try:
        height = float(layout["height"])
        positions = [(float(word["y0"]), float(word["y1"])) for word in layout["words"]]
    except (KeyError, TypeError, ValueError):
        return None
    if not all(0 <= start < end <= height for start, end in positions):
        return None
    bottom = max(end for _, end in positions) / height

    if (native_layout(meta) and bottom <= 0.25
            and {"liquidare", "compensare"} <= terms
            and re.search(r"\bper\s+autorizzazione\b", normalized)
            and re.search(r"\bavvertenze\s*:\s*vedi\s+retro\b", normalized)):
        return "settlement_authorization"
    if (bottom <= 0.5 and (native_layout(meta) or meta.get("method") == "ocr")
            and {"cedolino", "matricola", "competenze", "imponibile", "lordo", "netto"} <= terms):
        return "payroll_statement"
    return None


def header_print_timestamp(text, leading_text):
    """A bare header timestamp corroborated by a nearby printed-period label."""
    return bool(re.fullmatch(r"\s*[|!]*\s*\d{1,2}[/.-]\d{1,2}[/.-]\d{2,4}\s+"
                             r"\d{1,2}[:.,]\d{2}(?::\d{2})?\s*[|!]*\s*", text)
                and re.search(r"\bstampa\b", normalize_text(leading_text))
                and re.search(r"\bperiodo\b", normalize_text(leading_text)))
