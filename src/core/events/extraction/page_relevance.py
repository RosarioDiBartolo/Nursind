"""Positive, employer-independent evidence for non-attendance pages."""

import re

from core.parsing import normalize_text
from .parsers.explicit_punches import explicit_signals
from .parsers.structural_rows import daily_table_header, probable_daily_prefix


BALANCE_ROW = re.compile(
    r"^(?:[A-Z][A-Z0-9]{2,9}|\d[A-Z0-9]{0,8})\s+\(\s*"
    r"(?P<label>.+?)\s+(?P<credit>\d{1,5}(?:[.:]\d{2})?)\s+"
    r"(?P<used>\d{1,5}(?:[.:]\d{2})?)\s+(?P<balance>\d{1,5}(?:[.:]\d{2})?)$", re.I,
)
BALANCE_LABEL = re.compile(
    r"\b(?:ore|permess\w*|recuper\w*|ferie|malatti\w*|festiv\w*\.?|infortunio|assemblea|"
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


def _balance_geometry(view, layout):
    """The last three amounts occupy separate, widely spaced balance columns."""
    try:
        width = float(layout["width"])
        words = sorted(view.words, key=lambda w: float(w["x0"]))
        if len(words) < 5 or width <= 0:
            return False
        amounts = words[-3:]
        if not all(re.fullmatch(r"\d{1,5}(?:[.:]\d{2})?", str(w["text"])) for w in amounts):
            return False
        positions = [float(w["x0"]) for w in amounts]
        return (0 <= float(words[0]["x0"]) < width * .15
                and width * .2 < positions[0] < width * .5
                and all(b-a >= width * .1 for a,b in zip(positions, positions[1:]))
                and float(amounts[-1]["x1"]) <= width)
    except (KeyError, TypeError, ValueError):
        return False


def accounting_continuation(views, layout=None):
    """Recognize a native monthly continuation with positive balance evidence."""
    lines = [view for view in views if view.text.strip()]
    texts = [view.text.strip() for view in lines]
    if not any(re.match(r"stampa\s+del\b", text, re.I) for text in texts[:3]):
        return False
    if not any(re.search(r"\brilevazione\s+del\s+mese\s+di\b", text, re.I) for text in texts[:8]):
        return False
    balances = [index for index, text in enumerate(texts) if _balance_row(text)]
    if not balances or balances[0] > 12:
        return False
    # Preserve the already-proven multi-row grammar. Its new variants (one
    # row, numeric codes or new labels) additionally require column geometry.
    legacy_label = re.compile(r"\b(?:ore|permess\w*|recuper\w*|ferie|malatti\w*|festivit\w*|"
                              r"assenze?|riposo|conged\w*|visita\s+medica|saldo|maternit\w*)\b", re.I)
    legacy = len(balances) >= 2 and all(
        re.match(r"^[A-Z][A-Z0-9]{2,9}\s+\(", texts[index], re.I)
        and legacy_label.search(BALANCE_ROW.fullmatch(texts[index])["label"])
        for index in balances)
    if not legacy and (not layout or not all(_balance_geometry(lines[index], layout) for index in balances)):
        return False
    if len(balances) == 1:
        try:
            if max(float(w["y1"]) for w in layout["words"]) > .25 * float(layout["height"]):
                return False
        except (KeyError, TypeError, ValueError):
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
    # Full-page positive forms: the named concepts must be present together.
    # The caller independently vetoes any credible daily rows or punches.
    if native_layout(meta) or meta.get("method") == "ocr":
        if ({"matricola", "competenze", "imponibile", "netto", "importo", "contributo"} <= terms
                and re.search(r"\bcodice\s+fiscale\b", normalized)):
            return "payroll_statement"
        if {"informativa", "trattamento", "dati", "personali", "consenso", "garante"} <= terms:
            return "privacy_information_form"
        if ({"mandato", "trattamento", "dati", "personali", "delega", "firma"} <= terms
                and terms & {"avvocati", "avvocato", "procura"}):
            return "legal_delegation_form"
    return None


def header_print_timestamp(text, leading_text):
    """A bare header timestamp corroborated by a nearby printed-period label."""
    return bool(re.fullmatch(r"\s*[|!]*\s*\d{1,2}[/.-]\d{1,2}[/.-]\d{2,4}\s+"
                             r"\d{1,2}[:.,]\d{2}(?::\d{2})?\s*[|!]*\s*", text)
                and re.search(r"\bstampa\b", normalize_text(leading_text))
                and re.search(r"\bperiodo\b", normalize_text(leading_text)))
