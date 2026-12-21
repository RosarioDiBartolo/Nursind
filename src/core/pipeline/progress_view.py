"""Render the coordinator snapshot on stderr."""

import logging
from shutil import get_terminal_size
import sys
from textwrap import wrap

logger = logging.getLogger(__name__)


class ProgressView:
    def __init__(self):
        self.lines = 0

    def emit(self, snapshot, event, path):
        message = format_snapshot(snapshot)
        status = snapshot["status"]
        stream = sys.stderr
        if not stream.isatty():
            level = logging.ERROR if status == "failed" else logging.INFO
            logger.log(level, "%s | %s | stato=%s | %s", event, message, status, path)
            return
        if self.lines:
            stream.write(f"\x1b[{self.lines}A")
        width = max(20, get_terminal_size().columns - 1)
        lines = wrap(f"{message} | stato={status} | {path}", width=width)
        stream.write("\x1b[J" + "\n".join(lines) + "\n")
        stream.flush()
        self.lines = 0 if event == "fine" else len(lines)


def format_snapshot(s):
    d, p, c = s["documents"], s["pages"], s["coverage"]
    count = str(d["completed"]) if d["total"] is None else f'{d["completed"]}/{d["total"]}'
    if d["percent"] is not None:
        count += f' ({d["percent"]:g}%)'
    text = (f'{s["step"]} | {s["lot"]} | {s["phase"]} | documenti={count}'
            f' in corso={d["active"]} coda={d["queued"] if d["queued"] is not None else "?"}'
            f' nuovi={d["new"]} riusi={d["reused"]} saltati={d["skipped"]}'
            f' parziali={d["partial"]} falliti={d["failed"]} retry={s["retry_attempts"]}')
    if c["total"] is not None:
        text += f' | disponibili={c["available"]}/{c["total"]}'
    if s["step"] == "extract_documents":
        text += (f' | pagine native={p["native"]} OCR={p["ocr"]} riusate={p["reused"]}'
                 f' vuote={p["blank"]} fallite={p["failed"]}')
    else:
        text += f' | byte={s["bytes_transferred"]}'
        if s["bytes_per_second"] is not None:
            text += f' ({s["bytes_per_second"]:.0f} B/s)'
    for name, slot in s["slots"].items():
        text += f' | slot {name}={slot["assigned"]}/{slot["limit"]}'
    if s["waits"]:
        text += ' | attesa ' + ', '.join(f'{name}={n}' for name, n in sorted(s["waits"].items()))
    age = s["last_document_seconds"]
    text += " | ultimo documento=" + ("nessuno" if age is None else f"{age:.1f}s fa")
    if s["step"] == "extract_documents":
        age = s["last_page_seconds"]
        text += " | ultima pagina=" + ("nessuna" if age is None else f"{age:.1f}s fa")
    if s["documents_per_minute"] is not None:
        text += f' | {s["documents_per_minute"]:.1f} PDF/min'
    if s["eta_seconds"] is not None:
        text += f' | ETA {s["eta_seconds"]:.0f}s'
    if s["report"]:
        text += f' | report={s["report"]}'
    return f'{text} | trascorso {s["elapsed_seconds"]:.1f}s'
