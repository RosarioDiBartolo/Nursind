"""Content-addressed, atomic checkpoints for final page analysis."""
from functools import lru_cache
from pathlib import Path
from datetime import date
from core.drive.io_json import load_json, write_json
from core.pipeline.fingerprints import fingerprint
from .versioning import current_parser


@lru_cache(maxsize=1)
def _version():
    return current_parser()["code_fingerprint"]


class PageCheckpoint:
    def __init__(self, directory, document, context, source_path, max_examples):
        self.root = None
        if directory is not None:
            layout = document.get("layout") or {}
            identity = {k:v for k,v in document.items() if k != "layout"}
            identity["layout"] = {**layout, "pages": [fingerprint(p) for p in layout.get("pages", [])]}
            self.root = Path(directory) / fingerprint(
                [_version(), date.today().year, identity, context, str(source_path), max_examples])
        self.reused = 0
        self.parser_reused = 0

    def load(self, page_no):
        if self.root is None:
            return None
        try:
            item = load_json(str(self.root / f"{page_no}.json"))
            data = item["data"]
            if item["sha256"] != fingerprint(data) or data["page"]["page_no"] != page_no:
                return None
            if data["page"].get("quality_state") == "PARSER_ERROR":
                return None  # transient parser errors must be retried
            self.reused += 1
            return data
        except (OSError, ValueError, KeyError, TypeError):
            return None

    def save(self, page_no, data):
        if self.root is not None:
            write_json(str(self.root / f"{page_no}.json"), {"data": data, "sha256": fingerprint(data)})

    def parser_rows(self, parser, document):
        from dataclasses import asdict
        from .models import DocumentLine, ParsedEvent, ParsedRow
        if self.root is None:
            return parser.parse_document(document)
        path = self.root / ("parser-" + parser.parser_id + ".json")
        try:
            item = load_json(str(path))
            data = item["data"]
            if fingerprint(data) != item["sha256"]:
                raise ValueError("Invalid parser checkpoint")
            rows = []
            for raw in data:
                row = dict(raw)
                line = row.pop("line")
                line["words"] = tuple(line["words"])
                events = []
                for raw_event in row.pop("events"):
                    event = dict(raw_event)
                    event_line = event.pop("line")
                    event_line["words"] = tuple(event_line["words"])
                    events.append(ParsedEvent(line=DocumentLine(**event_line), **event))
                printed = row.pop("printed_date")
                rows.append(ParsedRow(line=DocumentLine(**line), events=tuple(events),
                                      printed_date=date.fromisoformat(printed) if printed else None, **row))
            self.parser_reused += 1
            return tuple(rows)
        except (OSError, ValueError, KeyError, TypeError):
            pass
        rows = parser.parse_document(document)
        data = []
        for row in rows:
            raw = asdict(row)
            raw["printed_date"] = row.printed_date.isoformat() if row.printed_date else None
            data.append(raw)
        write_json(str(path), {"data": data, "sha256": fingerprint(data)})
        return rows
