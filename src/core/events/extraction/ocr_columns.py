from __future__ import annotations

import re
from collections import defaultdict
from typing import Any

from core.parsing import normalize_text, parse_day_header

from core.events.extraction.models import DocumentLine, ParsedEvent
from core.events.extraction.parsers.base import BaseFormatParser
from core.events.extraction.parsers.common import (
    explicit_punch_row,
    iter_layout_lines,
    to_row_result,
)


class OCRColumnStrategy(BaseFormatParser):
    parser_id = "ocr_columns"
    legacy_doc_format = "ocr_columns"
    _SLOT_ORDER = (
        ("ent_1", "E"),
        ("usc_1", "U"),
        ("ent_2", "E"),
        ("usc_2", "U"),
    )

    def score_document(self, document):
        return 0

    def parse_document(self, document):
        return self._parse_layout_document(document, require_bands=True)

    def _parse_layout_document(self, document: dict[str, Any], *, require_bands=False):
        layout_lines = [line for line in iter_layout_lines(document) if line.text.strip()]
        if not layout_lines:
            return ()

        by_page: dict[int, list[DocumentLine]] = defaultdict(list)
        for line in layout_lines:
            by_page[int(line.page_no or 0)].append(line)

        rows = []
        for page_no in sorted(by_page):
            page_lines = by_page[page_no]
            bands = self._resolve_column_bands(page_lines)
            if require_bands and not bands:
                continue
            for line in page_lines:
                header = parse_day_header(line.text)
                if header is None:
                    continue
                day, dow = header
                events: list[ParsedEvent] = []
                if bands:
                    events.extend(self._events_from_layout_line(line=line, day=day, dow=dow, bands=bands))
                rows.append(to_row_result(day, dow, line, events) if events else explicit_punch_row(line, day, dow))
        return tuple(rows)

    def _resolve_column_bands(self, page_lines: list[DocumentLine]) -> dict[str, tuple[float, float]] | None:
        header_centers: dict[str, float] = {}
        for line in page_lines:
            for word in line.words:
                token = self._normalized_header_token(str(word.get("text") or ""))
                slot = self._header_slot(token)
                if slot is None or slot in header_centers:
                    continue
                try:
                    x0 = float(word["x0"])
                    x1 = float(word["x1"])
                except Exception:
                    continue
                header_centers[slot] = (x0 + x1) / 2.0
            if len(header_centers) == len(self._SLOT_ORDER):
                break

        if len(header_centers) != len(self._SLOT_ORDER):
            return None

        centers = [header_centers[slot] for slot, _ in self._SLOT_ORDER]
        left = centers[0] - (centers[1] - centers[0]) / 2.0
        mid_1 = (centers[0] + centers[1]) / 2.0
        mid_2 = (centers[1] + centers[2]) / 2.0
        mid_3 = (centers[2] + centers[3]) / 2.0
        right = centers[3] + (centers[3] - centers[2]) / 2.0
        return {
            "ent_1": (left, mid_1),
            "usc_1": (mid_1, mid_2),
            "ent_2": (mid_2, mid_3),
            "usc_2": (mid_3, right),
        }

    def _header_slot(self, token: str) -> str | None:
        if token in {"ent1", "entr1"}:
            return "ent_1"
        if token in {"usc1", "usci"} or token.startswith("usc1"):
            return "usc_1"
        if token in {"ent2", "entr2"}:
            return "ent_2"
        if token in {"usc2"} or token.startswith("usc2"):
            return "usc_2"
        return None

    def _normalized_header_token(self, token: str) -> str:
        return re.sub(r"[^a-z0-9]+", "", normalize_text(token))

    def _events_from_layout_line(
        self,
        *,
        line: DocumentLine,
        day: int,
        dow: str,
        bands: dict[str, tuple[float, float]],
    ) -> tuple[ParsedEvent, ...]:
        slot_words: dict[str, list[tuple[int, dict[str, Any]]]] = defaultdict(list)
        for index, word in enumerate(line.words):
            token = str(word.get("text") or "").strip()
            if not token:
                continue
            try:
                x_center = (float(word["x0"]) + float(word["x1"])) / 2.0
            except Exception:
                continue
            slot = self._slot_from_x(x_center, bands)
            if slot is None:
                continue
            slot_words[slot].append((index, word))

        events: list[ParsedEvent] = []
        for slot, kind in self._SLOT_ORDER:
            parsed = self._extract_slot_time(slot_words.get(slot, ()))
            if parsed is None:
                continue
            events.append(
                ParsedEvent(
                    line=line,
                    day=day,
                    dow=dow,
                    event_kind=kind,
                    event_time_hhmm=str(parsed["time_hhmm"]),
                    event_raw=str(parsed["raw_token"]),
                    event_pattern=f"{self.parser_id}:pdf_column:{slot}",
                    source_origin="layout_slot",
                    source_slot=slot,
                    source_word_start=self._int_or_none(parsed.get("word_start")),
                    source_word_end=self._int_or_none(parsed.get("word_end")),
                    source_bbox_x0=self._float_or_none(parsed.get("bbox_x0")),
                    source_bbox_y0=self._float_or_none(parsed.get("bbox_y0")),
                    source_bbox_x1=self._float_or_none(parsed.get("bbox_x1")),
                    source_bbox_y1=self._float_or_none(parsed.get("bbox_y1")),
                    normalized_from=str(parsed["raw_token"]),
                    normalization_kind=str(parsed.get("normalization_kind") or "layout_time_cleanup"),
                )
            )
        return tuple(events)

    def _extract_slot_time(
        self,
        words: list[tuple[int, dict[str, Any]]] | tuple[tuple[int, dict[str, Any]], ...],
    ) -> dict[str, Any] | None:
        if not words:
            return None

        for segment in self._segment_slot_words(words):
            combined = "".join(str(word.get("text") or "").strip() for _, word in segment)
            if not combined:
                continue
            time_hhmm = self._normalize_layout_time(combined)
            if time_hhmm is None:
                continue
            bbox_x0, bbox_y0, bbox_x1, bbox_y1 = self._segment_bbox(segment)
            return {
                "time_hhmm": time_hhmm,
                "raw_token": combined,
                "word_start": segment[0][0],
                "word_end": segment[-1][0],
                "bbox_x0": bbox_x0,
                "bbox_y0": bbox_y0,
                "bbox_x1": bbox_x1,
                "bbox_y1": bbox_y1,
                "normalization_kind": (
                    "layout_segment_cleanup" if len(segment) > 1 else "layout_time_cleanup"
                ),
            }
        return None

    def _segment_slot_words(
        self,
        words: list[tuple[int, dict[str, Any]]] | tuple[tuple[int, dict[str, Any]], ...],
    ) -> list[list[tuple[int, dict[str, Any]]]]:
        segments: list[list[tuple[int, dict[str, Any]]]] = []
        current: list[tuple[int, dict[str, Any]]] = []
        previous_x1: float | None = None
        for item in words:
            word = item[1]
            x0 = self._float_or_none(word.get("x0"))
            x1 = self._float_or_none(word.get("x1"))
            if current and previous_x1 is not None and x0 is not None and (x0 - previous_x1) > 8.0:
                segments.append(current)
                current = []
            current.append(item)
            previous_x1 = x1 if x1 is not None else previous_x1
        if current:
            segments.append(current)
        return segments

    def _segment_bbox(
        self,
        segment: list[tuple[int, dict[str, Any]]],
    ) -> tuple[float | None, float | None, float | None, float | None]:
        x0_values: list[float] = []
        y0_values: list[float] = []
        x1_values: list[float] = []
        y1_values: list[float] = []
        for _, word in segment:
            x0 = self._float_or_none(word.get("x0"))
            y0 = self._float_or_none(word.get("y0"))
            x1 = self._float_or_none(word.get("x1"))
            y1 = self._float_or_none(word.get("y1"))
            if x0 is not None:
                x0_values.append(x0)
            if y0 is not None:
                y0_values.append(y0)
            if x1 is not None:
                x1_values.append(x1)
            if y1 is not None:
                y1_values.append(y1)
        return (
            min(x0_values) if x0_values else None,
            min(y0_values) if y0_values else None,
            max(x1_values) if x1_values else None,
            max(y1_values) if y1_values else None,
        )

    def _slot_from_x(
        self,
        x_center: float,
        bands: dict[str, tuple[float, float]],
    ) -> str | None:
        for slot, (left, right) in bands.items():
            if left <= x_center < right:
                return slot
        return None

    def _normalize_layout_time(self, token: str) -> str | None:
        clean = token.strip().upper().replace("_", "").replace(" ", "")
        if not clean:
            return None

        match = re.search(r"(?P<h>\d{1,2})[:.,](?P<m>\d{2})", clean)
        if match:
            hour = int(match.group("h"))
            minute = int(match.group("m"))
            if self._valid_time(hour, minute):
                return f"{hour:02d}:{minute:02d}"

        digits = re.sub(r"\D", "", clean)
        if len(digits) == 3:
            hour = int(digits[0])
            minute = int(digits[1:])
        elif len(digits) == 4:
            hour = int(digits[:2])
            minute = int(digits[2:])
        else:
            return None
        if not self._valid_time(hour, minute):
            return None
        return f"{hour:02d}:{minute:02d}"

    def _valid_time(self, hour: int, minute: int) -> bool:
        if minute < 0 or minute > 59:
            return False
        if 0 <= hour <= 23:
            return True
        return hour == 24 and minute == 0

    def _word_index_for(self, line: DocumentLine, raw_token: str) -> int | None:
        for index, word in enumerate(line.words):
            if str(word.get("text") or "").strip() == raw_token:
                return index
        return None

    def _float_or_none(self, value: object) -> float | None:
        try:
            return float(str(value))
        except Exception:
            return None

    def _int_or_none(self, value: object) -> int | None:
        try:
            return int(str(value))
        except Exception:
            return None

