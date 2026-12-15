"""Validate proposals and classify saved integrations against current evidence."""
import csv
import json
import math
import re
from datetime import date, timedelta

from core.integration.catalog import line_key, occupies
from core.parsing import calendar_dow
from core.integration.review_policy import materialization_allowed
from core.pipeline.fingerprints import fingerprint

FIELDS = ["page_ref", "revision", "target", "date", "time", "direction", "bbox"]
SPATIAL_FIELDS = ["word_indices", "point", "line_ids"]


def event_minute(item):
    if item["time"] == "24:00":
        return (date.fromisoformat(item["date"]) + timedelta(days=1)).isoformat() + " 00:00"
    return item["date"] + " " + item["time"]


def target_for(page, key):
    target = page["targets"].get(key)
    if target:
        return target
    if key == "period:" + fingerprint("page")[:24]:
        return {"kind": "period"}
    if key.startswith("event-id:"):
        event = next((e for e in page["protected_events"] if e["event_id"] == key[9:]), None)
        if event:
            return dict(kind="event", line=line_key(event), protected=True, evidence=event)
    refs = page.get("row_refs", {})
    if key.startswith("date:"):
        line = refs.get(key[5:])
        if line:
            return dict(kind="date", line=line)
    if key.startswith("row-date:"):
        day = date.fromisoformat(key[9:]).isoformat()
        matched = [line for line, row in page["row_dates"].items()
                   if row.get("date") == day and not row.get("weekday_mismatch")]
        if len(matched) > 1:
            raise ValueError("Più righe per la data: usare il riferimento esplicito")
        return dict(kind="date", line=matched[0] if matched else key, expected_date=day)
    if key.startswith("new-event:"):
        row_key, sep, slot = key[10:].rpartition(":")
        if sep and re.fullmatch(r"[1-9]\d{0,3}", slot):
            line = refs.get(row_key)
            if row_key.startswith("row-date:"):
                line = target_for(page, row_key)["line"]
            if line:
                return dict(kind="event", line=line, evidence={"line_id": line}, added=True)


def proposals(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream, strict=True)
        headers = reader.fieldnames or []
        allowed = set(FIELDS + SPATIAL_FIELDS) | {"depends_on", "proposal_id", "csv_line", "document", "page", "code", "reason"}
        if not set(FIELDS[:-1]).issubset(headers) or set(headers) - allowed or len(headers) != len(set(headers)):
            raise ValueError("Intestazione CSV non valida")
        while True:
            start = reader.line_num + 1
            row = next(reader, None)
            if row is None:
                break
            values = {k: (row.get(k) or "").strip() for k in [*FIELDS, "depends_on"]}
            values.update({k: row[k].strip() for k in SPATIAL_FIELDS if row.get(k) and row[k].strip()})
            if None in row or None in row.values():
                values["_error"] = "Numero di campi errato"
            yield start, values


def prepare(row, page, target):
    kind = target["kind"]
    value = row["date"]
    expected = r"\d{4}-\d{2}" if kind == "period" else r"\d{4}-\d{2}-\d{2}"
    if not re.fullmatch(expected, value):
        raise ValueError("Formato data errato")
    date.fromisoformat(value + "-01" if kind == "period" else value)
    if target.get("expected_date", value) != value:
        raise ValueError("Data diversa dal riferimento della riga")
    if kind == "event":
        if row["direction"] not in {"E", "U"} or not re.fullmatch(r"(?:(?:[01]\d|2[0-3]):[0-5]\d|24:00)", row["time"]):
            raise ValueError("Timbratura non valida (E/U e HH:MM)")
    elif row["direction"] or row["time"]:
        raise ValueError("Ora o verso su una data")
    box = json.loads(row["bbox"]) if row.get("bbox") else None
    if row.get("bbox") and not (
        isinstance(box, list) and len(box) == 4 and
        all(type(v) in (float, int) and math.isfinite(v) and v >= 0 for v in box)
        and box[0] < box[2] and box[1] < box[3]
    ):
        raise ValueError("Bounding box non valida")
    spatial = {}
    if box and page.get("spatial_context") and row["revision"] == page.get("revision"):
        from dataclasses import asdict
        from core.semantic.anchors import geometry, normalize_box
        from core.semantic.models import SpatialAnchor
        geom = geometry(page["spatial_context"])
        normalized = normalize_box(box,geom)
        if not normalized:
            raise ValueError("Bounding box fuori dalla pagina")
        spatial = asdict(SpatialAnchor(geom["layout_revision"],boxes=(normalized,),method="direct_bbox"))
    if any(row.get(k) for k in SPATIAL_FIELDS):
        from dataclasses import asdict
        from core.semantic.anchors import Anchors
        from core.semantic.models import SpatialAnchor
        layout = page.get("spatial_context")
        if not layout or row["revision"] != page.get("revision"):
            raise ValueError("Ancoraggio senza revisione layout corrente")
        anchors = Anchors(layout)
        if sum(bool(row.get(k)) for k in SPATIAL_FIELDS) + bool(box) > 1:
            raise ValueError("Specificare un solo tipo di ancoraggio")
        if row.get("word_indices"):
            indices = json.loads(row["word_indices"])
            if not isinstance(indices, list) or not indices or any(type(i) is not int or i not in anchors.words for i in indices):
                raise ValueError("Indici parole non validi")
            spatial = asdict(anchors.locate({"word_indices":indices}))
        elif row.get("line_ids"):
            lines = json.loads(row["line_ids"])
            if not isinstance(lines, list) or not lines or any(type(k) is not str or k not in anchors.lines for k in lines):
                raise ValueError("Identificativi righe non validi")
            resolved = [anchors.locate({"line_id": k}, row=True) for k in dict.fromkeys(lines)]
            boxes = tuple(b for a in resolved for b in a.boxes)
            if not boxes or any(not a.boxes for a in resolved):
                raise ValueError("Riga senza posizione verificabile")
            spatial = asdict(SpatialAnchor(anchors.geom["layout_revision"], line_ids=tuple(dict.fromkeys(lines)), boxes=boxes, method="lines"))
        else:
            point = json.loads(row["point"])
            if not isinstance(point,list) or len(point)!=2 or not all(type(v) in (int,float) and math.isfinite(v) and 0<=v<=1 for v in point):
                raise ValueError("Punto normalizzato non valido")
            spatial = asdict(SpatialAnchor(anchors.geom["layout_revision"],point=tuple(point),method="point"))
    return dict(**{**row, "bbox": box}, **({"spatial_anchor":spatial} if spatial else {}), kind=kind, line=target.get("line"),
                source_digest=page["page"].get("source_digest"), accepted_parser_run=page["page"]["parser_run"],
                evidence=target.get("evidence", {}), source_file_id=page["page"]["source_file_id"])


def parser_status(item, page):
    if not page or page["page"].get("source_mismatch") or (item.get("source_digest") and item["source_digest"] != page["page"].get("source_digest")):
        return "conflicting"
    if page["page"]["source_file_id"] != item["source_file_id"]:
        return "conflicting"
    kind, day, line = item["kind"], item["date"], item["line"]
    period = page["period"]
    if period and kind == "period":
        return "redundant" if period == day else "conflicting"
    if period and day[:7] != period:
        return "conflicting"
    dates = page["row_dates"]
    row = dates.get(line, {})
    resolved = row.get("date") if not row.get("weekday_mismatch") else None
    for event in page["protected_events"]:
        same_line = line_key(event) == line
        timestamp = event["event_ts"]
        if kind == "period" and not timestamp.startswith(day):
            return "conflicting"
        if kind == "event":
            same_time = timestamp[:16] == event_minute(item)
            same_direction = event["event_kind"] == item["direction"]
            if same_time and same_direction:
                return "redundant"
            # Opposite directions at the same minute are not a collision.
            # Keep conflicts supported by the same explicit word/column anchor.
            if occupies(item["evidence"], event, allow_time_fallback=not same_time):
                return "conflicting"
        if same_line and not resolved:
            resolved = timestamp[:10]
    if kind == "period" and any(r.get("date") and not r.get("weekday_mismatch") and
                                not r["date"].startswith(day) for r in dates.values()):
        return "conflicting"
    if resolved and kind != "period":
        if resolved != day:
            return "conflicting"
        if kind == "date":
            return "redundant"
    if kind != "period" and not resolved:
        value = date.fromisoformat(day)
        if row.get("dow") and calendar_dow(value) != row["dow"]:
            return "conflicting"
        if row.get("day") and not row.get("weekday_mismatch") and value.day != int(row["day"]):
            return "conflicting"
    target = target_for(page, item["target"])
    if not target or not materialization_allowed(page, item):
        return "conflicting"
    if kind == "event":
        evidence = target["evidence"]
        if target.get("direction") and target["direction"] != item["direction"]:
            return "conflicting"
        if evidence.get("status") != "conflict" and (
            evidence.get("time") and evidence["time"] != item["time"] or
            evidence.get("direction") and evidence["direction"] != item["direction"]
        ):
            return "conflicting"
    return "active"


def incompatible(a, b):
    if a["page_ref"] != b["page_ref"]:
        return False
    if a["target"] == b["target"]:
        return True
    if "period" in (a["kind"], b["kind"]):
        return a["date"][:7] != b["date"][:7]
    if a["line"] == b["line"] and a["date"] != b["date"]:
        return True
    if a["kind"] != "event" or b["kind"] != "event":
        return False
    if (a["date"], a["time"], a["direction"]) == (b["date"], b["time"], b["direction"]):
        return True
    if a["line"] == b["line"]:
        for field in ("word_index", "char_start"):
            index = a["evidence"].get(field)
            if index is not None and index == b["evidence"].get(field):
                return True
    return False

