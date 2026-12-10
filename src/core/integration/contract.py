"""Versioned semantic review contract; legacy history keeps canonical target keys."""
from dataclasses import asdict, replace

from core.semantic.models import entity_id
from core.semantic.anchors import Anchors


CONTRACT = "semantic-anchored-v1"


def native_references(view):
    ref = view["page"]["page_ref"]
    targets = {entity_id(ref, "gap", key): key for key in view["targets"]}
    rows = {entity_id(ref, "daily_row", line): key
            for key, line in view.get("row_refs", {}).items()}
    # A row identity can also be used as the dependency on its date.
    targets.update({native: "date:" + key for native, key in rows.items()})
    return targets, rows


def canonical_reference(view, key):
    targets, rows = native_references(view)
    if key in targets:
        return targets[key]
    if key.startswith("new-event:daily_row:"):
        row, sep, slot = key[len("new-event:"):].rpartition(":")
        if sep and row in rows:
            return f"new-event:{rows[row]}:{slot}"
        raise ValueError("Identificativo semantico della riga sconosciuto")
    if key.startswith(("gap:", "daily_row:")):
        raise ValueError("Identificativo semantico sconosciuto per questa pagina")
    return key


def review_references(view):
    targets, rows = native_references(view)
    return {
        "gap_targets": {native: key for native, key in targets.items()
                        if native.startswith("gap:")},
        "open_gap_ids": sorted(native for native, key in targets.items()
                               if native.startswith("gap:") and key in view["open_targets"]),
        "daily_row_targets": rows,
    }


def require_anchor(view, item):
    """Check current layout and save a reproducible anchor, never fabricate geometry."""
    layout = view.get("spatial_context") or {}
    anchors = Anchors(layout)
    revision = anchors.geom.get("layout_revision")
    if not revision or item["revision"] != view.get("revision"):
        raise ValueError("Ancoraggio richiesto su una revisione layout corrente")
    explicit = item.get("spatial_anchor") or {}
    if explicit.get("layout_revision") == revision and (explicit.get("boxes") or explicit.get("point")):
        return item
    # Explicit malformed token coordinates must not silently become inherited.
    if any(item.get(k) for k in ("bbox", "word_indices", "line_ids", "point")):
        raise ValueError("Ancoraggio esplicito senza posizione verificabile")
    info = view["targets"].get(item["target"], {})
    if item["kind"] == "event" and info.get("kind") == "event":
        evidence = info.get("evidence") or {}
        if evidence.get("status") != "conflict":
            anchor = anchors.locate(evidence)
            if anchor.boxes:
                item["spatial_anchor"] = asdict(replace(anchor, method="inherited_evidence"))
                return item
    if item["kind"] == "date" and item.get("line") in anchors.lines:
        anchor = anchors.locate({"line_id": item["line"]}, row=True)
        if anchor.boxes:
            item["spatial_anchor"] = asdict(replace(anchor, method="inherited_row"))
            return item
    # An existing row does not establish the location of an unseen punch.
    raise ValueError("Ancoraggio obbligatorio: token, riga, bbox o punto verificabile")
