"""Advisory coverage only. No state transition or delivery filter."""
from collections import Counter
import hashlib
import json


def digest(obj):
    raw = json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()


def negative_valid(region, key, frame, source, policy, month):
    receipt = region.get("receipt") or {}
    task = receipt.get("task", {})
    ink = receipt.get("ink", {})
    return (
        receipt.get("checksum") == digest({k: v for k, v in receipt.items() if k != "checksum"})
        and key in receipt.values() and receipt.get("frame") == frame
        and receipt.get("source") == source and receipt.get("policy") == policy
        and receipt.get("status") == region["status"] == "no_glyph_unverified"
        and ink.get("glyph_like_ink") is False and bool(ink.get("raster_sha256"))
        and all(task.get(k) == region[k] for k in ("date", "roi", "bbox"))
        and bool(month) and region["date"].startswith(month + "-")
    )


def verify_regions(record, key, frame, month):
    source, policy, status, checksum, payload = record
    if status != "complete" or digest(payload) != checksum or payload["frame"] != frame:
        return "checkpoint", 0
    regions = payload["regions"]
    if not regions or len({v["search"] for v in regions}) != len(regions):
        return "search_identity", 0
    seen = set()
    for region in regions:
        if region["status"] == "anchored":
            continue
        if not negative_valid(region, key, frame, source, policy, month):
            return "region_unresolved", len(seen)
        if region["roi"] in seen:
            return "duplicate_roi", len(seen)
        seen.add(region["roi"])
    return "", len(seen)


def reconcile_rows(searches, checkpoint, page, effective):
    """Match every occurrence by ID, dated row, token, direction, time and geometry."""
    if digest(searches) != checkpoint["search_sha"]:
        return "search_changed"
    rows = [s for s in searches if s["kind"] == "observed_daily_row"]
    lanes = {s["search_id"]: s for s in searches if s["kind"] == "expected_punch_lane"}
    regions = {s["search"]: s["status"] for s in checkpoint["regions"]}
    if lanes.keys() != regions.keys() or not rows:
        return "lanes"
    daily = Counter(i for r in rows for i in r["event_ids"])
    if daily != Counter(effective.keys()):
        return "row_multiplicity"
    for sid, lane in lanes.items():
        ids = lane["event_ids"]
        if bool(ids) != (regions[sid] == "anchored") or lane["gap_ids"]:
            return "lane_gap"
        if any(i not in effective or effective[i][0][:10] != lane["expected_date"] for i in ids):
            return "lane_identity"
    entities = {e["id"]: e for e in page["entities"] if e["type"] == "event"}
    diag = page["diagnostics"]
    tokens = diag.get("punches", [])
    if diag.get("uncertain") or diag.get("signals", {}).get("unclassified_clock_signals"):
        return "unresolved_clock"
    if any(t.get("status") != "matched" for t in tokens):
        return "unresolved_token"
    by_id = {t["event_id"]: t for t in tokens}
    if len(tokens) != len(by_id) or len(tokens) != len(effective):
        return "token_multiplicity"
    used = set()
    for row in rows:
        if row["gap_ids"]:
            return "row_gap"
        for eid in row["event_ids"]:
            entity = entities.get(eid, {})
            value = entity.get("value", {})
            token = by_id.get(value.get("event_id"))
            if not token or not (entity.get("anchor") or {}).get("boxes"):
                return "anchor"
            ts, direction = effective[eid]
            if (value.get("event_ts"), value.get("event_kind")) != (ts, direction):
                return "entity_value"
            if (row["expected_date"], row["line_id"], ts[11:16], direction) != (
                ts[:10], token["line_id"], token["time"], token.get("resolved_direction") or token.get("direction")
            ):
                return "token_value"
            pos = (token["line_id"], token.get("page_word_index"), token.get("char_start"))
            if pos in used or pos[1] is None:
                return "token_identity"
            used.add(pos)
    return ""


def pairing_issues(history):
    """Count unmatched or zero-duration representatives, or return None for invalid input."""
    import pandas as pd
    from core.events.filtering.service import _clean_events_df
    from core.shift_logic import PairsCloser
    from core.shifts.pairing.event_normalization import (
        dedupe_events, events_to_partial_pairs, normalize_events_file,
    )
    from core.shifts.pairing.options import DEFAULT_MAX_GAP_HOURS
    from core.shifts.pairing.output_formatting import dedupe_closed_pairs

    if not history:
        return Counter()
    history.sort(key=lambda e: (e.get("_semantic_order", 10**30), e.get("event_id", "")))
    cleaned, _, _ = _clean_events_df(pd.DataFrame(history))
    events, stats = normalize_events_file(
        cleaned, source_events_csv="effective", file_id=None, file_name=None, source_employee=None,
    )
    if stats["events_valid"] != len(cleaned):
        return None
    if events.empty:
        return Counter()
    events, _ = dedupe_events(events)
    # The closer propagates both raw fields. Carry page refs there in this
    # private frame so printed order and documentary source refs stay intact.
    events = events.assign(event_raw=events["_coverage_ref"])
    partial = events_to_partial_pairs(events)
    issues = Counter(partial.entry_raw.dropna()) + Counter(partial.exit_raw.dropna())
    closer = PairsCloser(max_gap_hours=DEFAULT_MAX_GAP_HOURS, preserve_exit_raw=True)
    closed, _ = dedupe_closed_pairs(closer.close(partial))
    positive = closed.loc[closed.exit_ts > closed.entry_ts]
    issues.subtract(positive.entry_raw)
    issues.subtract(positive.exit_raw)
    return +issues
