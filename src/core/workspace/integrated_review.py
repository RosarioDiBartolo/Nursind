"""Operational acceptance of integrated readings, independent of visual coverage."""

from core.pipeline.fingerprints import fingerprint

SCHEMA = "nursind.integrated_review.v1"


def decision(source, detail, keys, revision, archive=None):
    """Bind the user's decision to one reading and the exact Effective snapshot."""
    return dict(schema=SCHEMA, lot=source["lot"], ref=source["ref"], source=source["id"],
                payload=fingerprint(source["payload"]), detail=fingerprint(detail),
                keys=list(keys), revision=revision, archive=fingerprint(archive))


def matches_decision(receipt, approved, source, detail, keys, revision):
    if not receipt or receipt.get("schema") != SCHEMA or fingerprint(receipt) not in approved:
        return False
    version = receipt.get("revision")
    if type(version) is not int or not 0 <= version <= revision:
        return False
    reading, = source["payload"]["pages"]
    meta = reading["metadata"]
    if (not reading.get("revision") or meta.get("held_occurrences") or meta.get("open_regions")
            or meta.get("notebook_page", {}).get("open_regions")):
        return False
    if receipt.get("archive") != fingerprint(None) and not (
        meta.get("terminal_sha256") and meta.get("receipt_sha256")
        and meta.get("open_regions") == 0 and meta.get("held_occurrences") == []
    ):
        return False
    expected = decision(source, detail, keys, version)
    expected["archive"] = receipt.get("archive")
    return receipt == expected


def permits_history(receipt, archive, row):
    if receipt.get("schema") != SCHEMA:
        return archive is None
    if fingerprint(archive) != receipt.get("archive"):
        return False
    return archive is None or (
        archive[:3] == ("HOLD_UNKNOWN", row.get("source_sha256"), row.get("page"))
        and receipt.get("revision") is not None
    )


def unresolved_conflict(page, diagnostics, integrated):
    # Open parser discrepancies stay visible. A signed-off reading can supersede
    # these only if all subsequent bijection checks pass.
    residual = {
        g["gap_id"] for g in page.get("gaps", [])
        if integrated and g["status"] == "OPEN"
        and g["type"] in {"unresolved_date", "unresolved_event"}
    }
    return any("CONFLICT" in item[0] and not (
        key in residual and item[0] in {"DATE_CONFLICT", "EVENT_CONFLICT"}
    ) for key, item in diagnostics.items())


def _documentary_target(db, lot, ref, entity, pin):
    """Bind the unmodified documentary event to its exact active packet."""
    import json
    from core.workspace.documentary_additions import ORIGIN, SCHEMA as PACKET, verify

    packet_id, entity_id, digest = pin
    row = db.execute("SELECT payload FROM sources WHERE id=? AND lot=? AND ref=? "
                     "AND kind='history' AND origin=? AND active=1", (packet_id, lot, ref, ORIGIN)).fetchone()
    if not row or entity_id != entity["id"] or digest != fingerprint(entity):
        raise ValueError("Changed documentary target")
    packet = json.loads(row[0])
    verify(packet)
    if (fingerprint([lot, ref, "history", packet]) != packet_id or packet["schema"] != PACKET
            or packet["events"].count(entity.get("documentary_evidence")) != 1
            or entity["provenance"] != dict(origin=ORIGIN, integration_id=packet["digest"])):
        raise ValueError("Documentary evidence changed")
    return packet["digest"]


def _excess_events(page, pins, observed, existing):
    """Exclude only a pinned excess with its distinct, retained reading still present."""
    from core.integration.revision_values import event_attributes
    from core.semantic.models import event_pairing_status

    live = {e["id"]: e for e in page["entities"] if e["type"] == "event"
            and not e.get("excluded") and event_pairing_status(e) == "READY"}
    local = [event_attributes(e) for e in live.values()]
    used = set()
    for ident, digest, day, kind, clock, keep in pins:
        target = live.get(ident)
        if (not target or ident in used or fingerprint(target) != digest
                or target["provenance"]["origin"] not in {"parser", "ai_integration"}
                or target.get("ai_confirmations") or target.get("documentary_evidence")
                or any(p.get("origin") == "manual_integration"
                       for p in target.get("attribute_provenance", {}).values())):
            raise ValueError("Protected or stale excess event")
        attrs = event_attributes(target)
        if ((attrs["date"], attrs["direction"], attrs["time"]) != (day, kind, clock)
                or kind not in {"E", "U"} or {clock, keep} & {"00:00", "24:00"}
                or existing[day, kind, clock] != 1 or observed[day, kind, clock]
                or existing[day, kind, keep] != 1 or observed[day, kind, keep] != 1
                or sum((e["date"], e["direction"], e["time"]) == (day, kind, keep) for e in local) != 1):
            raise ValueError("Unproven excess or missing retained event")
        used.add(ident)
        yield target, {}


def checked_revisions(db, lot, ref, page, reading, source_id, additions, corrections, version,
                      *, boundaries=(), documentary=(), exclusions=()):
    """Build approved additions, time edits and explicit same-month continuation dates.

    Date edits require (target_id, old_date, new_date, direction, time) from the
    coordinator. Never infer the day from the time or the order of the punches.
    """
    from collections import Counter
    import json
    from core.events.extraction.versioning import utc_now
    from core.integration.revision_engine import OPERATION
    from core.integration.revision_values import event_attributes, validate_changes
    from core.integration.validation import event_minute
    from core.semantic.models import event_pairing_status

    view = page["integration_context"]
    if (view["page"].get("source_mismatch") or reading["revision"] != view["revision"]
            or reading["source_digest"] != view["page"]["source_digest"] or reading["page_ref"] != ref):
        raise ValueError("Reading does not identify this Parsed page")
    emp, = db.execute("SELECT employee FROM pages WHERE lot=? AND ref=?", (lot, ref)).fetchone()
    if not emp:
        raise ValueError("Missing employee")
    existing, occupied = Counter(), set()
    for raw, in db.execute(
        "SELECT r.payload FROM pages p CROSS JOIN ready_projection r ON p.lot=r.lot AND p.ref=r.ref "
        "WHERE p.lot=? AND p.employee=?", (lot, emp)
    ):
        event = json.loads(raw)
        day = event["event_ts"][:10]
        if event["event_time_hhmm"] == "24:00":
            day = event_attributes({"value": event, "anchor": {}})["date"]
        existing[day, event["event_kind"], event["event_time_hhmm"]] += 1
        occupied.add((event["event_ts"][:16].replace("T", " "), event["event_kind"]))
    observed = Counter((e["date"], e["direction"], e["time"]) for e in reading["observations"])
    changes = [(None, dict(date=day, direction=kind, time=clock)) for day, kind, clock in additions]
    targets = set()
    verified = False
    if boundaries or documentary or exclusions:
        from core.integration.workspace_review_receive import checked_reading
        if checked_reading(db, lot, ref, source_id) != reading:
            raise ValueError("Unverified exceptional edit")
        verified = True
    boundary_set = {tuple(b) for b in boundaries}
    if (len(boundary_set) != len(boundaries)
            or boundary_set != {tuple(a) for a in additions if a[2] in {"00:00", "24:00"}}):
        raise ValueError("Pin each printed midnight separately")
    if exclusions:
        if additions or corrections or documentary:
            raise ValueError("Exclusions require an isolated review")
        changes.extend(_excess_events(page, exclusions, observed, existing))
    if documentary and (len(corrections) != 1 or len(corrections[0]) != 5):
        raise ValueError("Pin one documentary date correction")
    packet = None
    for edit in corrections:
        if not isinstance(edit, (tuple, list)) or len(edit) not in (3, 5):
            raise ValueError("Invalid correction scope")
        ident = edit[0]
        target, = [e for e in page["entities"] if e["id"] == ident and e["type"] == "event"
                   and not e.get("excluded") and event_pairing_status(e) == "READY"]
        attrs = event_attributes(target)
        if len(edit) == 5:
            from core.integration.workspace_review_receive import checked_reading

            if not verified:
                if checked_reading(db, lot, ref, source_id) != reading:
                    raise ValueError("Continuation reading changed")
                verified = True
            _, old, new, kind, clock = edit
            validate_changes(dict(date=old, direction=kind, time=clock))
            validate_changes(dict(date=new))
            prior = old, kind, clock
            if (ident in targets or not old or not new or not kind or old == new or old[:7] != new[:7]
                    or (attrs["date"], attrs["direction"], attrs["time"]) != prior
                    or target.get("attribute_provenance")
                    or target.get("revision_ids") or target.get("base_value")
                    or existing[prior] != 1 or observed[prior] or observed[new, kind, clock] != 1):
                raise ValueError("Protected, repeated or stale date correction")
            if documentary:
                packet = _documentary_target(db, lot, ref, target, documentary)
                changes.append((target, dict(date=new)))
                targets.add(ident)
                continue
            hit = db.execute("""
                SELECT p.payload,r.payload FROM parsed_entities p JOIN ready_projection r
                ON r.lot=p.lot AND r.ref=p.ref AND r.entity_id=p.id
                WHERE p.lot=? AND p.ref=? AND p.id=? AND p.kind='event'
            """, (lot, ref, ident)).fetchone()
            if (target["provenance"]["origin"] != "parser" or not hit
                    or json.loads(hit[0]) != target or json.loads(hit[1]) != target["value"]):
                raise ValueError("Continuation target changed since parsing")
            change = dict(date=new)
        else:
            _, old_time, new_time = edit
            if (ident in targets or attrs["time"] != old_time or old_time in {"00:00", "24:00"}
                    or target["provenance"]["origin"] not in {"parser", "ai_integration"}
                    or target.get("attribute_provenance", {}).get("time", {}).get("origin")
                    not in {None, "parser", "ai_integration"}):
                raise ValueError("Protected, repeated or stale time correction")
            change = dict(time=new_time)
        targets.add(ident)
        changes.append((target, change))
    items = []
    for target, change in changes:
        if change:
            validate_changes(change)
        fields = event_attributes(target) if target else change
        stamp = change.get("date", fields["date"]), fields["direction"], change.get("time", fields["time"])
        if change:
            if stamp not in observed or stamp in existing:
                raise ValueError("Duplicate or unverified time")
            if stamp[2] in {"00:00", "24:00"}:
                if target:
                    raise ValueError("A boundary correction requires separate review")
                minute = event_minute(change), stamp[1]
                if (stamp not in boundary_set or stamp[1] not in {"E", "U"}
                        or observed[stamp] != 1 or minute in occupied
                        or stamp[0][:7] != view.get("period")):
                    raise ValueError("Duplicate or unverified boundary time")
                occupied.add(minute)
            existing[stamp] += 1
        item = dict(operation=OPERATION, source_origin="ai_integration", workspace_after_ai=True,
                    page_ref=ref, revision=view["revision"], source_digest=reading["source_digest"],
                    action="DELETE" if not change else "UPDATE" if target else "CREATE", changes=change,
                    reason="Verified coordinator reading " + source_id, accepted_at=utc_now(),
                    target_id=target["id"] if target else None,
                    expected_entity=fingerprint(target) if target else None, review_source_id=source_id)
        if target and packet:
            from core.workspace.composition import DOCUMENTARY_DATE
            item.update(schema=DOCUMENTARY_DATE, documentary_packet=packet)
        item["revision_id"] = fingerprint([item, version])
        items.append(item)
    return items


def verify_composition(before, after, ref, items):
    """No new conflicts, losses, changes of authority or edits to other pages."""
    from core.semantic.models import event_pairing_status

    def pages(result):
        document, = result["documents"]
        return {p["page_ref"]: p for p in document["pages"]}

    old, new = pages(before), pages(after)
    left, right = old.pop(ref), new.pop(ref)
    if old != new:
        raise ValueError("An adjacent page changed")
    active = {i["revision_id"] for i in right.get("entity_revisions", []) if i["status"] == "active"}
    required = {i["revision_id"] for i in left.get("entity_revisions", []) if i["status"] == "active"}
    if not (required | {i["revision_id"] for i in items}) <= active:
        raise ValueError("Conflict with an existing revision")
    changed = {i["target_id"] for i in items if i["action"] == "UPDATE"}
    excluded = {i["target_id"]: i["revision_id"] for i in items if i["action"] == "DELETE"}
    current = {e["id"]: e for e in right["entities"]}
    for event in left["entities"]:
        if event["type"] != "event":
            continue
        new_event = current.get(event["id"])
        if event["id"] in excluded:
            if (not new_event or new_event.get("excluded") is not True
                    or new_event.get("attribute_provenance", {}).get("excluded", {}).get("revision_id")
                    != excluded[event["id"]] or new_event["value"] != event["value"]):
                raise ValueError("Unverified exclusion")
            continue
        if (not new_event or (event["id"] not in changed and new_event != event)
                or event["id"] in changed and event_pairing_status(new_event) != "READY"):
            raise ValueError("An existing event was lost or changed unexpectedly")


def decide_checked_page(ws, db, lot, ref, source_id, reading, previous):
    """Make a fresh, journalled operational decision only on the exact new page."""
    import json
    import zlib
    from core.integration.workspace_review_receive import matches_effective
    from core.semantic.gap_diagnostics import classify_gaps
    from core.workspace.saved_reading_state import ACTION, POLICY, accepted_row, decision_prefix, page_binding

    doc = ws._doc(db, lot, ref)
    row = json.loads(db.execute("SELECT payload FROM explorer_projection "
                                "WHERE lot=? AND ref=? AND stage='effective'", (lot, ref)).fetchone()[0])
    raw, = db.execute("SELECT payload FROM detail_projection WHERE lot=? AND ref=?", (lot, ref)).fetchone()
    page = json.loads(zlib.decompress(raw))["page"]
    context = page["integration_context"]
    if (context["revision"] != reading["revision"] or context["page"].get("source_mismatch")
            or context["page"]["source_digest"] != reading["source_digest"]
            or not matches_effective(db, lot, ref, reading) or row.get("selected_gap_ids")
            or row.get("history_scope") != "reviewed" or row.get("manual_closed")
            or any(item.get("status") in {"conflicting", "stale"} for item in page.get("entity_revisions", ()))
            or any(g["status"] == "OPEN" and g["type"] in {"technical_blocker", "manual_review", "ai_review"}
                   for g in page.get("gaps", ())) or unresolved_conflict(page, classify_gaps(page), True)):
        raise ValueError("Operational review remains unresolved")
    keys = db.execute("SELECT composition_key,projection_key FROM document_projection "
                      "WHERE lot=? AND doc=?", (lot, doc)).fetchone()
    proof = dict(kind="coordinator_stage", source_id=source_id, reading=fingerprint(reading), status="ok")
    fresh = dict(schema=POLICY, target="READY", binding=page_binding(db, lot, row, keys),
                 revision=ws._revision(db) + 1, proof=proof)
    updated = accepted_row(db, lot, row, keys, fresh)
    if updated is row:
        raise ValueError("Operational state guard prevented acceptance")
    key = decision_prefix(lot, doc) + fingerprint(ref)
    prior = db.execute("SELECT value FROM metadata WHERE key=?", (key,)).fetchone()
    if (json.loads(prior[0]) if prior else None) != previous:
        raise ValueError("Previous review decision changed")
    if previous:
        from core.workspace.saved_reading_state import _journal
        _journal(db, lot, previous)
    ws._record(db, ACTION, lot, detail=dict(decisions=[fingerprint(fresh)], previous=previous,
                                            review_source_id=source_id))
    db.execute("INSERT INTO metadata(key,value) VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
               (key, json.dumps(fresh, separators=(",", ":"))))
    return updated
