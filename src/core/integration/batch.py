"""Evaluate the proposal graph by period, daily date and punch, before writing."""
from core.pipeline.completion import track_progress
from collections import Counter, defaultdict
from datetime import date

from core.integration.catalog import allowed_page
from core.integration.validation import incompatible, prepare, target_for
from core.pipeline.fingerprints import fingerprint

SUCCESS = {"ACCEPTED", "DUPLICATE", "REDUNDANT"}
PERIOD = "period:" + fingerprint("page")[:24]


def outcome(record, code, reason):
    record.update(code=code, reason=reason)


def ident(item):
    # Date aliases refer to the same physical row; identical punches on that
    # row are redundant even if submitted through a different target alias.
    return (item["page_ref"], item["kind"], item["line"], item["date"],
            item["time"], item["direction"])


def setup(number, raw, pages, revisions):
    ref, key = raw["page_ref"], raw["target"]
    doc, _, page_no = ref.rpartition("#p")
    record = dict(proposal=raw, proposal_id=fingerprint(raw), csv_line=number, document=doc,
                  page=page_no, kind=key.split(":")[0], line=None)
    view = pages.get(ref)
    if raw.get("_error"):
        outcome(record, "INVALID", raw["_error"])
        return record
    if not view:
        outcome(record, "PAGE_NOT_ALLOWED", "Pagina assente dagli artefatti correnti")
        return record
    page = view["page"]
    record.update(document=page["source_doc_json"], page=page["page_no"])
    changed = raw["revision"] != view.get("revision")
    old = revisions.get(raw["revision"]) if changed else view
    if not allowed_page(page) and not (changed and old and old["page"]["page_ref"] == ref and allowed_page(old["page"])):
        outcome(record, "PAGE_NOT_ALLOWED", "Stato pagina escluso")
    elif (not old or old["page"]["page_ref"] != ref or not allowed_page(old["page"]) or page.get("source_mismatch") or
          changed and (not page.get("source_digest") or old["page"]["source_digest"] != page["source_digest"])):
        outcome(record, "STALE", "Revisione obsoleta: identità del PDF cambiata/non verificabile o revisione sconosciuta")
    else:
        try:
            target = target_for(old, key)
            if not target:
                outcome(record, "INVALID", "Riferimento assente nell'export")
            else:
                record.update(kind=target["kind"], line=target.get("line"), target_info=target, changed=changed)
        except ValueError as exc:
            outcome(record, "INVALID", str(exc))
    return record


def resolved_parent(view, key):
    target = target_for(view, key)
    if not target:
        return None
    if target["kind"] == "period":
        return view["period"]
    if target["kind"] == "date":
        row = view["row_dates"].get(target["line"], {})
        if not row.get("weekday_mismatch"):
            return row.get("date")
    return None


def evaluate(rows, pages, history, revisions, classify, event_key, times, *, authorized=None, anchored_contract=False):
    from core.integration.contract import canonical_reference, require_anchor
    records = []
    for n, original in track_progress(rows, total=len(rows), stage="Integrazioni | lettura proposte"):
        raw = dict(original)
        view = pages.get(raw["page_ref"])
        if anchored_contract and view and raw["revision"] == view.get("revision"):
            try:
                raw["target"] = canonical_reference(view, raw["target"])
                if raw["depends_on"]:
                    raw["depends_on"] = canonical_reference(view, raw["depends_on"])
            except ValueError as exc:
                raw["_error"] = str(exc)
        record = setup(n, raw, pages, revisions)
        record["proposal_id"] = fingerprint(original)
        record["original_proposal"] = original
        if anchored_contract and view and raw["revision"] != view.get("revision") and "code" not in record:
            outcome(record, "STALE", "Il nuovo contratto richiede una review della revisione corrente")
        records.append(record)
    if authorized is not None:
        for record in records:
            raw = record["proposal"]
            if (raw["page_ref"], raw["revision"]) not in authorized:
                outcome(record, "PAGE_NOT_AUTHORIZED", "Pagina o revisione non assegnata dal workspace")
    groups, prior, occupied = defaultdict(list), defaultdict(list), {}
    ids = {}
    for item in history:
        if item["status"] in {"active", "redundant"}:
            prior[item["page_ref"]].append(item)
            ids[item.get("proposal_id")] = (item["page_ref"], item["target"])
            if item["kind"] == "event":
                occupied[event_key(pages[item["page_ref"]]["page"], item)] = item
    for r in records:
        raw = r["proposal"]
        groups[raw["page_ref"], raw["target"]].append(r)
        ids[r["proposal_id"]] = (raw["page_ref"], raw["target"])

    def parent_value(ref, dep):
        batch = groups.get((ref, dep), [])
        if batch:
            values = {r["item"]["date"] for r in batch if r.get("code") in SUCCESS and "item" in r}
            return next(iter(values)) if len(values) == 1 else None
        for item in prior[ref]:
            if item["target"] == dep:
                return item["date"]
        return resolved_parent(pages[ref], dep)

    pending = []
    for kind in ("period", "date", "event"):
        candidates = defaultdict(list)
        simultaneous = defaultdict(list)
        for r in records:
            if "code" in r or r["kind"] != kind:
                continue
            raw = r["proposal"]
            ref, key = raw["page_ref"], raw["target"]
            view = pages[ref]
            line = r["line"]
            info = r["target_info"]
            try:
                value = raw["date"]
                deps = set()
                if raw["depends_on"]:
                    dep_ref, dep = ids.get(raw["depends_on"], (ref, raw["depends_on"]))
                    parent = target_for(view, dep)
                    if parent is None and (ref, dep) in groups:
                        parent = next((p.get("target_info") for p in groups[ref, dep] if p.get("target_info")), None)
                    if dep_ref != ref or not parent or parent["kind"] not in ({"period", "date"} if kind == "event" else {"period"} if kind == "date" else set()) or (parent["kind"] == "date" and parent["line"] != line):
                        outcome(r, "DEPENDENCY_REJECTED", "Riferimento padre assente o incompatibile")
                        continue
                    deps.add(dep)
                if kind != "period" and not view["period"] and (ref, PERIOD) in groups:
                    deps.add(PERIOD)
                if kind == "event":
                    date_key = "date:" + fingerprint(line)[:24]
                    if (ref, date_key) in groups and not resolved_parent(view, date_key):
                        deps.add(date_key)
                    if key.startswith("new-event:row-date:"):
                        deps.add(key[10:].rsplit(":", 1)[0])
                    elif not value:
                        value = resolved_parent(view, date_key) or parent_value(ref, date_key) or ""
                for dep in sorted(deps):
                    inherited = parent_value(ref, dep)
                    if not inherited:
                        outcome(r, "DEPENDENCY_REJECTED", f"Padre irrisolto: {dep}")
                        break
                    if dep == PERIOD and not value and line:
                        day = view["row_dates"].get(line, {}).get("day")
                        if day:
                            value = f"{inherited}-{int(day):02d}"
                    elif dep != PERIOD and not value:
                        value = inherited
                    if value and not (value[:7] == inherited if dep == PERIOD else value == inherited):
                        outcome(r, "CONFLICT", f"Data incompatibile con {dep}")
                        break
                if "code" in r:
                    continue
                item = prepare({**raw, "date": value}, view, info)
                item.update(proposal_id=r["proposal_id"], dependencies=sorted(deps))
                r["item"] = item
                status = classify(item, pages, times)
                current_target = target_for(view, key)
                if status == "active" and (not current_target or current_target.get("line") != line):
                    status = "conflicting"
                duplicate = next((h for h in prior[ref] if ident(h) == ident(item)), None)
                if status == "redundant":
                    outcome(r, "REDUNDANT", "Valore già risolto dal parser")
                elif not allowed_page(view["page"]):
                    outcome(r, "CONFLICT" if r["changed"] else "PAGE_NOT_ALLOWED", "Pagina chiusa dal parser")
                elif duplicate and status == "active":
                    outcome(r, "DUPLICATE", "Integrazione già registrata")
                elif status != "active" or info.get("protected"):
                    is_protected = info.get("protected") or resolved_parent(view, key)
                    outcome(r, "PROTECTED" if is_protected and not r["changed"] else "CONFLICT",
                            "Valore protetto o incompatibile con le evidenze correnti")
                elif (any(incompatible(item, h) for h in prior[ref]) or
                      kind == "event" and event_key(view["page"], item) in occupied):
                    outcome(r, "CONFLICT", "Incompatibile con una integrazione attiva")
                else:
                    if anchored_contract:
                        require_anchor(view, item)
                    candidates[ref].append(r)
                    if kind == "event":
                        simultaneous[event_key(view["page"], item)].append(r)
            except (ValueError, OverflowError) as exc:
                outcome(r, "INVALID", str(exc))

        for peers in candidates.values():
            for i, left in enumerate(peers):
                for right in peers[i + 1:]:
                    a, b = left["item"], right["item"]
                    if ident(a) != ident(b) and incompatible(a, b):
                        for r in (left, right):
                            outcome(r, "CONFLICT", "Proposte concorrenti per lo stesso elemento")
        for peers in simultaneous.values():
            if len({ident(r["item"]) for r in peers}) > 1:
                for r in peers:
                    outcome(r, "CONFLICT", "Timbrature concorrenti allo stesso istante")
        seen = set()
        for peers in candidates.values():
            for r in sorted(peers, key=lambda x: (
                x["proposal"]["target"] not in pages[x["proposal"]["page_ref"]]["targets"],
                x["proposal_id"], x["csv_line"]
            )):
                if "code" in r:
                    continue
                item = r["item"]
                if ident(item) in seen:
                    outcome(r, "DUPLICATE", "Proposta equivalente nel CSV")
                else:
                    outcome(r, "ACCEPTED", "Lacuna verificata")
                    seen.add(ident(item))
                    pending.append(item)
                    prior[item["page_ref"]].append(item)
    result = [{k: r[k] for k in ("proposal_id", "csv_line", "document", "page", "code", "reason", "proposal")}
              for r in records]
    for output, record in zip(result, records):
        output["proposal"] = record["original_proposal"]
    return dict(results=result, counts=dict(Counter(r["code"] for r in result))), pending

