"""Read-only, explicitly scoped comparison of unlinked parser movements with existing AI events."""

from collections import Counter
from hashlib import sha256
import json
import logging
from pathlib import Path
import re

from core.events.extraction.versioning import current_parser
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.workspace.medium_compare.alignment import event_value
from core.workspace.medium_compare.comparison import _locations
from core.workspace.medium_compare.movement import MovementEvidence
from core.workspace.medium_compare.occurrences import _discordant
from core.workspace.medium_compare.replay import replay
from core.workspace.medium_compare.snapshots import snapshot

logger = logging.getLogger(__name__)


def _lines(values):
    return sha256("\n".join(sorted(values)).encode()).hexdigest()


def _guard(root, archive, revision):
    summary = json.loads((archive.parent / "summary.json").read_bytes())
    if summary["revision"] != revision:
        raise ValueError("movement_archive_changed")
    blocked = set(json.loads((root / "gpu-holds.json").read_bytes()))
    blocked.update(k.replace(":", "-") for k in json.loads((root / "failures.json").read_bytes()))
    blocked.update(p.name for p in (root / "gpu-reservations").iterdir())
    return blocked


def _references(source, approved, blocked):
    """Check all history, including inactive manual sources, before opening any layout."""
    slots = {}
    for key in approved:
        row = source.rows.get((key[:64], int(key[65:])))
        if not row or row.get("prior_study") is not False or key in blocked:
            raise ValueError("movement_excluded")
        slot = source.reference(key, previous=True)
        if not slot:
            raise ValueError("movement_excluded")
        _, ref, current = slot
        if (current.get("review_status") != "ok" or current.get("history_scope") != "reviewed"
                or not current.get("page_state") or source.db.execute(
                    "SELECT 1 FROM canonical_review_history WHERE lot=? AND ref=?", ref).fetchone()):
            raise ValueError("movement_excluded")
        ids = [eid for eid, in source.db.execute(
            "SELECT entity_id FROM ready_projection WHERE lot=? AND ref=? "
            "AND json_extract(payload,'$.parser_id')='movement_list'", ref)]
        if not ids or len(ids) != len(set(ids)):
            raise ValueError("movement_scope")
        slots[key] = (*slot, sorted(ids))
    return slots


def _page(source, key, slot, expected):
    row, ref, current, ids = slot
    page, old = source.historical(ref)
    new, receipt = source.receipt(row, old)
    if receipt != expected:
        raise ValueError("movement_receipt_changed")
    ready, obs = source.active(ref)
    entries = [e for e in page["entities"] if e["type"] == "event" and e["id"] in ready]
    entities = {e["id"]: e for e in entries}
    if (len(ready) != current["events"] or len(entries) != len(ready)
            or ready != {i: event_value(e["value"]) for i, e in entities.items()}
            or any(entities[i]["value"].get("parser_id") != "movement_list" for i in ids)):
        raise ValueError("movement_projection")
    positions, _, linked = _locations(obs, ready, old, new)
    links = {item["observation"] - 1: item["event_id"] for item in positions if item["event_id"]}
    index = MovementEvidence(old, new, ready, entities, obs, links)
    checks = {eid: index.evaluate(eid) for eid in ids}
    controls = sorted(eid for eid, r in checks.items() if r["reason"] == "control")
    findings = {eid: r for eid, r in checks.items() if eid not in linked}
    conflicts = {p["historical"]["word_index"]: p["event_id"] for p in positions if _discordant(p)}
    for eid, evidence in findings.items():
        anchor = (entities[eid].get("anchor") or {}).get("word_indices") or []
        if len(anchor) == 1 and anchor[0] in conflicts:
            evidence["conflicting_id"] = conflicts[anchor[0]]
        if evidence["reason"] == "alternative" and not controls:
            findings[eid] = dict(reason="no_control")
    candidates = [i for i in findings if findings[i]["reason"] == "alternative"]
    if candidates:
        before, after = (Counter(replay(key, layout)["events"]) for layout in (old, new))
        for eid in candidates:
            record = findings[eid]
            pair = (ready[eid], ready[record["other"]])
            record["parser_counts"] = [c[value] for c in (before, after) for value in pair]
    return dict(receipt=receipt, reference=fingerprint(ref), inline=index.inline,
                total=len(ids), controls=controls, unlinked=findings)


def _report(pages):
    pending, pairs = {}, {}
    for page in pages.values():
        for eid, item in page["unlinked"].items():
            if eid in pending:
                raise ValueError("movement_duplicate_id")
            pending[eid] = item["reason"]
            if item["reason"] == "alternative":
                pairs[eid] = item["other"]
    if len(set(pairs.values())) != len(pairs) or set(pending).intersection(pairs.values()):
        raise ValueError("movement_duplicate_alternative")
    return dict(pages=len(pages), events=sum(p["total"] for p in pages.values()),
                controls=sum(len(p["controls"]) for p in pages.values()), unlinked=len(pending),
                reasons=dict(Counter(pending.values())), alternatives=len(pairs), held=len(pending) - len(pairs),
                parser_ids=_lines(pairs), active_ids=_lines(pairs.values()), held_ids=_lines(pending.keys() - pairs.keys()),
                pairs=_lines(f"{k}:{v}" for k, v in pairs.items()))


def diagnose_movements(*, receipts, expected_scope, expected_receipts, workspace, medium, archive,
                       expected_revision, expected_archive_revision):
    """Use only approved original-page receipts and return diagnostics in memory. No previous pages."""
    if not isinstance(receipts, dict):
        raise ValueError("movement_input_changed")
    receipts = receipts.copy()
    if (not receipts or any(not isinstance(k, str) or not re.fullmatch(r"[a-f0-9]{64}-[1-9][0-9]*", k)
                            or not isinstance(v, str) or not re.fullmatch(r"[a-f0-9]{64}", v) for k, v in receipts.items())
            or len(set(receipts.values())) != len(receipts) or _lines(receipts) != expected_scope
            or fingerprint(receipts) != expected_receipts):
        raise ValueError("movement_input_changed")
    archive, medium = Path(archive), Path(medium)
    keys = sorted(receipts)
    pages = {}
    with progress_operation("Medium | alternative già attive", total=len(keys), interval=11) as op:
        op.set_activity("verifica perimetro, storia e revisioni")
        parser = current_parser()
        with snapshot(workspace, medium, archive, expected_revision) as source:
            blocked = _guard(medium, archive, expected_archive_revision)
            slots = _references(source, keys, blocked)
            logger.info("Medium | movimenti, %d pagine ammesse, r%s, archivio r%s",
                        len(keys), expected_revision, expected_archive_revision)
            op.set_activity("confronto delle posizioni e dei parser, sola RAM")
            for key in keys:
                pages[key] = _page(source, key, slots[key], receipts[key])
                op.advance()
            if blocked != _guard(medium, archive, expected_archive_revision) or parser != current_parser():
                raise ValueError("movement_inputs_changed")
        summary = _report(pages)
        report = dict(use="diagnostic_only", revision=expected_revision, archive_revision=expected_archive_revision,
                      parser=parser, scope=expected_scope, receipts=expected_receipts, summary=summary, pages=pages)
        report["digest"] = fingerprint(report)
        op.finish(details=f"{len(keys)}/{len(keys)} (100%), alternative={summary['alternatives']}, "
                          f"sospese={summary['held']}, errori=0, solo RAM")
        return report
