"""Conservative semantic gap reconciliation and spatial recovery."""
from collections import Counter
from dataclasses import replace
from core.semantic.models import SpatialAnchor, entity_id
from core.semantic.anchors import Anchors, normalize_box, item_box
from core.integration.validation import target_for
from core.integration.catalog import line_key
from core.integration.service import closed_by_integrations


def usable(anchor, revision):
    return bool(revision and anchor.get("layout_revision") == revision
                and (anchor.get("boxes") or anchor.get("point")))


def anchor_for(page, item):
    geom = page["geometry"]
    revision = geom.get("layout_revision")
    if not revision:
        return SpatialAnchor()
    saved = item.get("spatial_anchor") or {}
    if usable(saved, revision):
        return SpatialAnchor(**saved)
    view = page["integration_context"]
    if item["revision"] != view["revision"]:
        return SpatialAnchor()
    box = normalize_box(item.get("bbox"), geom)
    if box:
        return SpatialAnchor(revision, boxes=(box,), method="direct_bbox")
    gap = next((g for g in page["gaps"] if g.get("integration_target")==item["target"]), None)
    if gap and usable(gap["anchor"], revision):
        anchor = SpatialAnchor(**gap["anchor"])
        return replace(anchor, method="inherited_gap")
    layout = view.get("spatial_context") or {}
    anchors = Anchors(layout)
    if anchors.geom["layout_revision"] != revision:
        return SpatialAnchor()
    evidence = item.get("evidence") or {}
    if evidence and item["kind"] == "event":
        anchor = anchors.locate(evidence)
        if usable(vars(anchor), revision):
            return replace(anchor, method="inherited_evidence")
    line = item.get("line")
    if line in anchors.lines:
        anchor = anchors.locate({"line_id":line}, row=True)
        if usable(vars(anchor), revision):
            return replace(anchor, method="inherited_row")
    # Synthetic row-date aliases have no physical line identity. Never guess.
    return SpatialAnchor()


def _entity_ids(page, item):
    ref = page["page_ref"]
    line = item.get("line")
    kind = item["kind"]
    if kind == "period":
        key = "page"
    elif kind == "date":
        key = [line, item["date"]]
    else:
        key = f"{ref}:integration:{item['target']}"
    return [entity_id(ref, kind, key)]


def _matches(target, info, item):
    if item["kind"] != info["kind"]:
        return False
    if item["target"] == target:
        return True
    if info["kind"] == "period":
        return True
    if not info.get("line") or item.get("line") != info["line"]:
        return False
    if info["kind"] == "date":
        return True
    # Match a punch alias only when the physical row, clock and direction agree,
    # and the original evidence does not describe an ambiguous interpretation.
    evidence = info.get("evidence") or {}
    if evidence.get("status") == "conflict":
        return False
    direction = info.get("direction") or evidence.get("direction")
    return bool(evidence.get("time") and direction and
                item["time"] == evidence["time"] and item["direction"] == direction)


def resolve_page(view, gaps, items, page=None):
    """Same conservative closure rule for review and merge. No page-wide guess."""
    active = [i for i in items if i["status"] == "active"]
    conflicts = {i["target"] for i in items if i["status"] == "conflicting"}
    redundant = {i["target"] for i in items if i["status"] == "redundant"}
    targets = view["targets"]
    matches = {}
    for target, info in targets.items():
        candidates = [i for i in active if _matches(target, info, i)]
        exact = [i for i in candidates if i["target"] == target]
        if len(exact) == 1:
            matches[target] = exact[0]
        elif not exact and len(candidates) == 1:
            matches[target] = candidates[0]
    # Do not let a single alias resolve multiple indistinguishable punch gaps.
    uses = Counter(i["proposal_id"] for i in matches.values() if i.get("proposal_id"))
    matches = {k:i for k,i in matches.items() if i["target"] == k or uses[i.get("proposal_id")] == 1}
    resolved = set(matches)
    recovered = bool(active and closed_by_integrations(view, resolved) and not conflicts)
    if page is not None:
        ids = {e["id"] for e in page["entities"]}
        for gap in gaps:
            target = gap.get("integration_target")
            item = matches.get(target)
            if item:
                links = [k for k in _entity_ids(page, item) if k in ids]
                if links:
                    gap.update(status="RESOLVED", resolved_by=links,
                        resolution_method="exact_target" if item["target"] == target else "semantic_match",
                        resolution_origin=item.get("source_origin","ai_integration"))
            elif target in conflicts:
                gap["status"] = "CONFLICTING"
            elif target in redundant:
                gap["status"] = "REDUNDANT"
            elif gap["type"] == "page_review" and recovered:
                gap.update(status="RESOLVED", resolution_method="page_quality",
                           resolved_by=sorted({k for i in matches.values() for k in _entity_ids(page,i) if k in ids}))
    return resolved, recovered


def spatial_status(anchor):
    if not (anchor.get("boxes") or anchor.get("point")):
        return "unanchored"
    return "inherited" if anchor.get("method","").startswith("inherited_") else "anchored"
