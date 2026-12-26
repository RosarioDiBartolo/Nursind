"""M2 bounded recovery; proposals and evidence only, never events or gap closure."""

import copy
from pathlib import Path
import math
from time import monotonic
import json
import os
from tempfile import NamedTemporaryFile

import numpy as np
from core.pipeline.fingerprints import fingerprint, file_digest, code_digest
from core.punch_coverage.contract import Identity, Evidence, Obligation, PageStructure, check_box
from core.punch_coverage.recovery_contract import (
    SCHEMA,
    ROI_VARIANTS,
    Budget,
    Plan,
    Request,
    RecoveryAttempt,
    digest,
)
from core.punch_coverage.validation import validate
from core.punch_coverage.visual import render
from core.pdf import group_words_into_lines

# Explicit conservative admission limits; at most one cell-sized region per call.
ROI_MIN_WIDTH_PT = 6.4  # M1 visual group minimum 16 px at 180 DPI
ROI_MIN_HEIGHT_PT = 2.8  # M1 visual group minimum 7 px at 180 DPI
ROI_MAX_WIDTH_PT = 200
ROI_MAX_HEIGHT_PT = 36
ROI_MAX_AREA_PT = 3200
SIDEWAYS_THRESHOLD = 0.90
ROI_REASONS = {"unrepresented_ink", "malformed_clock", "dubious_reading"}


def strategy_version():
    return code_digest(Path(__file__).parent / n for n in ("recovery.py", "recovery_contract.py"))


def local_reader_version():
    from core.documents.ocr_recovery import policy_identity

    return policy_identity()


def _checked(cls, data):
    obj = cls(**{k: v for k, v in data.items() if k != "id"})
    if obj.record()["id"] != data["id"]:
        raise ValueError("invalid_evidence_identity")
    return obj


def verify_record(record, identity, layout):
    if record.get("status") == "failed" or _checked(Identity, record["identity"]) != identity:
        raise ValueError("stale_record")
    if (record["source_digest"], record["layout_revision"]) != (
        identity.source_digest,
        identity.layout_revision,
    ):
        raise ValueError("stale_record")
    if (
        float(layout["width"]),
        float(layout["height"]),
        int(layout["page_no"]),
        layout.get("rotation_ccw") or 0,
    ) != (identity.width, identity.height, identity.page_no, identity.rotation_ccw):
        raise ValueError("layout_frame")
    if fingerprint(layout) != identity.layout_revision:
        raise ValueError("stale_layout_content")
    evidence = {e["id"]: _checked(Evidence, e) for e in record["evidence"]}
    if len(evidence) != len(record["evidence"]):
        raise ValueError("duplicate_evidence")
    structure = _checked(PageStructure, record["structure"])
    witness = set(evidence) | {record["structure"]["id"]}
    key = identity.record()["id"]
    if structure.identity_id != key or any(e.identity_id != key for e in evidence.values()):
        raise ValueError("foreign_evidence")
    seen = set()
    for raw in record["obligations"]:
        obj = _checked(Obligation, raw)
        if obj.identity_id != key or set(obj.evidence_ids) - witness or raw["id"] in seen:
            raise ValueError("foreign_obligation")
        seen.add(raw["id"])
    return evidence, structure


def _pixels(identity, box):
    x, y, r, b = check_box(box)
    w = (r - x) * identity.width
    h = (b - y) * identity.height
    if w > ROI_MAX_WIDTH_PT or h > ROI_MAX_HEIGHT_PT or w * h > ROI_MAX_AREA_PT:
        return None
    # Account for CellReader crop pad, ceil at DPI, RGB image padding.
    # Allow source_box's <1.5% point-to-source dimension tolerance,
    # plus conservative image padding/rounding before admission.
    w *= 1.016
    h *= 1.016
    pad = max(0.15 * h, 1)
    return sum(
        (math.ceil((w + 2 * pad) * dpi / 72) + 26) * (math.ceil((h + 2 * pad) * dpi / 72) + 26)
        for _, dpi in ROI_VARIANTS
    )


def plan_page(record, identity, layout, *, budget=Budget(), limitation=None, reader_version=None):
    """Plan from frozen M1 evidence, with explicit external limitation veto."""
    evidence, structure = verify_record(record, identity, layout)
    rd, ld = fingerprint(record), fingerprint(layout)
    if limitation:
        limitation.verify_identity(identity)
        return Plan(identity, rd, ld, budget, "HOLD_LIMITATION", (), (), limitation)
    reader_version = digest(reader_version or local_reader_version())
    version = strategy_version()
    obligations = [o for o in record["obligations"] if o["status"] in ("OPEN", "CONFLICTING")]

    # Post-gold development: an indeterminate OCR token may be reread only
    # when independently localized to a punch zone in a timecard and known weak.
    # This is a new evidence attempt, not promotion of the token or the page.
    def localized_uncertainty(o):
        return (
            structure.signal == "timecard_like"
            and o["stage"] == "document_layout"
            and o["status"] == "INDETERMINATE"
            and o["reason"] == "uncertain_text"
            and any(
                (e := evidence.get(eid)) is not None
                and e.role == "punch_zone"
                and e.bbox is not None
                and e.confidence is not None
                and e.confidence < 65
                for eid in o["evidence_ids"]
            )
        )

    obligations.extend(o for o in record["obligations"] if localized_uncertainty(o))
    norows = any(m["recognized_rows"] == 0 for m in record["metrics"].values())
    sideways = (
        norows
        and (structure.sideways_text_ratio or 0) >= SIDEWAYS_THRESHOLD
        and (structure.punch_headers >= 2 or structure.directional_clocks >= 2)
    )
    if sideways and not obligations:
        # Indeterminate structural evidence plus strong geometric orientation: diagnostic remap only.
        obligations = [o for o in record["obligations"] if o["reason"].startswith("no_rows_")]
    if not obligations:
        return Plan(identity, rd, ld, budget, "HOLD_REVIEW", (), ())
    ids = tuple(sorted(o["id"] for o in obligations))
    witnesses = tuple(sorted({e for o in obligations for e in o["evidence_ids"]}))
    requests = []
    deferred = []
    total_pixels = 0
    cells = 0

    def add(strategy, ev, obs, box=None, pixels=0, depends=()):
        if len(requests) >= budget.max_attempts:
            deferred.append("attempt_cap")
            return None
        r = Request(
            identity.record()["id"],
            identity.source_digest,
            identity.layout_revision,
            ld,
            identity.page_no,
            rd,
            strategy,
            version,
            reader_version,
            box,
            ev,
            obs,
            depends,
            pixels,
        )
        requests.append(r)
        return r.record()["id"]

    first = add("REUSE_LAYOUT", witnesses, ids)
    if sideways:
        if first:
            add("REORIENT_LAYOUT", witnesses, ids, depends=(first,))
        # Do not use a crop in the original coordinates after an orientation hypothesis.
        deferred.append("rerun_structure_after_verified_orientation")
    elif first:
        grouped = {}
        for o in obligations:
            if o["stage"] != "document_layout" or (
                o["reason"] not in ROI_REASONS and not localized_uncertainty(o)
            ):
                continue
            for eid in o["evidence_ids"]:
                e = evidence.get(eid)
                if not e or e.bbox is None or e.role not in ("punch", "punch_zone", "marker"):
                    continue
                # A verified raster is required, and boundary-clipped cells stay held.
                box = check_box(e.bbox)
                if (
                    not record.get("raster_digest")
                    or min(box[0], box[1], 1 - box[2], 1 - box[3]) <= 0.001
                ):
                    deferred.append("unverified_roi_geometry")
                    continue
                # Tiny clipped fragments cannot carry a complete clock; they must
                # be localized in a larger proven region, not sent to OCR alone.
                if (box[2] - box[0]) * identity.width < ROI_MIN_WIDTH_PT or (
                    box[3] - box[1]
                ) * identity.height < ROI_MIN_HEIGHT_PT:
                    deferred.append("roi_below_readable_geometry")
                    continue
                pixels = _pixels(identity, box)
                if pixels is None:
                    deferred.append("roi_too_large")
                    continue
                priority = {
                    "malformed_clock": 0,
                    "dubious_reading": 1,
                    "uncertain_text": 2,
                    "unrepresented_ink": 3,
                }[o["reason"]]
                group = grouped.setdefault(
                    box, dict(e=set(), o=set(), pixels=pixels, priority=priority)
                )
                group["priority"] = min(group["priority"], priority)
                group["e"].add(eid)
                group["o"].add(o["id"])
        # Prefer specific suspect tokens, then smallest crop; exact duplicates coalesced.
        for box, g in sorted(
            grouped.items(), key=lambda item: (item[1]["priority"], item[1]["pixels"], item[0])
        ):
            if cells >= budget.max_roi_cells or total_pixels + g["pixels"] > budget.max_roi_pixels:
                deferred.append("roi_cap")
                continue
            if add(
                "REREAD_ROI",
                tuple(sorted(g["e"])),
                tuple(sorted(g["o"])),
                box,
                g["pixels"],
                (first,),
            ):
                cells += 1
                total_pixels += g["pixels"]
    disposition = "PLAN_SHADOW" if requests else "HOLD_BUDGET"
    return Plan(identity, rd, ld, budget, disposition, tuple(requests), tuple(deferred))


def _observed(record):
    s = record["structure"]
    return dict(
        signal=s["signal"],
        day_anchors=s["day_anchors"],
        directional_clocks=s["directional_clocks"],
        sideways_text_ratio=s["sideways_text_ratio"],
        obligations_open=sum(o["status"] in ("OPEN", "CONFLICTING") for o in record["obligations"]),
        event_digests={k: v["events_digest"] for k, v in record["metrics"].items()},
    )


def _reused_evidence(record, request):
    ids = set(request.evidence_ids)
    observations = []
    for e in record["evidence"]:
        if (
            e["id"] in ids
            and e["kind"] == "clock"
            and e["role"] == "punch"
            and e["direction"]
            and e["bbox"]
        ):
            observations.append(
                {k: e[k] for k in ("id", "clock", "direction", "day", "date", "day_basis", "bbox")}
            )
    return dict(
        kind="existing_layout_review",
        observations=observations,
        date_bound=sum(bool(e["day_basis"] and e["day"]) for e in observations),
        admitted_events=0,
    )


def _rotate(layout, identity, delta):
    changed = copy.deepcopy(layout)
    w, h = identity.width, identity.height
    changed.update(width=h, height=w, rotation_ccw=(identity.rotation_ccw + delta) % 360)
    for word in changed["words"]:
        x, y, r, b = (word[k] for k in ("x0", "y0", "x1", "y1"))
        coords = (y, w - r, b, w - x) if delta == 90 else (h - b, x, h - y, r)
        word.update(dict(zip(("x0", "y0", "x1", "y1"), coords)))
    changed["lines"] = group_words_into_lines(
        changed["words"], page_index=identity.page_no, y_tolerance=3
    )
    result_identity = Identity(
        identity.page_key,
        identity.source_digest,
        fingerprint(changed),
        identity.page_no,
        changed["rotation_ccw"],
        h,
        w,
    )
    return changed, result_identity


def _reorient(record, layout, identity, gray):
    variants = []
    for angle in (90, 270):
        changed, new_identity = _rotate(layout, identity, angle)
        derived = validate(
            new_identity,
            changed,
            {},
            np.ascontiguousarray(np.rot90(gray, angle // 90)) if gray is not None else None,
        )
        s = derived["structure"]
        variants.append(
            dict(
                rotation_delta=angle,
                derived_identity=new_identity.record(),
                layout_digest=fingerprint(changed),
                structure=s,
                evidence_digest=fingerprint(derived["evidence"]),
                directional_clocks=s["directional_clocks"],
                day_anchors=s["day_anchors"],
            )
        )
    # Geometric uprightness alone cannot distinguish +90 from -90. Preserve both.
    ranked = sorted(variants, key=lambda v: v["day_anchors"], reverse=True)
    a, b = ranked
    preferred = (
        a["rotation_delta"]
        if a["day_anchors"] >= 3
        and a["day_anchors"] >= b["day_anchors"] + 3
        and a["directional_clocks"] >= 2
        and (a["structure"]["sideways_text_ratio"] or 0) < 0.20
        else None
    )
    return dict(
        kind="derived_layout_comparison",
        variants=variants,
        preferred_hypothesis=preferred,
        admitted_events=0,
        requires_independent_visual_verification=True,
    )


def _roi_vote(readings):
    """Correlated two-variant OCR consensus, not source verification or an event."""
    from core.documents.ocr_recovery_policy import explicit_clock

    if len(readings) != 2 or [(r.get("variant"), r.get("dpi")) for r in readings] != list(
        ROI_VARIANTS
    ):
        return dict(kind="roi_unresolved", observation=None, admitted_events=0)
    parsed = []
    for row in readings:
        score = row.get("score")
        if (
            not isinstance(score, (int, float))
            or not math.isfinite(score)
            or not 0.85 <= score <= 1
        ):
            return dict(kind="roi_unresolved", observation=None, admitted_events=0)
        clock = explicit_clock(row.get("text", ""), exact=True)
        if not clock or not clock[3]:
            return dict(kind="roi_unresolved", observation=None, admitted_events=0)
        parsed.append(clock)
    if parsed[0] != parsed[1]:
        return dict(kind="roi_unresolved", observation=None, admitted_events=0)
    direction, h, m, _ = parsed[0]
    return dict(
        kind="roi_clock_proposal",
        observation=dict(clock=f"{h:02}:{m:02}", direction=direction, date=None, day=None),
        admitted_events=0,
        requires_independent_visual_verification=True,
    )


class AttemptCache:
    """Immutable raw result cache; corrupt entries fail closed, never overwritten."""

    def __init__(self, path=None):
        self.path = Path(path) if path is not None else None
        self.mem = {}

    def _file(self, key):
        return self.path / (digest(key) + ".json")

    def get(self, key):
        if self.path is None:
            value = self.mem.get(key)
        else:
            file = self._file(key)
            if not file.exists():
                return None
            value = json.loads(file.read_bytes())
        if value is None:
            return None
        payload = {k: v for k, v in value.items() if k != "checksum"}
        if (
            value.get("checksum") != fingerprint(payload)
            or payload.get("key") != key
            or payload.get("schema") != SCHEMA
        ):
            raise ValueError("corrupt_attempt_cache")
        return copy.deepcopy(payload["raw"])

    def put(self, key, raw):
        payload = dict(schema=SCHEMA, key=key, raw=raw)
        value = dict(payload, checksum=fingerprint(payload))
        prior = self.get(key)
        if prior is not None:
            if fingerprint(prior) != fingerprint(raw):
                raise ValueError("attempt_cache_collision")
            return
        if self.path is None:
            self.mem[key] = value
            return
        self.path.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile(mode="w", encoding="utf-8", dir=self.path, delete=False) as t:
            tmp = Path(t.name)
            json.dump(value, t, allow_nan=False)
            t.flush()
            os.fsync(t.fileno())
        try:
            os.link(tmp, self._file(key))
        except FileExistsError:
            if fingerprint(self.get(key)) != fingerprint(raw):
                raise ValueError("attempt_cache_collision")
        finally:
            tmp.unlink(missing_ok=True)


def _source(path, identity):
    path = Path(path)
    if not path.is_file() or path.is_symlink() or file_digest(path) != identity.source_digest:
        raise ValueError("source_mismatch")
    return path


def _raster(path, identity, record):
    gray, _, _ = render(path, identity)
    from hashlib import sha256

    current = fingerprint([gray.shape, sha256(gray.tobytes()).hexdigest()])
    if current != record.get("raster_digest"):
        raise ValueError("raster_mismatch")
    return gray


def _verified_prior(plan, prior_attempts, before):
    """Resume only immutable receipts from this exact plan, including failed costs."""
    requests = {r.record()["id"]: r for r in plan.requests}
    done = set()
    cells = pixels = elapsed = 0
    for item in prior_attempts:
        raw = item["receipt"]
        receipt = _checked(RecoveryAttempt, raw)
        request = requests.get(receipt.request_id)
        if (
            request is None
            or receipt.request_id in done
            or receipt.reuse_key != request.reuse_key
            or receipt.method != request.strategy
            or receipt.before_digest != fingerprint(before)
            or fingerprint(item["before"]) != receipt.before_digest
            or fingerprint(item["after"]) != receipt.after_digest
            or fingerprint(item["after"]["observation"]) != receipt.result_digest
            or item["after"]["obligations_closed"] != 0
            or item["after"]["operational_event_digests"] != before["event_digests"]
        ):
            raise ValueError("stale_attempt_receipt")
        if set(request.depends_on) - done:
            raise ValueError("receipt_dependency")
        if receipt.outcome in ("candidate", "no_gain", "ambiguous"):
            done.add(receipt.request_id)
        cells += receipt.live_roi_cells
        pixels += receipt.live_pixels
        elapsed += receipt.elapsed_ms
    return done, cells, pixels, elapsed


def execute_plan(
    plan,
    record,
    layout,
    source,
    *,
    cache=None,
    allow_reread=False,
    reader=None,
    selected_request_ids=None,
    prior_attempts=(),
):
    """Execute ordered diagnostic requests, with all live rereads explicitly opt-in.

    No operational writes. Source identity and cached geometry are verified again.
    Failure and budget skips never masquerade as success; no event or gap is mutated.
    """
    if fingerprint(record) != plan.record_digest or fingerprint(layout) != plan.layout_digest:
        raise ValueError("stale_plan")
    verify_record(record, plan.identity, layout)
    if not plan.requests:
        return dict(plan=plan.record(), attempts=[], deferred=[], admitted_events=0)
    # Rebuild deterministic plan to reject modified requests or budget bypass.
    expected = plan_page(
        record,
        plan.identity,
        layout,
        budget=plan.budget,
        limitation=plan.limitation,
        reader_version=plan.requests[0].reader_version,
    )
    if expected.record() != plan.record():
        raise ValueError("tampered_plan")
    source = _source(source, plan.identity)
    cache = cache if cache is not None else AttemptCache()
    start = monotonic()
    used_cells = used_pixels = 0
    attempts = []
    deferred = []
    gray = None
    before = _observed(record)
    done, prior_cells, prior_pixels, prior_elapsed = _verified_prior(plan, prior_attempts, before)
    request_ids = {r.record()["id"] for r in plan.requests}
    if selected_request_ids is not None and not set(selected_request_ids) <= request_ids:
        raise ValueError("unknown_request_selection")
    for request in plan.requests:
        rid = request.record()["id"]
        if rid in done or (selected_request_ids is not None and rid not in selected_request_ids):
            continue
        if len(prior_attempts) + len(attempts) >= plan.budget.max_attempts:
            deferred.append(dict(request_id=rid, reason="attempt_cap"))
            continue
        if set(request.depends_on) - done:
            deferred.append(dict(request_id=rid, reason="dependency_not_completed"))
            continue
        if prior_elapsed + (monotonic() - start) * 1000 >= plan.budget.max_elapsed_ms:
            deferred.append(dict(request_id=rid, reason="elapsed_cap"))
            continue
        stamp = monotonic()
        cells = pixels = 0
        cached = False
        try:
            if request.strategy == "REREAD_ROI":
                if gray is None:
                    gray = _raster(source, plan.identity, record)
                raw = cache.get(request.reuse_key)
                if raw is not None:
                    cached = True
                else:
                    if not allow_reread:
                        deferred.append(dict(request_id=rid, reason="live_reread_disabled"))
                        continue
                    if (
                        prior_cells + used_cells >= plan.budget.max_roi_cells
                        or prior_pixels + used_pixels + request.estimated_pixels
                        > plan.budget.max_roi_pixels
                    ):
                        deferred.append(dict(request_id=rid, reason="roi_cap"))
                        continue
                    # Exact reader version is part of the key; test providers declare their version.
                    if reader is None:
                        if request.reader_version != local_reader_version():
                            raise ValueError("reader_version_mismatch")
                        from core.documents.ocr_recovery_reader import CellReader

                        reader = CellReader()
                    else:
                        if getattr(reader, "version", None) != request.reader_version:
                            raise ValueError("reader_version_mismatch")
                    from core.documents.ocr_recovery_reader import source_box
                    import pymupdf

                    with pymupdf.open(source) as pdf:
                        page = pdf[plan.identity.page_no - 1]
                        x, y, r, b = request.bbox
                        w, h = plan.identity.width, plan.identity.height
                        points = (x * w, y * h, r * w, b * h)
                        clip, _ = source_box(layout, page, points)
                        actual_upper = sum(
                            (math.ceil(clip.width * dpi / 72) + 26)
                            * (math.ceil(clip.height * dpi / 72) + 26)
                            for _, dpi in ROI_VARIANTS
                        )
                        if actual_upper > request.estimated_pixels:
                            raise ValueError("roi_pixel_bound")
                        cells = 1
                        pixels = request.estimated_pixels
                        used_cells += cells
                        used_pixels += pixels
                        raw = reader(page, layout, points)
                    _source(source, plan.identity)
                    cache.put(request.reuse_key, raw)
                result = _roi_vote(raw)
                result["raw_reading_digest"] = fingerprint(raw)
                outcome = "candidate" if result["observation"] else "no_gain"
            else:
                raw = cache.get(request.reuse_key)
                if raw is not None:
                    result = raw
                    cached = True
                else:
                    if request.strategy == "REUSE_LAYOUT":
                        result = _reused_evidence(record, request)
                    else:
                        if gray is None:
                            gray = _raster(source, plan.identity, record)
                        result = _reorient(record, layout, plan.identity, gray)
                    cache.put(request.reuse_key, result)
                if request.strategy == "REUSE_LAYOUT":
                    outcome = "candidate" if result["observations"] else "no_gain"
                else:
                    outcome = (
                        "candidate" if result["preferred_hypothesis"] is not None else "ambiguous"
                    )
            done.add(rid)
        except (ValueError, TypeError, KeyError, OSError, RuntimeError, ImportError) as exc:
            result = dict(kind="attempt_failed", error=type(exc).__name__, admitted_events=0)
            outcome = "failed"
        elapsed = round((monotonic() - stamp) * 1000)
        # Compare baseline and evidence proposition, never pretend a changed Effective projection.
        after = dict(
            observation=result,
            operational_event_digests=before["event_digests"],
            obligations_closed=0,
        )
        receipt = RecoveryAttempt(
            rid,
            request.reuse_key,
            request.strategy,
            outcome,
            fingerprint(before),
            fingerprint(after),
            fingerprint(result),
            elapsed,
            cells,
            pixels,
            cached,
        ).record()
        attempts.append(dict(receipt=receipt, before=before, after=after))
    _source(source, plan.identity)
    return dict(
        plan=plan.record(),
        attempts=attempts,
        deferred=deferred,
        costs=dict(
            live_roi_cells=used_cells,
            live_pixels=used_pixels,
            elapsed_ms=round((monotonic() - start) * 1000),
        ),
        admitted_events=0,
    )
