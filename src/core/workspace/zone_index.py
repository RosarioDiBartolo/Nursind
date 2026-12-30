"""Page-local index over immutable receipts. No Workspace writes or raster access."""
import math
import re
from collections import defaultdict

from core.pipeline.fingerprints import fingerprint
from core.workspace.geometry_recovery import need

SHA = re.compile("[0-9a-f]{64}")
HISTORY = {"prior_overlap", "no_glyph_unverified", "external_hold", "overlap_hold",
           "identical_hold", "reused_no_glyph_unverified"}


class ZoneIndex:
    def __init__(self, pdf, page):
        need(SHA.fullmatch(pdf) and type(page) is int and page > 0, "page_identity")
        self.pdf, self.page = pdf, page
        self.entries = {}
        self.by_dependency = defaultdict(set)

    def dependencies(self, frame, zone, stage, versions, inputs):
        box = zone["bbox"]
        need(SHA.fullmatch(frame) and len(box) == 4 and
             all(type(n) in (float, int) and math.isfinite(n) for n in box)
             and 0 <= box[0] < box[2] and 0 <= box[1] < box[3], "geometry")
        location = [self.pdf, self.page, frame, zone["roi"], list(map(float, box)),
                    zone.get("line_id"), zone.get("date"), zone.get("column")]
        return fingerprint([location, stage, versions, inputs])

    def add(self, frame, zone, stage, versions, inputs, *, source, receipt, outcome,
            reason, reusable=False, event=None, observed_at=None):
        dep = self.dependencies(frame, zone, stage, versions, inputs)
        need(SHA.fullmatch(receipt), "receipt")
        key = fingerprint([dep, source, receipt, outcome, reason, event])
        self.entries[key] = dict(id=key, dependency=dep, frame=frame, zone=zone,
                                 stage=stage, versions=versions, source=source,
                                 receipt=receipt, outcome=outcome, reason=reason,
                                 event=event, observed_at=observed_at)
        if reusable and reason not in HISTORY and outcome not in HISTORY:
            self.by_dependency[dep].add(key)

    def reuse(self, frame, zone, stage, versions, inputs):
        keys = self.by_dependency.get(self.dependencies(frame, zone, stage, versions, inputs), ())
        if len(keys) == 1:
            return self.entries[next(iter(keys))]
        return None

    def partition(self, requests):
        """Return cached evidence and pending requests, without scheduling any work."""
        cached, pending = {}, {}
        for request in requests:
            dep = self.dependencies(**request)
            hit = self.reuse(**request)
            if hit is None:
                pending[dep] = request
            else:
                cached[dep] = hit
        return cached, pending

    def traces(self, layout, medium):
        groups = {}
        for record in self.entries.values():
            frame, zone = record["frame"], record["zone"]
            source = "medium" if frame != layout and frame == medium else "published"
            trace = groups.setdefault(frame, dict(source=source, frame=frame,
                aligned=frame in (layout, medium), candidates=[], gaps=[], regions=[]))
            trace["regions"].append(dict(id=record["id"], decision=record["outcome"],
                guard=record["reason"], prior=False, gaps=[], bbox=zone["bbox"], check=record))
        return list(groups.values())
