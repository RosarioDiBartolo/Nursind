"""M2 immutable planning and attempt receipts. No operational event writer."""

from dataclasses import asdict, dataclass
from core.pipeline.fingerprints import fingerprint
from core.punch_coverage.contract import Identity, check_box

SCHEMA = "nursind.punch_recovery.shadow.v1"
POLICY = "m2.shadow.3"
METHODS = ("REUSE_LAYOUT", "REORIENT_LAYOUT", "REREAD_ROI")
LIMITATIONS = ("physical_clipping", "no_printed_day", "unreadable_source")
ROI_VARIANTS = (("raw", 300), ("contrast", 450))


def digest(value):
    if (
        not isinstance(value, str)
        or len(value) != 64
        or any(c not in "0123456789abcdef" for c in value)
    ):
        raise ValueError("invalid_digest")
    return value


class Record:
    def record(self):
        value = asdict(self)
        return dict(id=fingerprint([SCHEMA, POLICY, type(self).__name__, value]), **value)


@dataclass(frozen=True)
class Budget:
    """Hard admission caps. Wall time is checked between attempts, not an OCR timeout."""

    max_attempts: int = 8
    max_roi_cells: int = 4
    max_roi_pixels: int = 600000
    max_elapsed_ms: int = 60000

    def __post_init__(self):
        if any(type(x) is not int or x < 0 for x in asdict(self).values()):
            raise ValueError("invalid_budget")


@dataclass(frozen=True)
class Limitation(Record):
    """External positive visual proof; never generated from an absent OCR token."""

    identity_id: str
    source_digest: str
    layout_revision: str
    page_no: int
    proof_digest: str
    reason: str

    def __post_init__(self):
        for x in (self.identity_id, self.source_digest, self.layout_revision, self.proof_digest):
            digest(x)
        if self.reason not in LIMITATIONS or self.page_no < 1:
            raise ValueError("invalid_limitation")

    def verify_identity(self, identity):
        if (self.identity_id, self.source_digest, self.layout_revision, self.page_no) != (
            identity.record()["id"],
            identity.source_digest,
            identity.layout_revision,
            identity.page_no,
        ):
            raise ValueError("stale_limitation")


@dataclass(frozen=True)
class Request(Record):
    identity_id: str
    source_digest: str
    layout_revision: str
    layout_digest: str
    page_no: int
    record_digest: str
    strategy: str
    strategy_version: str
    reader_version: str
    bbox: tuple | None
    evidence_ids: tuple
    obligation_ids: tuple
    depends_on: tuple = ()
    estimated_pixels: int = 0

    def __post_init__(self):
        for value in (
            self.identity_id,
            self.source_digest,
            self.layout_revision,
            self.layout_digest,
            self.record_digest,
            self.strategy_version,
            self.reader_version,
        ):
            digest(value)
        if self.strategy not in METHODS or not self.obligation_ids or self.page_no < 1:
            raise ValueError("invalid_request")
        if self.strategy == "REREAD_ROI":
            if self.bbox is None or self.estimated_pixels <= 0 or not self.evidence_ids:
                raise ValueError("roi_requires_witness")
            check_box(self.bbox)
        elif self.bbox is not None or self.estimated_pixels:
            raise ValueError("unexpected_roi")
        for value in (*self.evidence_ids, *self.obligation_ids, *self.depends_on):
            digest(value)

    @property
    def reuse_key(self):
        # Raw cell readings can be reused across obligation IDs when exact inputs match.
        # Layout-only comparisons depend on the baseline report itself.
        return fingerprint(
            [
                SCHEMA,
                POLICY,
                self.identity_id,
                self.source_digest,
                self.layout_revision,
                self.layout_digest,
                self.page_no,
                self.strategy,
                self.strategy_version,
                self.reader_version,
                self.bbox,
                ROI_VARIANTS if self.strategy == "REREAD_ROI" else self.record_digest,
            ]
        )


@dataclass(frozen=True)
class Plan:
    identity: Identity
    record_digest: str
    layout_digest: str
    budget: Budget
    disposition: str
    requests: tuple[Request, ...]
    deferred: tuple[str, ...]
    limitation: Limitation | None = None

    def record(self):
        value = dict(
            schema=SCHEMA,
            policy=POLICY,
            mode="shadow",
            identity=self.identity.record(),
            record_digest=self.record_digest,
            layout_digest=self.layout_digest,
            budget=asdict(self.budget),
            disposition=self.disposition,
            deferred=self.deferred,
            requests=[dict(r.record(), reuse_key=r.reuse_key) for r in self.requests],
            limitation=self.limitation.record() if self.limitation else None,
        )
        return dict(id=fingerprint(value), **value)


@dataclass(frozen=True)
class RecoveryAttempt(Record):
    request_id: str
    reuse_key: str
    method: str
    outcome: str
    before_digest: str
    after_digest: str
    result_digest: str
    elapsed_ms: int
    live_roi_cells: int
    live_pixels: int
    cached: bool

    def __post_init__(self):
        for value in (
            self.request_id,
            self.reuse_key,
            self.before_digest,
            self.after_digest,
            self.result_digest,
        ):
            digest(value)
        if self.method not in METHODS or self.outcome not in (
            "candidate",
            "no_gain",
            "ambiguous",
            "failed",
            "budget_exceeded",
        ):
            raise ValueError("invalid_attempt")
        if any(
            type(x) is not int or x < 0
            for x in (self.elapsed_ms, self.live_roi_cells, self.live_pixels)
        ):
            raise ValueError("invalid_attempt_cost")
        if self.cached and (self.live_roi_cells or self.live_pixels):
            raise ValueError("cached_cost")
