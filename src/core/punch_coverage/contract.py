"""Immutable M0 evidence contracts. IDs include policy and source, never path or raw text."""

from dataclasses import asdict, dataclass
from math import isfinite

from core.pipeline.fingerprints import fingerprint

SCHEMA = "nursind.punch_coverage.v1"
POLICY = "shadow.1.1"
FRAME = "upright_layout_normalized_top_left"
Box = tuple[float, float, float, float]


def check_box(box):
    if len(box) != 4 or not all(isfinite(n) for n in box):
        raise ValueError("invalid_box")
    if not (0 <= box[0] < box[2] <= 1 and 0 <= box[1] < box[3] <= 1):
        raise ValueError("invalid_box")
    return tuple(box)


class Record:
    def record(self):
        payload = asdict(self)
        return dict(id=fingerprint([SCHEMA, POLICY, type(self).__name__, payload]), **payload)


@dataclass(frozen=True)
class Identity(Record):
    page_key: str
    source_digest: str
    layout_revision: str
    page_no: int
    rotation_ccw: int
    width: float
    height: float
    coordinate_frame: str = FRAME

    def __post_init__(self):
        for key in (self.page_key, self.source_digest, self.layout_revision):
            if len(key) != 64 or any(c not in "0123456789abcdef" for c in key):
                raise ValueError("invalid_digest")
        if (
            self.page_no < 1
            or self.rotation_ccw not in (0, 90, 180, 270)
            or self.coordinate_frame != FRAME
        ):
            raise ValueError("invalid_frame")
        if not all(isfinite(x) and x > 0 for x in (self.width, self.height)):
            raise ValueError("invalid_dimensions")


@dataclass(frozen=True)
class Evidence(Record):
    identity_id: str
    origin: str
    kind: str
    role: str
    bbox: Box | None
    word_indices: tuple[int, ...] = ()
    span: tuple[int, int] | None = None
    clock: str | None = None
    day: int | None = None
    direction: str | None = None
    confidence: float | None = None
    date: str | None = None
    day_basis: str | None = None
    day_word_indices: tuple[int, ...] = ()
    day_bbox: Box | None = None
    next_day_indices: tuple[int, ...] = ()
    next_day_bbox: Box | None = None

    def __post_init__(self):
        if self.day_bbox is not None:
            check_box(self.day_bbox)
        if self.day_basis and (not self.day_word_indices or not self.day_bbox or not self.day):
            raise ValueError("missing_day_evidence")
        if self.next_day_bbox is not None:
            check_box(self.next_day_bbox)
        if self.day_basis not in (None, "printed_date", "printed_weekday", "bounded_continuation"):
            raise ValueError("invalid_day_basis")
        if self.day_basis == "bounded_continuation" and (
            not self.next_day_indices or not self.next_day_bbox
        ):
            raise ValueError("unbounded_day")
        if self.day_basis != "bounded_continuation" and (
            self.next_day_indices or self.next_day_bbox
        ):
            raise ValueError("unexpected_day_bound")
        if self.bbox is not None:
            check_box(self.bbox)
        if self.direction not in (None, "E", "U") or (
            self.day is not None and not 1 <= self.day <= 31
        ):
            raise ValueError("invalid_attributes")
        if self.confidence is not None and not 0 <= self.confidence <= 100:
            raise ValueError("invalid_confidence")


@dataclass(frozen=True)
class PageStructure(Record):
    """Page-level observations that do not depend on any extracted entities."""

    identity_id: str
    signal: str
    raster: str
    glyph_bands: int
    repeated_bands: int
    day_anchors: int
    directional_clocks: int
    absence_labels: int
    punch_headers: int
    payroll_labels: int
    sideways_text_ratio: float | None
    outside_boxes: int
    boundary_boxes: int


@dataclass(frozen=True)
class Obligation(Record):
    identity_id: str
    stage: str
    reason: str
    evidence_ids: tuple[str, ...]
    action: str
    status: str = "OPEN"
    entity_ids: tuple[str, ...] = ()
    depends_on: tuple[str, ...] = ()

    def __post_init__(self):
        if self.stage not in ("document_layout", "parsed", "effective"):
            raise ValueError("invalid_stage")
        if not self.evidence_ids and not self.entity_ids:
            raise ValueError("missing_witness")
        if self.status not in ("OPEN", "MATCHED", "INDETERMINATE", "CONFLICTING", "EXCLUDED"):
            raise ValueError("invalid_status")
        if self.status == "MATCHED" and not (self.entity_ids and self.evidence_ids):
            raise ValueError("missing_match")


@dataclass(frozen=True)
class Attempt(Record):
    """Reserved for executed work. A proposal never counts as an attempt or resolution."""

    identity_id: str
    obligation_ids: tuple[str, ...]
    strategy: str
    parameters_digest: str
    input_digest: str
    outcome: str
    result_ids: tuple[str, ...]
    elapsed_ms: int
    retryable: bool

    def __post_init__(self):
        if (
            self.elapsed_ms < 0
            or not self.obligation_ids
            or self.outcome not in ("success", "failed", "no_gain", "timeout")
        ):
            raise ValueError("invalid_attempt")

    @property
    def reuse_key(self):
        return fingerprint(
            [SCHEMA, self.identity_id, self.strategy, self.parameters_digest, self.input_digest]
        )
