from __future__ import annotations

from dataclasses import dataclass, fields
import math
import logging
import os

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class OcrOptions:
    """Local OCR; RapidOCR PP-OCRv6 Medium with an optional Tesseract fallback."""

    enabled: bool = False
    engine: str = "rapidocr"
    fallback: bool = False
    gpu: bool = False
    threads: int = 1
    executable: str = "tesseract"
    language: str = "ita+eng"
    dpi: int = 300
    psm: int = 6
    timeout_seconds: float = 120.0
    min_native_chars: int = 100
    min_native_lines: int = 5
    min_image_area_ratio: float = 0.25
    max_pixels: int = 25_000_000
    auto_orient: bool = True
    deskew: bool = True
    preprocess: bool = True
    region_ocr: bool = True
    # Append fields so older Windows spawn payloads retain their positional
    # slot meaning. This also protects an already-running pre-update run.
    inter_op_threads: int = 1
    png_compression: int = 6
    orientation_strategy: str = 'legacy'
    region_strategy: str = 'legacy'

    def __setstate__(self,state):
        names=[field.name for field in fields(self)]
        if isinstance(state,dict):
            values=state
        else:
            # M4-M3 briefly declared runtime fields next to `threads`, and M2
            # declared orientation_strategy next to auto_orient. Accept those
            # positional payloads as well as the original 18-field contract.
            if len(state)>=20 and type(state[5]) is int and type(state[6]) is int:
                original=names[:18]
                old=original[:5]+['inter_op_threads','png_compression']+original[5:]
                if len(state)>=21:
                    old.insert(old.index('auto_orient')+1,'orientation_strategy')
                if len(state)>=22:
                    old.append('region_strategy')
                values=dict(zip(old,state))
            else:
                values=dict(zip(names,state))
        for field in fields(self):
            object.__setattr__(self,field.name,values.get(field.name,field.default))
        self.__post_init__()

    def __post_init__(self) -> None:
        for name in ('enabled','fallback','gpu','auto_orient','deskew','preprocess','region_ocr'):
            if not isinstance(getattr(self,name), bool):
                raise ValueError(f'ocr.{name} must be a boolean')
        if self.engine not in {"rapidocr", "tesseract"}:
            raise ValueError("ocr.engine must be rapidocr or tesseract")
        if self.orientation_strategy not in {'legacy','adaptive'}:
            raise ValueError('ocr.orientation_strategy must be legacy or adaptive')
        if self.region_strategy not in {'legacy','adaptive'}:
            raise ValueError('ocr.region_strategy must be legacy or adaptive')
        for name in ('threads','inter_op_threads'):
            if type(getattr(self,name)) is not int or not 1 <= getattr(self,name) <= 32:
                raise ValueError(f'ocr.{name} must be an integer in [1, 32]')
        if type(self.png_compression) is not int or not 0 <= self.png_compression <= 9:
            raise ValueError('ocr.png_compression must be an integer in [0, 9]')
        for name in ("executable", "language"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"ocr.{name} must be a non-empty string")
        for name, minimum, maximum in (
            ("dpi", 72, 600),
            ("psm", 1, 13),
            ("min_native_chars", 1, 10000),
            ("min_native_lines", 1, 1000),
            ("max_pixels", 1_000_000, 100_000_000),
        ):
            value = getattr(self, name)
            if type(value) is not int or not minimum <= value <= maximum:
                raise ValueError(f"ocr.{name} must be an integer in [{minimum}, {maximum}]")
        if self.psm == 2:
            raise ValueError("ocr.psm 2 does not perform text recognition")
        for name, lower_bound, upper_bound in (
            ("timeout_seconds", 1, 3600),
            ("min_image_area_ratio", 0.01, 1),
        ):
            value = getattr(self, name)
            if (
                type(value) not in (int, float)
                or not math.isfinite(value)
                or not lower_bound <= value <= upper_bound
            ):
                raise ValueError(f"ocr.{name} must be a number in [{lower_bound}, {upper_bound}]")


def log_runtime_budget(options, workers):
    """Record requested execution settings, not a claim about actual CPU utilization."""
    from core.documents.rapid_ocr import MODEL
    logical = os.cpu_count() or 1
    settings = {'workers':workers,'logical_cpus':logical,'engine':options.engine,
                'requested_model':MODEL if options.engine == 'rapidocr' else 'tesseract',
                'tesseract_fallback':options.engine == 'rapidocr' and options.fallback,
                'requested_provider':'cuda' if options.gpu else 'cpu',
                'intra_op_threads':options.threads,'inter_op_threads':getattr(options,'inter_op_threads',1),
                'png_compression':getattr(options,'png_compression',6),'dpi':options.dpi,
                'timeout_seconds':options.timeout_seconds}
    logger.info('OCR runtime | engine=%s requested_model=%s fallback=%s provider=%s workers=%s '
                'intra=%s inter=%s dpi=%s timeout=%ss | logical CPUs=%s',
                options.engine,settings['requested_model'],settings['tesseract_fallback'],
                settings['requested_provider'],workers,options.threads,settings['inter_op_threads'],
                options.dpi,options.timeout_seconds,logical)
    if options.engine == 'rapidocr' and not options.gpu and workers*options.threads > logical:
        logger.warning('OCR CPU oversubscription risk | workers x intra-op threads=%s > logical CPUs=%s; measure throughput before increasing concurrency',
                       workers*options.threads,logical)
    return settings
