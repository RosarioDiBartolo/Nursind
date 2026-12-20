from __future__ import annotations

import os
from dataclasses import dataclass, field

from core.documents.ocr_options import OcrOptions


@dataclass(slots=True)
class ExtractDocumentsFromIndexOptions:
    out: str
    index: str
    excluded: str
    included: str
    skip_included: bool = True
    reprocess_included: bool = False
    reprocess_excluded: bool = False
    workers: int = 8
    download_workers: int | None = None
    extract_workers: int = max(1, os.cpu_count() or 1)
    max_in_flight: int = 128
    flush_every: int = 100
    limit: int = 0
    log_every: int = 50
    min_normal_score: float = 0.72
    min_score_delta: float = 0.08
    report: str = "extract_documents_from_index.report.json"
    verbose: bool = False
    ocr: OcrOptions = field(default_factory=OcrOptions)
    task_engine: bool = True
    profile_ocr: bool = False
    page_batch_size: int = 16
    page_parallel_threshold: int = 32
    file_ids: tuple[str, ...] = ()
    reprocess_pages: dict[str, tuple[int, ...]] = field(default_factory=dict)
    preserve_existing_on_failure: bool = False
    workspace_inventory: bool = False
    reconcile_only: bool = False

    def __post_init__(self):
        if type(self.task_engine) is not bool:
            raise ValueError("task_engine must be a boolean")
        if type(self.profile_ocr) is not bool or self.profile_ocr and not self.task_engine:
            raise ValueError("profile_ocr requires the persistent task engine and a boolean value")
        if self.reprocess_pages:
            if not self.task_engine or self.reprocess_included or self.reprocess_excluded or not self.skip_included:
                raise ValueError("reprocess_pages requires task_engine and no whole-document force flags")
            if any(not isinstance(key, str) or not key or not pages
                   or any(type(n) is not int or n < 1 for n in pages)
                   or len(set(pages)) != len(pages)
                   for key, pages in self.reprocess_pages.items()):
                raise ValueError("reprocess_pages requires unique positive page numbers per source ID")
        for name in ("page_batch_size", "page_parallel_threshold"):
            if type(getattr(self, name)) is not int or getattr(self, name) < 1:
                raise ValueError(f"{name} must be a positive integer")
