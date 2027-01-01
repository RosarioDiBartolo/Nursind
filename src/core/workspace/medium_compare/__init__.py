"""Compare verified original-page OCR receipts in memory for one named batch."""

from collections import Counter
import logging
from pathlib import Path

from core.events.extraction.versioning import current_parser
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation

from .comparison import compare_one
from .movement_diagnostics import diagnose_movements as diagnose_movements
from .snapshots import snapshot

logger = logging.getLogger(__name__)


def compare_batch(*, keys: list[str], workspace: Path, medium: Path, archive: Path,
                  expected_revision: int = 6122, detailed: bool = False):
    """Accept an explicit verified batch only. Never write files or modify the Workspace."""
    if not 1 <= len(keys) <= 32 or len(keys) != len(set(keys)):
        raise ValueError("invalid_batch")
    pages, summary = {}, Counter()
    with progress_operation("Medium | confronto complementare", total=len(keys), interval=12) as op:
        op.set_activity("verifica delle fonti congelate")
        parser = current_parser()
        with snapshot(workspace, medium, archive, expected_revision) as source:
            logger.info("Medium | revisione %s, parser %s, %d pagine",
                        expected_revision, parser["parser_version"], len(keys))
            for key in sorted(keys):
                op.set_activity("incrocio letture e replay del parser")
                pages[key] = compare_one(source, key)
                summary.update(pages[key]["summary"])
                op.advance()
        if parser != current_parser():
            raise ValueError("parser_changed_during_comparison")
        result = dict(status="ok", total=len(pages), summary=dict(summary), parser=parser,
                      revision=expected_revision, use="complementary_only")
        result["digest"] = fingerprint([result, pages])
        if detailed:
            result["pages"] = pages
        op.finish(details=f"{len(pages)}/{len(keys)} (100%), 0 errori, 0 pendenti, solo RAM")
    return result
