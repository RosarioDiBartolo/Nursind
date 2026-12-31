"""Advisory intake for newly imported physical pages, never a publication gate."""
from collections import Counter
import csv
import logging
import sqlite3

from core.pipeline.progress import progress_operation
from core.workspace import saved_coverage_io as io

logger = logging.getLogger(__name__)

# A missing or unreadable registry must not reopen a closed page or block import.
_DATA_ERRORS = (OSError, sqlite3.Error, csv.Error, KeyError, TypeError, ValueError)


def incoming(runs, db, documents):
    """Select the delta before replacing the old Parsed identities."""
    accepted = io.accepted_directory(runs)
    if not documents or not accepted.is_dir():
        return None
    try:
        with progress_operation("Saved coverage | incoming documents", total=len(documents)) as op:
            op.set_activity("reusing accepted physical keys")
            closed = io.closed_outcomes(accepted)
            keys = set()
            unknown = duplicates = 0
            for doc in documents:
                for page in doc["pages"]:
                    record = page["page_record"]
                    digest = record.get("source_digest")
                    number = record.get("page_no")
                    if (not io.valid_digest(digest) or doc.get("source_digest") != digest
                            or record.get("source_mismatch") or not str(number).isdecimal()
                            or int(number) < 1):
                        unknown += 1
                        continue
                    key = f"{digest}-{int(number)}"
                    duplicates += key in keys
                    keys.add(key)
                op.advance()
            reused = keys.intersection(closed)
            pending = keys - reused
            op.set_activity("excluding existing documents and aliases")
            previous = set()
            if pending:
                for lot, doc, digest in io.matching_documents(db, {k.split("-")[0] for k in pending}):
                    for (number,) in db.execute("SELECT number FROM pages WHERE lot=? AND doc=?", (lot, doc)):
                        key = f"{digest}-{number}"
                        if key in pending:
                            previous.add(key)
            pending -= previous
            historical = Counter(closed[k] for k in reused)
            op.finish(details=f"reused={len(reused)} existing={len(previous)} duplicates={duplicates} "
                              f"unidentified={unknown} pending={len(pending)} failed=0")
            return pending, historical
    except _DATA_ERRORS as exc:
        logger.warning("Saved coverage | unavailable registry or identities (%s), no pages selected",
                       type(exc).__name__)
        return None


def inspect_new(db, selection):
    """Use only the bound evidence already available at projection time."""
    if selection is None:
        return
    pending, historical = selection
    reused = sum(historical.values())
    bound = sum(n for reason, n in historical.items() if reason.startswith("bound_"))
    try:
        with progress_operation("Saved coverage | incoming evidence", total=len(pending)) as op:
            refs = io.projection(db, pending) if pending else {}
            confirmed = 0
            for key in pending:
                confirmed += io.confirmed(refs.get(key, ()))
                op.advance()
            # Unknown coverage is a valid result, independent of the import status.
            op.finish(details=f"archived={reused} archived_bound={bound} new={len(pending)} "
                              f"confirmed={confirmed} indeterminate={len(pending)-confirmed} "
                              "rechecked_archived=0 failed=0")
    except _DATA_ERRORS as exc:
        logger.warning("Saved coverage | incoming evidence unavailable (%s), indeterminate=%d",
                       type(exc).__name__, len(pending))
