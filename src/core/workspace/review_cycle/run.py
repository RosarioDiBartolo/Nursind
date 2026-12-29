"""One reproducible cycle on a consistent, read-only view of the current Workspace."""

from collections import Counter
import logging
from pathlib import Path
import zlib

from core.drive.io_json import load_json, write_json
from core.documents import ocr_recovery_policy
from core.events.extraction.parsers import explicit_punches
from core.pipeline.fingerprints import code_digest, fingerprint
from core.pipeline.progress import progress_operation
from core.workspace.analyze_documents import snapshot
from core.workspace.attendance_medium import archive_index
from core.workspace.global_parser_replay import revision
from core.workspace.review_cycle.readings import describe, observations, reading
from core.workspace.review_cycle.sampling import select
from core.workspace.review_cycle.scope import inventory
from core.workspace.review_cycle import shadow
from core.workspace.review_cycle.validation import score
from core.workspace import (
    analysis_region_links,
    attendance_medium,
    canonical_page_state,
    page_state_evidence,
)
from core.semantic import delivery_gaps, page_state

logger = logging.getLogger(__name__)
SCHEMA = "nursind.review_cycle.v1"


def _previous(path, workspace):
    if not path:
        return {"pages": []}
    report = load_json(str(path))
    seal = report.pop("digest")
    if report["schema"] != SCHEMA or report["workspace"] != workspace or fingerprint(report) != seal:
        raise ValueError("invalid_predecessor")
    return report


def _summary(counts, pages, transitions):
    aliases = [a for p in pages for a in p["aliases"]]
    sample = [p for p in pages if p["sample"]]
    blocks = {}
    for lot, count in counts.items():
        block = blocks.setdefault(lot.split("/")[0], Counter())
        block["total"] += count
        block["review"] += sum(a["lot"] == lot for a in aliases)
    return dict(
        blocks=blocks,
        references=len(aliases),
        physical=len(pages),
        pdfs=len({p["sha"] for p in pages}),
        documents=len({a["document"] for a in aliases}),
        protected_refs=sum(a["protected"] for a in aliases),
        eligible=sum(p["eligible"] for p in pages),
        reasons=Counter(a["reason"] for a in aliases),
        delivery=Counter(k for a in aliases for k in a["delivery"]),
        diagnostic=Counter(k for a in aliases for k in a["diagnostic"]),
        selected_not_open=sum(len(a["selected_not_open"]) for a in aliases),
        previous_ref_states=transitions,
        held=Counter(p["hold"] for p in pages if p["hold"]),
        readings=Counter(p["source"] for p in pages if "observations" in p),
        medium_hold=Counter(p["medium_hold"] for p in pages if "medium_hold" in p),
        sampled=len(sample),
        sampled_documents=len({a["document"] for p in sample for a in p["aliases"]}),
        sampled_layouts=sum("observations" in p for p in sample),
        unseen=sum(not p["seen"] for p in pages),
        failed=sum(p["hold"] == "error" for p in pages),
    )


def _rules():
    modules = (
        analysis_region_links,
        attendance_medium,
        ocr_recovery_policy,
        explicit_punches,
        canonical_page_state,
        page_state_evidence,
        delivery_gaps,
        page_state,
    )
    return code_digest([*Path(__file__).parent.glob("*.py"), *(m.__file__ for m in modules)])


def run(workspace, output, *, medium=None, previous=None, quota=2, replay=False, labels=None):
    if output.suffix != ".json" or output.exists() or output.is_symlink() or quota < 1:
        raise ValueError("new_json_report_and_positive_quota_required")
    if (replay and not previous) or (labels and not replay):
        raise ValueError("previous_sample_required")
    identity = fingerprint(str(workspace.resolve()))
    mode = "replay" if replay else "sample"
    with progress_operation(f"Review | {mode} Effective", interval=10) as progress:
        rules = _rules()
        progress.set_activity("verifica ciclo precedente e manifest OCR")
        last = _previous(previous, identity)
        prior = last["pages"]
        frozen = {(p["sha"], p["page"]): p for p in prior}
        reused = 0
        archive = archive_index(medium) if medium else None
        if not archive and any(p.get("receipt") or p["hold"] == "reserved" for p in prior):
            raise ValueError("previous_medium_archive_required")
        progress.phase("Review | lettura inventario Effective")
        with snapshot(workspace) as db:
            rev = revision(db)
            if rev < last.get("revision", 0):
                raise ValueError("workspace_older_than_snapshot")
            progress.set_activity("lettura SQLite delle proiezioni Effective e degli alias")
            counts, pages, transitions = inventory(db, prior)
            progress.phase(f"Review | rev {rev} | verifica letture salvate", total=len(pages))
            failed = skipped = 0
            for i, page in enumerate(pages):
                progress.set_activity(
                    f"PDF {page['sha'][:10]} | lettura SQLite e OCR salvato | "
                    f"saltate={skipped} errori={failed} residue={len(pages) - i}"
                )
                try:
                    data = reading(db, page, archive)
                    if data:
                        page["observations"] = observations(data[0])
                        describe(page)
                        if replay:
                            old = frozen.get((page["sha"], page["page"]), {})
                            if page["input"] != old.get("input"):
                                page["deferred"] = "new_or_changed"
                            elif len(page["aliases"]) > 1:
                                page["deferred"] = "multiple_aliases"
                            elif last.get("rules") == rules and "shadow" in old:
                                page["shadow"] = old["shadow"]
                                reused += 1
                            else:
                                page["shadow"] = shadow.compare(*data, row=page["_row"])
                    else:
                        skipped += 1
                except (KeyError, ValueError, OSError, TypeError, IndexError, zlib.error) as exc:
                    page.update(hold="error", eligible=False, error=type(exc).__name__)
                    failed += 1
                    if failed == 1:
                        logger.warning("Review | lettura non verificabile | dettagli nel report")
                del page["_refs"]
                del page["_row"]
                if page["hold"]:
                    page["eligible"] = False
                    describe(page)
                progress.advance()
            progress.set_activity("")
            logger.info(
                "%s | riusate=%d saltate=%d errori=%d",
                progress.message(),
                len(pages) - failed - skipped,
                skipped,
                failed,
            )
        progress.phase("Review | campione per documento e confronto")
        priorities = select(pages, prior, 0 if replay else quota)
        summary = _summary(counts, pages, transitions)
        if previous:
            summary["entered_review_refs"] = summary["references"] - transitions["REVIEW_REQUIRED"]
        summary["deferred"] = Counter(p["deferred"] for p in pages if "deferred" in p)
        if replay:
            summary["shadow"] = shadow.metrics(pages)
            summary["reused_comparisons"] = reused
            if labels:
                progress.phase("Review | riscontro visivo delle celle")
                summary["validation"] = score(pages, load_json(str(labels)))
        if _rules() != rules:
            raise ValueError("review_rules_changed")
        result = dict(
            schema=SCHEMA,
            workspace=identity,
            revision=rev,
            quota=quota,
            mode=mode,
            rules=rules,
            predecessor=fingerprint(prior) if previous else None,
            status="partial" if failed else "success",
            publication=False,
            summary=summary,
            lot_residuals=priorities,
            pages=pages,
        )
        progress.phase("Review | pubblicazione report locale", total=1)
        result["digest"] = fingerprint(result)
        write_json(str(output), result)
        progress.advance()
        progress.finish(status=result["status"], details=outcome(result, output))
    return result


def outcome(report, path):
    s = report["summary"]
    activity = f"campione={s['sampled']} documenti={s['sampled_documents']}"
    if "shadow" in s:
        groups = list(s["shadow"].values())
        activity = (
            f"confrontate={sum(g['pages'] for g in groups)} "
            f"riusate={s['reused_comparisons']} "
            f"riscontri={sum(g['agreements'] for g in groups)}"
        )
    return (
        f"{report['status']} rev={report['revision']} riferimenti={s['references']} "
        f"fisiche={s['physical']} {activity} "
        f"errori={s['failed']} report={path}"
    )
