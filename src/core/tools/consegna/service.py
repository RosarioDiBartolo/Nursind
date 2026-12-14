"""Build a block delivery in a staging directory before publishing it."""

import logging
from datetime import timedelta
from time import monotonic
from pathlib import Path
from tempfile import TemporaryDirectory
from shutil import copyfile

from core.integration.delivery import delivery_inputs
from core.events.extraction.writers import write_rows_csv
from core.tools.recupero_lacune.counts import recount
from core.tools.consegna.reports import finish_reports
from .coverage import inventory
from .lacune import critical_selection
from .plan import discover, prerequisites


logger = logging.getLogger(__name__)


def build(block: Path, target: Path, workers: int, *, semantic=False):
    if target.exists():
        raise FileExistsError(
            f"Destinazione gia presente: {target}. Specificare --destinazione con un percorso libero."
        )
    if target == block or block not in target.parents or target.parent != block:
        raise ValueError(
            "La destinazione deve essere una nuova cartella direttamente sotto il blocco."
        )
    started = monotonic()
    logger.info("%s | Verifica gruppi e artefatti", block.name)
    groups = discover(block)
    issues = prerequisites(groups, semantic=semantic)
    if issues:
        raise ValueError("Completare la pipeline ordinaria fino a filter_midnight:\n" + "\n".join(issues))
    with TemporaryDirectory(prefix=".consegna-", dir=block) as tmp:
        staging = Path(tmp) / "consegna"
        for index, scope in enumerate(groups, 1):
            group_started = monotonic()
            logger.info("Gruppo %d/%d | %s | Inventario di %d lotti", index, len(groups), scope.name, len(scope.roots))
            group = scope.name
            folder = staging / group
            folder.mkdir(parents=True)
            with TemporaryDirectory(dir=tmp) as scratch:
                cache = Path(scratch)
                sources = None
                if semantic:
                    from core.semantic.delivery import delivery_sources
                    from core.drive.io_json import write_json, load_json
                    sources = {root:delivery_sources(root) for root in scope.roots}
                    extra, additions = None, None
                    write_json(str(folder/"integrazioni.json"), [
                        {"lot":str(root), **load_json(str(paths["effective"]/"merge_report.json"))}
                        for root, paths in sources.items()])
                else:
                    extra, additions = delivery_inputs(scope.roots, folder, cache)
                files, links = inventory(group, scope.roots, folder, additions, semantic_sources=sources)
                write_rows_csv(rows=[], columns=scope.columns, out_csv=folder / "conteggi.csv")
                recount(block / group, folder, scope.roots, cache, extra, workers, from_sources=True,
                        event_paths=[paths["filtered"]/"events.cleaned.csv" for paths in sources.values()] if sources else None)
                if scope.rule == "in_attesa":
                    (folder / "conteggi.csv").unlink()
                else:
                    for ext in ("csv", "xlsx"):
                        copyfile(cache / f"conteggi.{ext}", folder / f"conteggi.{ext}")
                critical = critical_selection(scope, sources) if semantic else None
                total = finish_reports(scope, folder, files, links, cache, critical=critical)
            result = "criterio in attesa" if total is None else f"{total} turni"
            logger.info("Gruppo %d/%d | %s | %d file, %s | durata %s", index, len(groups),
                        group, len(files), result, timedelta(seconds=round(monotonic() - group_started)))
        staging.rename(target)
    logger.info("Consegna pubblicata in %s | durata totale %s", target, timedelta(seconds=round(monotonic() - started)))
