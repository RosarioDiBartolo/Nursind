"""Operator-controlled workspace import with explicit page/revision authorization."""
from collections import Counter
import csv
from pathlib import Path

from core.drive.io_json import load_json, write_json
from core.integration.review import SCHEMA, select_lots
from core.integration.service import submit
from core.integration.contract import CONTRACT
from core.integration.reporting import write_report
from core.pipeline.fingerprints import fingerprint
from core.pipeline.task_store import run_lease


def _inside(root, name):
    relative = Path(name)
    if relative.is_absolute() or relative.drive or ".." in relative.parts:
        raise ValueError("Invalid workspace-relative path")
    path = (root / relative).resolve()
    if not path.is_relative_to(root):
        raise ValueError("Workspace path escapes root")
    return path


def submit_workspace(review, *, lot=None, ingest, strict=False, origin="ai_integration", report_dir=None):
    """Batch across lots; strict is atomic per lot, not across the whole run."""
    review = Path(review).resolve()
    folder = Path(report_dir).resolve() if report_dir else review / "ingest-reports" / ("ingest" if ingest else "validate")
    if any(part.casefold() == "artifacts" for part in folder.parts):
        raise ValueError("Reports must be outside artifacts")
    with run_lease(review.parent / ("." + review.name + ".lock")):
        manifest = load_json(str(review / "manifest.json"))
        if manifest.get("schema") != SCHEMA:
            raise ValueError("Unsupported review manifest")
        run = Path(manifest["run"]).resolve()
        entries = {}
        for entry in manifest["lots"]:
            name = entry["lot"]
            if name in entries:
                raise ValueError("Duplicate workspace lot")
            entries[name] = entry
        if lot is not None and lot not in entries:
            raise ValueError("Lot not in workspace")
        plans = []
        for name, entry in sorted(entries.items()):
            if lot is not None and name != lot:
                continue
            root = select_lots(run, name)[name]
            if root != Path(entry["artifacts"]).resolve():
                raise ValueError("Workspace artifacts path mismatch")
            path = _inside(review, entry["csv"])
            if not path.is_file():
                raise ValueError(f"Missing integration CSV: {name}")
            authorized = set()
            for page in manifest["pages"]:
                if page["lot"] == name:
                    if page["csv"] != entry["csv"]:
                        raise ValueError("Workspace page CSV mismatch")
                    authorized.add((page["page_ref"], page["revision"]))
            output = folder / fingerprint(name)
            if output.resolve().is_relative_to(root):
                raise ValueError("Reports must be outside artifacts")
            contract = entry.get("integration_contract")
            if contract not in (None, CONTRACT):
                raise ValueError("Unsupported integration contract")
            plans.append((name, root, path, authorized, output, contract == CONTRACT))
        protected = {review / "manifest.json", review / "AGENTS.md"}
        for entry in entries.values():
            protected.add(_inside(review, entry["csv"]))
        for page in manifest["pages"]:
            protected.update(_inside(review, page[k]) for k in ("pdf", "context"))
        for _, _, _, _, output, _ in plans:
            for name in ("accepted.csv", "rejected.csv", "skipped.csv", "report.json"):
                if (output / name).resolve() in protected:
                    raise ValueError("Report would overwrite workspace input")
        if (folder / "report.json").resolve() in protected:
            raise ValueError("Report would overwrite workspace input")
        folder.mkdir(parents=True, exist_ok=True)
        results, errors = [], []
        counts = Counter()
        for name, root, path, authorized, output, anchored in plans:
            try:
                output.mkdir(parents=True, exist_ok=True)
                result = submit(root, path, ingest=ingest, strict=strict, origin=origin, authorized=authorized,
                                anchored_contract=anchored)
            except (ValueError, KeyError, OSError, RuntimeError, csv.Error) as exc:
                errors.append({"lot": name, "phase": "submit", "error": str(exc)})
                continue
            counts.update(result["counts"])
            results.append({"lot": name, "report_dir": str(output), **{k: result[k] for k in
                ("total", "accepted", "rejected", "persisted", "blocked", "counts")}})
            try:
                write_report(output, result)
            except (ValueError, OSError, RuntimeError, csv.Error) as exc:
                errors.append({"lot": name, "phase": "report", "error": str(exc), "persisted": result["persisted"]})
        summary = {"lots": results, "errors": errors, "counts": dict(counts),
                   "blocked": any(r["blocked"] for r in results), "strict_scope": "lot",
                   "report_dir": str(folder), "action": "ingest" if ingest else "validate"}
        summary.update({k: sum(r[k] for r in results) for k in ("total", "accepted", "rejected", "persisted")})
        write_json(str(folder / "report.json"), summary)
        return summary
