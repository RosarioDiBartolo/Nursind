"""Provenance shared by extraction, checkpoint identity and the inspector."""
from datetime import date, datetime, timezone
from pathlib import Path
from uuid import uuid4

from core.pipeline.fingerprints import code_digest, fingerprint, file_digest

PARSER_VERSION = "1.1.21"
MANIFEST_NAME = "run_manifest.json"
_ENGINE_IDS = ("explicit_punches", "column_punches", "movement_list")


def current_parser():
    root = Path(__file__).resolve().parents[2]
    # Composition and delivery changes do not affect structural parsing.
    code = code_digest([*Path(__file__).parent.rglob("*.py"),
                        *(root / 'semantic' / name for name in
                          ('convert.py', 'direct_parse.py', 'parsing.py', 'models.py', 'page_state.py',
                           'ocr_gaps.py')),
                        root / 'integration/catalog.py', root / 'parsing.py',
                        root / 'tools/clipped_day_lane_salvage.py',
                        root / 'tools/approved_clipped_day_lane_replay.py',
                        root / 'tools/approved_regional_evidence_bridge.py',
                        root / 'tools/approved_visual_literal_replay.py'])
    engines = {name: {"source_fingerprint": file_digest(
        Path(__file__).parent / "parsers" / (name + ".py"))} for name in _ENGINE_IDS}
    return {"parser_version": PARSER_VERSION, "code_fingerprint": code,
            "calendar_year": date.today().year, "engines": engines}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def new_run(config):
    parser = current_parser()
    return {"schema": "nursind.extract_events.run.v1", **parser,
            "parser_fingerprint": fingerprint([parser, config]),
            "config": config, "run_id": uuid4().hex,
            "started_at": utc_now(), "status": "running"}


def parser_run_descriptor(run):
    return {key: run[key] for key in ("run_id", "parser_version", "code_fingerprint",
            "calendar_year", "parser_fingerprint", "config", "engines", "status") if key in run}


def page_parser_run(manifest, page_ref):
    if not manifest:
        return None
    origin = manifest.get("page_parser_runs", {}).get(page_ref)
    if origin is not None:
        return manifest.get("retained_parser_runs", {}).get(origin)
    return parser_run_descriptor(manifest)


def version_status(manifest, current, *, has_output):
    if not manifest:
        return "legacy" if has_output else "not_processed"
    if (manifest.get("code_fingerprint") != current["code_fingerprint"]
            or manifest.get("parser_version") != current["parser_version"]
            or manifest.get("calendar_year") != current["calendar_year"]):
        return "obsolete"
    if manifest.get("mixed_parser_versions"):
        return "mixed"
    return "current" if manifest.get("status") == "complete" else "incomplete"


def parser_config(max_unmatched_examples_per_file):
    return {"max_unmatched_examples_per_file": int(max_unmatched_examples_per_file)}


def document_fingerprint(row, payload, input_dir):
    # The source context is the actual parser input. Recovery callers may
    # supply unrelated non-JSON objects (e.g. pathlib.Path) in their rows.
    from .source_context import resolve_source_context
    return fingerprint([resolve_source_context(row, payload or {}, input_dir=input_dir), payload])
