"""Extraction fingerprints and conservative validation of previously included PDFs."""

from dataclasses import asdict
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
import shutil

from core.drive.io_json import load_json
from core.drive.fs_utils import atomic_output
from core.drive.text_extraction_csv import TEXT_EXTRACTION_DOC_SCHEMA_VERSION, resolve_doc_json_path
from core.pipeline.fingerprints import code_digest, file_digest, fingerprint
from core.pipeline.task_store import published_artifact_valid


PAGE_CHECKPOINT_CONTRACT = "page_record_v1"


def extraction_signature(options):
    root = Path(__file__).resolve().parents[1]
    modules = [root / "documents" / name for name in (
        "ocr.py", "rapid_ocr.py", "ocr_profile.py", "native_recovery.py", "ocr_options.py", "page_extraction.py", "page_results.py",
        "quality.py", "task_workers.py", "workers.py", "ocr_regions.py", "movement_cells.py",
        "ocr_image.py", "ocr_structure.py", "ocr_table.py",
    )] + [root / "pdf.py", root / "parsing.py"]
    packages = {}
    for name in ("pdfplumber", "pdfminer.six", "pypdfium2", "Pillow", "opencv-python-headless", "opencv-python", "numpy", "PyMuPDF", "rapidocr", "onnxruntime", "onnxruntime-gpu"):
        try:
            packages[name] = version(name)
        except PackageNotFoundError:
            packages[name] = "missing"
    ocr_runtime = {}
    if options.ocr.enabled and options.ocr.engine == 'rapidocr':
        import importlib.util
        spec = importlib.util.find_spec('rapidocr')
        if spec and spec.origin:
            models = Path(spec.origin).parent / 'models'
            for name in ('ch_PP-OCRv5_det_mobile.onnx','latin_PP-OCRv5_rec_mobile.onnx'):
                model = models / name
                ocr_runtime[name] = file_digest(model) if model.is_file() else 'not_cached'
    if options.ocr.enabled and (options.ocr.engine == "tesseract" or options.ocr.fallback):
        import os
        from core.documents.ocr import check_tesseract
        try:
            executable = Path(check_tesseract(options.ocr))
        except RuntimeError:
            # Provenance discovery is not an OCR preflight.
            executable = Path('missing-tesseract')
        if executable.is_file():
            ocr_runtime["executable"] = file_digest(executable)
        data = Path(os.environ.get("TESSDATA_PREFIX") or executable.parent / "tessdata")
        for language in options.ocr.language.split("+"):
            trained = data / f"{language}.traineddata"
            if trained.is_file():
                ocr_runtime[language] = file_digest(trained)
    return fingerprint({"code": code_digest(modules), "packages": packages,
                        "ocr_runtime": ocr_runtime,
                        "ocr": asdict(options.ocr), "score": options.min_normal_score,
                        "delta": options.min_score_delta})


def document_signature(doc):
    return fingerprint({key: value for key, value in doc.items()
                        if key not in {"existing_doc_json", "_force", "_indexed", "_reprocess_pages", "_resume_refresh"}})


def compatible_document(out, relative, doc, *, source_sha256=None, source_revision=None, indexed=False, allow_relocated=False,
                        verify_legacy=None):
    """Reuse the artifact contract, not the OCR implementation fingerprint.

    Pre-journal indexed documents have no verifiable source digest; retain their
    historical source binding without claiming a verified revision.
    """
    artifact = resolve_doc_json_path(out, relative)
    if artifact is None:
        return None
    try:
        payload = load_json(str(artifact))
        metadata = payload["extraction"]
        source = payload["source"]
        pages = payload["layout"]["pages"]
        if (payload["schema_version"] != TEXT_EXTRACTION_DOC_SCHEMA_VERSION
                or metadata.get("page_errors") or metadata.get("completeness") == "partial"
                or any(p.get("error") or (p.get("method") == "blank" and p.get("blank_verified") is False)
                       for p in metadata.get("pages", []))
                or payload["document"]["page_count"] != len(pages) or not pages
                or [p["page_no"] for p in pages] != list(range(1, len(pages) + 1))
                or not isinstance(payload["document"]["full_text"], str)
                or any(not isinstance(p["words"], list) or not isinstance(p["lines"], list) for p in pages)
                or any(source.get(k) != doc.get(k) for k in
                       ("file_id", "employee", "employee_id", "file_name", "drive_path"))):
            return None
        if metadata.get("signature"):
            # Relocation is admissible only when the caller supplied a verified
            # current source SHA, exactly equal to the historical PDF SHA.
            relocated = bool(allow_relocated and source_sha256 and metadata.get("source_sha256") == source_sha256)
            if not published_artifact_valid(Path(out) / ".tasks/tasks.sqlite", Path(out) / relative,
                                            allow_relocated=relocated):
                if not (relocated and indexed and verify_legacy and verify_legacy(relative, payload)):
                    return None
        elif not indexed:
            return None
        if source_sha256 is not None and metadata.get("source_sha256"):
            if metadata["source_sha256"] != source_sha256:
                return None
        elif source_revision is not None and metadata.get("source_revision"):
            if metadata["source_revision"] != source_revision:
                return None
        elif metadata.get("source_sha256") or metadata.get("source_revision") or not indexed:
            return None
        return payload
    except (OSError, KeyError, TypeError, ValueError):
        return None


def reusable_local_rows(rows, source_files, out, signature=None):
    """Preserve complete indexed documents regardless of implementation version."""
    valid = {}
    from core.pipeline.completion import track_progress
    for file_id, row in track_progress(rows.items(), stage="Validate existing local documents", total=len(rows)):
        source = source_files.get(file_id)
        if source is None or not source.local:
            continue
        try:
            doc = {k: getattr(source, k) for k in
                   ("file_id", "employee", "employee_id", "file_name", "drive_path")}
            if compatible_document(out, row["doc_json"], doc,
                                   source_sha256=file_digest(source.drive_path), indexed=True):
                from core.documents.pdf_sources import source_store
                root = Path(out).parent if Path(out).name == "documents" else Path(out)
                if source_store(root).resolve(file_digest(source.drive_path)):
                    valid[file_id] = row
        except (OSError, KeyError, TypeError, ValueError):
            continue
    return valid


def preserve_document(out, relative):
    source = resolve_doc_json_path(out, relative)
    if source is None or not source.is_file():
        return None
    backup = Path(out) / ".backups" / "documents" / file_digest(source) / source.name
    if not backup.is_file() or file_digest(backup) != backup.parent.name:
        with source.open("rb") as stream, atomic_output(backup, "wb") as target:
            shutil.copyfileobj(stream, target)
    return str(backup.relative_to(out))
