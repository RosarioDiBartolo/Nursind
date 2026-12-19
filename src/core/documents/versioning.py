"""Extraction fingerprints and conservative validation of previously included PDFs."""

from dataclasses import asdict
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

from core.drive.io_json import load_json
from core.pipeline.fingerprints import code_digest, file_digest, fingerprint
from core.pipeline.task_store import published_artifact_valid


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
            if options.ocr.engine == 'tesseract':
                raise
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
                        if key not in {"existing_doc_json"}})


def reusable_local_rows(rows, source_files, out, signature):
    valid = {}
    database = Path(out) / ".tasks" / "tasks.sqlite"
    if not database.is_file():
        return valid
    for file_id, row in rows.items():
        source = source_files.get(file_id)
        if source is None or not source.local:
            continue  # Remote revisions must be checked against Drive before reuse.
        try:
            artifact = str(Path(out) / row["doc_json"])
            if not published_artifact_valid(database, artifact):
                continue
            payload = load_json(artifact)
            metadata = payload["extraction"]
            if (metadata.get("signature") == signature
                    and not metadata.get("page_errors")
                    and payload["source"].get("employee") == source.employee
                    and payload["source"].get("employee_id") == source.employee_id
                    and payload["source"].get("file_name") == source.file_name
                    and payload["source"].get("drive_path") == source.drive_path
                    and metadata.get("source_sha256") == file_digest(source.drive_path)):
                valid[file_id] = row
        except (OSError, KeyError, TypeError, ValueError):
            continue
    return valid


def previous_page_directory(doc, out, source_hash):
    """Find the old task namespace only when its document receipt is verified."""
    prior = doc.get('existing_doc_json')
    if not prior:
        return None
    artifact = Path(out) / prior
    root = Path(out) / '.tasks'
    try:
        if not published_artifact_valid(root / 'tasks.sqlite', artifact):
            return None
        metadata = load_json(str(artifact))['extraction']
        if metadata.get('source_sha256') != source_hash or not metadata.get('signature'):
            return None
        folder = root / 'pages' / fingerprint([doc['file_id'], source_hash, metadata['signature'], None])
        return str(folder) if folder.is_dir() else None
    except (OSError, KeyError, ValueError, TypeError):
        return None
