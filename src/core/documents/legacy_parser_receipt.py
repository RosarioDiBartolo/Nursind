"""Adopt a historical OCR artifact only when a sealed parser receipt proves its content."""

from pathlib import Path

from core.drive.io_json import load_json
from core.drive.text_extraction_csv import load_text_extraction_rows
from core.events.extraction.source_context import normalize_source_doc_json, resolve_source_context
from core.pipeline.fingerprints import fingerprint


def legacy_parser_validator(root):
    """Return a lazy validator scoped to one lot and its sealed Parsed generation.

    This is not a substitute for the current Collect SHA or the structural
    completeness checks. It is an independent proof of the exact JSON value
    and parser source context when an older Extract DAG journal is unavailable.
    """
    root = Path(root)
    directory = root / 'documents'
    evidence = None

    def verify(relative, payload):
        nonlocal evidence
        if evidence is None:
            evidence = ({}, {})
            try:
                from core.semantic.source import _source_record
                info = load_json(str(root / 'parsed/run_manifest.json'))
                # No fallback to unsealed events/run_manifest.json.
                record = _source_record(root, info)
                if record and record.get('manifest_text'):
                    import json
                    prior = json.loads(record['manifest_text'])
                    if prior.get('status') in ('complete', 'incomplete'):
                        hashes = {k: v for k, v in prior.get('document_fingerprints', {}).items()
                                  if k in info.get('document_hashes', {})}
                        evidence = (hashes,
                                    load_text_extraction_rows(directory, hydrate_text=False))
            except (OSError, KeyError, TypeError, ValueError):
                pass
        hashes, rows = evidence
        row = rows.get(payload.get('source', {}).get('file_id'))
        if not row or Path(row['doc_json']) != Path(relative):
            return False
        key = normalize_source_doc_json(doc_json=str(relative), input_dir=str(directory))
        expected = hashes.get(key)
        if not expected:
            return False
        context = resolve_source_context(row, payload, input_dir=str(directory))
        if fingerprint([context, payload]) == expected:
            return True
        # Before S4 the exact source context did not include employee_id.
        # The current source's employee_id is checked separately by Extract.
        context.pop('source_employee_id', None)
        return fingerprint([context, payload]) == expected

    return verify
