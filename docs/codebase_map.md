# Codebase Map

| Responsibility | Primary location | Main test |
|---|---|---|
| Configuration and canonical paths | `src/core/config.py`, `src/core/paths.py` | `tests/test_config_paths.py` |
| Pipeline step runner | `src/core/pipeline/` | `tests/test_pipeline_runner.py`, `tests/test_scripts.py` |
| Direct entry points | `src/scripts/` | `tests/test_scripts.py` |
| Drive scan | `src/core/drive/scan/` | `tests/test_scan_service.py`, `tests/test_scan_runtime.py` |
| Indexes, ZIPs, downloads | `src/core/drive/` | `tests/test_extract_documents_zip_support.py` |
| Document extraction | `src/core/documents/` | `tests/test_extract_documents_zip_support.py` |
| Persistent task journal and DAG | `src/core/pipeline/task_store.py`, `task_graph.py` | `tests/test_task_graph.py` |
| Disk acquisition and adaptive page tasks | `src/core/documents/acquisition.py`, `task_runtime.py`, `task_workers.py` | `tests/test_document_tasks.py`, `tests/test_document_acquisition.py` |
| Local OCR and mixed PDF extraction | `src/core/documents/ocr.py`, `src/core/documents/page_extraction.py` | `tests/test_document_ocr.py` |
| Event parsing | `src/core/events/extraction/` | parser and traceability tests |
| Midnight cleanup | `src/core/events/filtering/` | `tests/test_shift_pipeline.py` |
| Pairing | `src/core/shifts/pairing/` | `tests/test_shift_pipeline.py` |
| Enrichment | `src/core/shifts/enrichment/` | `tests/test_shift_pipeline.py` |
| Summary | `src/core/shifts/summary/` | `tests/test_shift_pipeline.py` |
| Optional tools | `src/core/tools/`, `src/scripts/tools/` | `tests/test_optional_tools.py` |
| Post-filter deviation PDF/CSV export | `src/core/tools/deviation_export/` | `tests/test_deviation_export.py` |

Scripts own argument parsing, configuration loading, logging, and orchestration.
Core modules own transformations, I/O, validation, and reports.

| Semantic stage selection and CLI | `src/core/pipeline/runner.py`, `src/scripts/run_pipeline.py` | `tests/test_pipeline_runner.py` |
| Semantic generation-aware supervision | `src/core/semantic/supervision.py` | `tests/test_semantic_pipeline.py`, `tests/test_pipeline_supervisor.py` |
| Shared Inspector annotation API | `src/core/tools/inspector_annotations.py`, `tools/page-inspector/src/inspector-annotations.js` | `tests/test_inspector_annotations.py`, `tools/page-inspector/test/annotations.test.js` |
| Synthetic regression fixture (independent of visuals) | `src/core/tools/synthetic_run/` | `tests/test_config_paths.py` |
