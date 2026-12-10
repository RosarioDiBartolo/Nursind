# Healthcare Shift Processing Pipeline

This repository is a set of directly runnable Python scripts backed by shared
implementation modules. It is not a distributable Python package.

## Synthetic portfolio demo

For an offline PDF-to-CSV/Excel demonstration with fixed expectations and an
unmatched-punch case, use [`src/scripts/portfolio_demo.py`](src/scripts/portfolio_demo.py).
The synthetic fixture and verifier are shared with regression tests; rendering
is optional and requires `requirements-demo.txt`. No operational data or Drive
credentials are used.

```powershell
python src/scripts/portfolio_demo.py prepare
python src/scripts/run_pipeline.py --config output/portfolio-demo/demo-config.json --from extract_documents
python src/scripts/portfolio_demo.py verify
```

## Setup

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
```

Google credentials are read from `.env` or the environment:

```text
GOOGLE_CLIENT_ID=...
GOOGLE_CLIENT_SECRET=...
GOOGLE_TOKEN_PATH=token.json
```

## Configuration

The complete configuration contract is [`pipeline.schema.json`](pipeline.schema.json).
Copy [`pipeline.example.json`](pipeline.example.json) to `pipeline.json` for a
complete starting point. See [`docs/pipeline_configuration.md`](docs/pipeline_configuration.md)
for requirements and path behavior.

Without `--config`, scripts load the root local `pipeline.json` (created from the example).
An explicit relative config path is resolved from the current working directory.
Relative output paths are resolved from the selected config file's directory.

```json
{
  "pipeline": {
    "base_output_dir": "artifacts"
  },
  "drive": {
    "root_id": "..."
  },
  "steps": {
    "scan": {"workers": 8},
    "pair_events": {"max_gap_hours": 16},
    "enrich_shifts": {"min_hours": 6, "include_holidays": true},
    "summarize_shifts": {
      "format": "csv"
    }
  }
}
```

`pipeline` is optional. `pipeline.name` is only a display label for logs/reports;
it never changes output paths. Without a label, a configured Drive folder name
or the configuration directory's name is used. Loading configuration requires
no Drive access.

## Pipeline

Run these commands from the repository root:

```powershell
.\.venv\Scripts\python.exe src\scripts\scan.py
.\.venv\Scripts\python.exe src\scripts\extract_documents.py
.\.venv\Scripts\python.exe src\scripts\extract_events.py
.\.venv\Scripts\python.exe src\scripts\filter_midnight.py
.\.venv\Scripts\python.exe src\scripts\pair_events.py
.\.venv\Scripts\python.exe src\scripts\enrich_shifts.py
.\.venv\Scripts\python.exe src\scripts\summarize_shifts.py
```

Or run a selected subset in canonical order:

```powershell
.\.venv\Scripts\python.exe src\scripts\run_pipeline.py --from extract_events --through summarize_shifts
.\.venv\Scripts\python.exe src\scripts\run_pipeline.py scan pairing summary
```

Each script accepts `--config <path>` and `--verbose`.

`pipeline.base_output_dir` is the exact output directory; no name is appended.
With `"base_output_dir": "artifacts"`, a run is self-contained:

```text
my-run/
  pipeline.json
  artifacts/
    scan/
    documents/
    events/
    shifts/
    enrichment/
    aggregation/
      turni_employee_summary.csv
      turni_employee_summary.xlsx
```

The default when omitted remains `output`, next to the config file. Absolute
directories are used directly; `"."` writes stage directories next to the config.
For existing runs, point `base_output_dir` directly at their existing artifact
root. Root `output/` and `artifacts/` folders are ignored by Git; other custom
output folders inside the repository need their own Git ignore rule.

Existing artifact names and CSV/JSON schemas are documented in
[`docs/schemas.md`](docs/schemas.md).

## Architecture

For a read-only, content-based inventory of a Drive folder, run
`src/scripts/map_drive.py`. It reuses document extraction and event parsers,
identifies employees per page, and writes isolated mapping artifacts without
organizing Drive files. See [folder mapping](docs/folder_mapping.md).

```text
src/
  scripts/       Direct entry points; configuration and orchestration only
  core/
    drive/       Google Drive, indexes, archives, and filesystem helpers
    documents/   PDF download, extraction, and canonical document artifacts
    events/      Event parsing and midnight cleanup
    shifts/      Pairing, enrichment, and aggregation
    tools/       Optional audits and exports
```

Business logic belongs in `src/core`. Scripts must remain thin.

Use `python src/scripts/integration.py` (see the [integration CLI guide](docs/integration.md)) to export parser gaps, validate agent
submissions and include accepted events in a delivery with separate coverage metrics.

Optional utilities live under `src/scripts/tools/`.

For monthly PDF reports comparing complete post-filter shifts with explicit
theoretical schedules, see [shift deviation export](docs/deviation_export.md).

## Parser guide

See the [offline parser catalogue](docs/parsers/README.md) for annotated test
documents, extracted events and links to the rules used by each parser.

## Tests

```powershell
.\.venv\Scripts\python.exe -m pytest
```

The suite is intentionally small and behavior-focused. It runs offline and
protects configuration, canonical paths, parser fixtures, Drive/index edge
cases, traceability, and the filesystem shift pipeline.

Scanned PDFs can use an optional CPU-only Tesseract fallback, selected per page.
Setup, configuration, and retry instructions are in
[the local OCR guide](docs/ingestion.md#local-ocr-for-scanned-pages).

Document extraction uses a persistent local task graph with disk snapshots and
adaptive page ranges for long PDFs. See [task execution](docs/task_execution.md)
for worker settings, checkpoint recovery and compatibility limits.

## Semantic Pipeline v2 (opt-in until operational parity is verified)

See [Semantic Pipeline v2](docs/semantic_pipeline_v2.md) for non-destructive
migration, Parse Documents, Generate Review, Merge Integrations, effective
filtering, Inspector and delivery commands. One CLI supports both modes:

```powershell
python src/scripts/run_pipeline.py --semantic-v2 --from merge_integrations --through summarize_shifts
```

The default remains V1 until release parity is demonstrated. The historical
`run_semantic_pipeline.py` command forwards to the same CLI in V2 mode.
