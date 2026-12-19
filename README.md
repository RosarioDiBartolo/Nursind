# Healthcare Shift Processing Pipeline

This repository is a set of directly runnable Python scripts backed by shared
implementation modules. The source checkout also provides an installable backend entry point, `nursind serve`; existing pipeline scripts remain the canonical operator commands.

## Synthetic portfolio demo

For an offline PDF-to-CSV/Excel demonstration with fixed expectations, an
unmatched-punch case, verification commands and presentation materials, see
[`portfolio/README.md`](portfolio/README.md). This demo uses no operational data
or Drive credentials and is separate from NursindPayroll.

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

The canonical scripts accept `--run` and optional `--lot`; each lot contains
its own `pipeline.json`. Relative output paths are resolved from that config
file's directory. Explicit `--config` is reserved for legacy tooling.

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

### Regola fondamentale di Effective

Una timbratura valida può giustificare più segnalazioni dello stesso evento.
Il merge conserva le lacune originali e distingue la risoluzione diretta
(`RESOLVED`) dalla copertura indiretta documentata (`COVERED`). Entrambe
escono dalle lacune aperte. La validità della timbratura per l'abbinamento
rimane indipendente dalla completezza della pagina.

Leggere il [contratto di riconciliazione dei gap](docs/riconciliazione_gap.md)
prima di modificare merge, diagnostica, revisione o consegne.

Run from the repository root with the Python interpreter:

```powershell
$run = "runs/Blocco 2-input"
python src/scripts/run_pipeline.py --run $run --through parse_documents
python src/scripts/review.py generate --run $run
# Convert returned text/notebook readings to observations.v2 JSON next to each ZIP; see docs/agent_observations.md.
python src/scripts/review.py collect --run $run --validate-only
python src/scripts/review.py collect --run $run
python src/scripts/run_pipeline.py --run $run --from merge_integrations --through summarize_shifts
python src/scripts/crea_consegna.py --run $run --destinazione Consegna-v2
```

Use `--lot LATINA CALTANISSETTA` to select specific lots, or omit it
to process all discovered lots. The runner accepts `--dry-run` and
step ranges. The review remains a separate operator-controlled stage.
See [Pipeline Commands](PIPELINE_COMMANDS.md) for all commands.

`pipeline.base_output_dir` for canonical lot scripts must point to the
lot's `artifacts/` directory. The current parsed publication still reads the
internal legacy event files: do not delete `events/` yet. Accepted history,
review revisions and semantic generations must be preserved.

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

Use `python src/scripts/review.py` (see the [integration CLI guide](docs/integration.md)) to export parser gaps, validate agent
submissions and include accepted events in a delivery with separate coverage metrics.

Optional utilities live under `src/scripts/tools/`.

For monthly PDF reports comparing complete post-filter shifts with explicit
theoretical schedules, see [shift deviation export](docs/deviation_export.md).

## Parser guide

See the [offline parser catalogue](docs/parsers/README.md) for annotated test
documents, extracted events and links to the rules used by each parser.

For reproducible isolated OCR/parser experiments across existing runs, see
[`benchmark.py`](docs/benchmark.md). Frozen datasets and experiment outputs
are local and excluded from Git.

## Tests

```powershell
.\.venv\Scripts\python.exe -m pytest
```

The suite is intentionally small and behavior-focused. It runs offline and
protects configuration, canonical paths, parser fixtures, Drive/index edge
cases, traceability, and the filesystem shift pipeline.

Scanned PDFs use RapidOCR PP-OCRv5 Mobile when OCR is enabled (CPU by default,
optional CUDA, configurable Tesseract fallback). Native text remains preferred.
Setup, configuration, and retry instructions are in
[the local OCR guide](docs/ingestion.md#local-ocr-for-scanned-pages).

Document extraction uses a persistent local task graph with disk snapshots and
adaptive page ranges for long PDFs. See [task execution](docs/task_execution.md)
for worker settings, checkpoint recovery and compatibility limits.

## Semantic Pipeline

[Functional page states and the RapidOCR migration](docs/functional_page_state.md)
define canonical Review admission and the incremental extraction command.

See [Semantic Pipeline v2](docs/semantic_pipeline_v2.md) for non-destructive
migration, Parse Documents, Generate Review, Merge Integrations, effective
filtering, Explorer and delivery commands. V2 is the operational path. The historical supervisor entry points are removed; existing V2 generations can be adopted without reparsing, then checked for legacy artifact retirement.

## Explorer and backend

Explorer (`/runs`) is the sole operational frontend. It lives in the separate private NursindExplorer repository, pinned as a Git submodule at `tools/page-inspector`. Initialize it with `git submodule update --init --recursive` when you need the frontend. The backend runs independently. See [backend deployment](docs/backend_deploy.md) and [Explorer usage](docs/explorer_usage.md).
