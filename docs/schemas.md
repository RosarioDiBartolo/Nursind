# Schemas (CSV)

## text layout document JSON (`docs/<file-id>.json`)

Top-level sections:
- `schema_version`
- `source`
- `extraction`
- `document`
- `layout`

Produced by: `core.documents`

## extracted text employee CSV (`<employee>.csv`)

Columns:
- `employee`, `employee_id`
- `file_id`, `google_drive_file_id`, `file_link`
- `file_name`, `drive_path`
- `source_kind`, `archive_file_id`, `archive_member_path`
- `source_text_ref`, `doc_json`, `has_text_layer`
- `selected_mode`, `tried_vertical`, `normal_quality`, `vertical_quality`

Produced by: `core.documents`

## events.csv

Columns:
- `event_id`, `event_ts`, `dow`
- `event_kind`, `event_time_hhmm`, `event_raw`
- `parser_id`, `source_origin`
- `source_doc_json`, `source_file_id`, `source_file_name`, `source_employee`
- `source_drive_path`, `source_file_link`
- `source_page_no`, `source_line_id`, `source_line_no`, `source_slot`
- `source_event_ref`

Produced by: `core.events.extraction`

## pages.csv

Columns:
- `page_ref`, `source_doc_json`, `source_file_id`, `source_file_name`, `source_employee`
- `source_drive_path`, `source_file_link`
- `page_no`, `page_kind`, `decision`, `decision_reason`, `parser_id`
- `page_year`, `page_month`, `year_month_source`
- `relevant_for_coverage`
- `rows_considered`, `rows_with_events`, `rows_without_events`
- `events_extracted`, `events_dropped_missing_year_month`
- `coverage_ratio_page`, `header_preview`, `parse_error`

Produced by: `core.events.extraction`

## events.cleaned.csv

Same schema as `events.csv`, but with fake-midnight events removed.

Produced by: `core.events.filtering`

## employee pairs (`*.pairs.csv`)

Columns:
- `year`, `month`, `day`, `dow`, `pair_index`
- `entry_ts`, `exit_ts`, `duration_hhmm`
- `turno`, `entry_raw`, `exit_raw`
- `file_id`, `file_name`, `source_csv`
- `entry_event_ref`, `exit_event_ref` (source anchors when pairing event inputs)
- Optional: `closed_inferred` (only when pairing is run with `--keep-inferred-column`)

Produced by: `core.shifts.pairing`

## enriched employee pairs (`*.enriched.csv`)

Columns:
- `employee`
- `entry_ts`, `exit_ts`, `duration_hours`, `is_long`
- `is_holiday`, `is_afternoon`, `is_night`, `turno_code`, `turno_bucket`, `year`
- `turno`, `file_id`, `file_name`, `source_csv`

Produced by: `core.shifts.enrichment`

## afternoon long export (`<employee>/<employee>.pomeriggi.csv`)

Columns:
- `dipendente`
- `entrata`, `uscita`, `durata turno`
- `Festivo`, `Turno`, `Data`

The same employee folder also contains:
- `<employee>.csv`, copied from the matching `*.pairs.csv` produced by `core.shifts.pairing`
- `<employee>.pdf`, a per-employee report with the title `Report Pomeriggi oltre le 6 ore`, summary metrics, and the filtered table

Produced by: `core.tools.afternoon_export`

## clean shifts export (`clean_shifts/<employee>.xlsx`)

Rows with `turno_bucket` equal to `M` are excluded.

Columns:
- `Data`
- `Giorno`
- `Entrata`
- `Uscita`
- `Durata`
- `Festivo`
- `Turno`

Produced by: `core.tools.clean_shifts_export`

## turni_employee_summary.csv / turni_employee_summary.xlsx

Columns:
- `employee`, `turno`
- One column per discovered enriched year, unless `year_start`/`year_end`
  constrain an explicit range

Produced by: `core.shifts.summary`

## turni_custom_counts.csv / turni_custom_counts.xlsx

Columns:
- `employee`, `turno`
- One column per discovered enriched year, unless `year_start`/`year_end`
  constrain an explicit range

Turno rows:
- `P`: all afternoon shifts
- `N`: all night shifts
- `M`: Saturday morning shifts
- `MF`: holiday or Sunday morning shifts

Produced by: `core.tools.turni_custom_counts`

## Deviation export (`deviation_export/`)

`*.confronti.csv` and `*.scostamenti.csv` contain:
`entry_ts`, `exit_ts`, `code`, `theoretical_entry`, `theoretical_exit`,
`diff_entry_minutes`, `diff_exit_minutes`, `over_threshold`, `entry_event_ref`,
`exit_event_ref`, `file_id`, `file_name`.

`*.esclusi.csv` contains `entry_ts`, `exit_ts`, `reason`, `entry_event_ref`,
`exit_event_ref`. See [deviation export](deviation_export.md) for the comparison
rules, schedule source and PDF outputs.

## missing_timbrature.summary.csv

Columns:
- `employee`, `employee_id`
- `source_files_total`, `coverage_month_range`, `coverage_months_count`
- `missing_coverage_months_count`
- `scan_without_included_files`, `missing_text_layer_files`, `pages_missing_year_month`
- `finding_count`, `coverage_gap_count`

Produced by: `core.tools.missing_report`

## missing_timbrature.findings.csv

Columns:
- `employee`, `employee_id`, `finding_type`, `stage`
- `file_id`, `file_link`, `file_name`, `source_doc_json`
- `page_no`, `year`, `month`, `year_month`
- `detail`, `events_dropped`

Produced by: `core.tools.missing_report`

## missing_timbrature.coverage.csv

Columns:
- `employee`, `employee_id`
- `gap_type`, `stage`
- `year`, `month`, `year_month`
- `detail`

Produced by: `core.tools.missing_report`

## suspicious_pages.csv

Columns:
- `pipeline`, `issue_bucket`, `suspicion_score`, `likely_legitimate_no_events`
- `source_file_link`, `source_drive_path`, `source_file_name`, `source_file_id`
- `source_doc_json`, `page_ref`, `page_no`, `page_year`, `page_month`
- `parser_id`, `decision`, `decision_reason`
- `rows_considered`, `rows_with_events`, `rows_without_events`
- `events_extracted`, `events_dropped_missing_year_month`, `coverage_ratio_page`
- `neighbor_avg_coverage`, `prev_coverage`, `next_coverage`, `zero_run_length`
- `file_pages_total`, `file_avg_coverage`, `file_zero_event_pages`, `file_low_coverage_pages`
- `absence_keyword_hits`, `absence_keywords_found`
- `time_token_count`, `time_line_count`, `event_candidate_line_count`
- `page_text_found`, `header_preview`, `detail`

Produced by: `core.tools.parser_recall`


OCR extraction extensions retain `text_layout_v1`. `selected_mode` also supports
`ocr` and `mixed`; `has_text_layer` describes the original PDF (any native page).
`extraction.pages` records per-page method, native text-layer presence, selection
reason, quality scores and optional OCR confidence; `extraction.ocr_pages` counts
OCR pages. OCR words add `confidence` while keeping existing PDF-point coordinates
and line identifiers. See [ingestion.md](ingestion.md) for configuration and limits.

## Independent page evidence (experimental)

See [page inspector](../tools/page-inspector/README.md) for additional pages.csv
columns, page_evidence.jsonl, review_queue.csv and unresolved_evidence.csv.
These are evidence estimates, not ground-truth accuracy measurements.
