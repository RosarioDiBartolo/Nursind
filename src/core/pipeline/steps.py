from __future__ import annotations

from collections.abc import Callable

from core.config import PipelineConfig
from core.config_values import optional_int
from core.documents.ocr_options import OcrOptions
from core.documents.options import ExtractDocumentsFromIndexOptions
from core.documents.runtime import run_extraction
from core.events.extraction.options import ExtractEventsFromTextOptions
from core.events.extraction.service import run_from_options as run_extract_events
from core.events.filtering.options import FilterMidnightEventsOptions
from core.events.filtering.service import run_from_options as run_filter_midnight

PipelineStepAction = Callable[[PipelineConfig, bool], None]


def run_scan_step(config: PipelineConfig, _verbose: bool) -> None:
    from core.drive.auth_service import load_creds
    from core.drive.drive_client import get_drive_service
    from core.drive.scan.runtime import run_scan

    paths = config.paths
    settings = config.step("scan")
    creds = load_creds()
    run_scan(
        creds=creds,
        drive=get_drive_service(creds),
        root_id=config.drive_root_id,
        workers=int(settings.get("workers", 8)),
        included_path=str(paths.scan_included_index),
        filtered_path=str(paths.scan_filtered_index),
        report_path=str(paths.scan_report),
    )


def build_extract_documents_options(
    config: PipelineConfig, verbose: bool,
) -> ExtractDocumentsFromIndexOptions:
    paths = config.paths
    settings = config.step("extract_documents")
    return ExtractDocumentsFromIndexOptions(
        out=str(paths.documents_dir),
        index=str(paths.scan_included_index),
        included=str(paths.documents_included_index),
        excluded=str(paths.documents_excluded_index),
        report=str(paths.documents_report),
        workers=int(settings.get("workers", 8)),
        download_workers=settings.get("download_workers"),
        extract_workers=int(settings.get("extract_workers", 1)),
        max_in_flight=int(settings.get("max_in_flight", 128)),
        flush_every=int(settings.get("flush_every", 100)),
        limit=int(settings.get("limit", 0)),
        log_every=int(settings.get("log_every", 50)),
        ocr=OcrOptions(**settings.get("ocr", {})),
        task_engine=settings.get("task_engine", True),
        page_batch_size=settings.get("page_batch_size", 16),
        page_parallel_threshold=settings.get("page_parallel_threshold", 32),
        reprocess_included=bool(settings.get("reprocess_included", False)),
        reprocess_excluded=bool(settings.get("reprocess_excluded", False)),
        min_normal_score=float(settings.get("min_normal_score", 0.72)),
        min_score_delta=float(settings.get("min_score_delta", 0.08)),
        file_ids=tuple(settings.get("file_ids", ())),
        preserve_existing_on_failure=bool(settings.get("preserve_existing_on_failure", False)),
        verbose=verbose,
    )


def run_extract_documents_step(config: PipelineConfig, verbose: bool) -> None:
    options = build_extract_documents_options(config, verbose)
    run_extraction(options, configure_logging=False)


def run_extract_events_step(config: PipelineConfig, verbose: bool) -> dict:
    paths = config.paths
    settings = config.step("extract_events")
    return run_extract_events(
        ExtractEventsFromTextOptions(
            input_dir=str(paths.documents_dir),
            output_dir=str(paths.events_dir),
            report_json=str(paths.events_report),
            only_incomplete_pages=bool(settings.get("only_incomplete_pages", False)),
            max_pattern_examples=int(settings.get("max_pattern_examples", 12)),
            max_unmatched_examples_per_file=int(
                settings.get("max_unmatched_examples_per_file", 5)
            ),
            verbose=verbose,
        )
    )


def run_filter_midnight_step(config: PipelineConfig, verbose: bool) -> None:
    paths = config.paths
    settings = config.step("filter_midnight")
    run_filter_midnight(
        FilterMidnightEventsOptions(
            input_dir=str(paths.events_dir),
            report_json=str(paths.filter_report),
            removed_csv=str(paths.removed_midnight_csv),
            max_removed_examples_per_file=int(
                settings.get("max_removed_examples_per_file", 10)
            ),
            verbose=verbose,
        )
    )


def build_pair_options(config: PipelineConfig, verbose: bool, *, input_dir, output_dir, report_json):
    from core.shifts.pairing.options import PairEmployeeEventsOptions

    settings = config.step("pair_events")
    return PairEmployeeEventsOptions(
        input_dir=str(input_dir),
        output_dir=str(output_dir),
        report_json=str(report_json),
        max_gap_hours=float(settings.get("max_gap_hours", 16.0)),
        keep_inferred_column=bool(settings.get("keep_inferred_column", False)),
        verbose=verbose,
    )


def run_pair_events_step(config: PipelineConfig, verbose: bool) -> None:
    from core.shifts.pairing.runtime import run_from_options as run_pair_events

    paths = config.paths
    run_pair_events(build_pair_options(config, verbose, input_dir=paths.events_dir,
                                      output_dir=paths.shifts_dir, report_json=paths.pairing_report))


def build_enrichment_options(config: PipelineConfig, verbose: bool, *, input_dir, output_dir, report_json):
    from core.shifts.enrichment.options import TurniEnrichmentOptions

    settings = config.step("enrich_shifts")
    return TurniEnrichmentOptions(
        input_dir=str(input_dir),
        output_dir=str(output_dir),
        min_hours=float(settings.get("min_hours", 6.0)),
        include_holidays=bool(settings.get("include_holidays", True)),
        report_json=str(report_json),
        verbose=verbose,
    )


def run_enrich_shifts_step(config: PipelineConfig, verbose: bool) -> None:
    from core.shifts.enrichment.service import run_from_options as run_enrich_shifts

    paths = config.paths
    run_enrich_shifts(build_enrichment_options(config, verbose, input_dir=paths.shifts_dir,
                                              output_dir=paths.enrichment_dir, report_json=paths.enrichment_report))


def build_summary_options(config: PipelineConfig, verbose: bool, *, enriched_dir, output_path, report_json):
    from core.shifts.summary.options import TurniEmployeeSummaryOptions

    settings = config.step("summarize_shifts")
    output_format = str(settings.get("format", "csv"))
    if output_format == "json":
        output_path = output_path.with_suffix(".json")
    return TurniEmployeeSummaryOptions(
        enriched_dir=str(enriched_dir),
        out=str(output_path),
        report_json=str(report_json),
        year_start=optional_int(settings.get("year_start")),
        year_end=optional_int(settings.get("year_end")),
        output_format=output_format,
        min_hours=settings.get("min_hours"),
        verbose=verbose,
    )


def run_summarize_shifts_step(config: PipelineConfig, verbose: bool) -> None:
    from core.shifts.summary.service import run_from_options as run_summarize_shifts

    paths = config.paths
    run_summarize_shifts(build_summary_options(config, verbose, enriched_dir=paths.enrichment_dir,
                                             output_path=paths.summary_csv, report_json=paths.summary_report))


STEP_ACTIONS: dict[str, PipelineStepAction] = {
    "scan": run_scan_step,
    "extract_documents": run_extract_documents_step,
    "extract_events": run_extract_events_step,
    "filter_midnight": run_filter_midnight_step,
    "pair_events": run_pair_events_step,
    "enrich_shifts": run_enrich_shifts_step,
    "summarize_shifts": run_summarize_shifts_step,
}

