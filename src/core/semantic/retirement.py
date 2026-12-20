"""Read-only evidence for retiring legacy artifact directories."""
from core.semantic.source import current_parsed, source_receipt, verify_parsed
from core.semantic.publication import manifest, generation, expected_files
from core.semantic.downstream import current_effective, current_filtered
from core.semantic.generation_storage import verify_generation, PROTOCOL


def check_retirement(root):
    """Never delete or move data. Fail closed if any current generation is unsafe."""
    parsed = current_parsed(root)
    if parsed.get('storage') != 'sqlite' and not source_receipt(root, parsed).is_file():
        raise ValueError('Run parse_documents.py --adopt-existing before retiring legacy data')
    verify_parsed(root, parsed)
    effective = current_effective(root)
    filtered = manifest(root, 'filtered')
    for info in (effective, filtered):
        if info.get('publication_protocol') != PROTOCOL:
            raise ValueError(f"{info['stage']} must be published with the current protocol")
    verify_generation(generation(root, 'effective', effective), effective, expected_files(effective))
    verify_generation(current_filtered(root), filtered,
                      ['events.cleaned.csv', 'removed_midnight.csv', 'filter_report.json'])
    if (root / 'events/.publication/pending.json').exists():
        raise ValueError('Legacy publication is pending; preserve events until resolved')
    candidates = []
    for name in ('events', '.supervisor', 'shifts', 'enrichment', 'aggregation', '.pipeline-resume'):
        path = root / name
        if path.exists():
            candidates.append({'path': str(path), 'action': 'archive_after_manual_review'})
    return {'verified': True, 'parsed_generation': parsed['generation'],
            'effective_generation': effective['generation'], 'filtered_generation': filtered['generation'],
            'archive_candidates': candidates,
            'diagnostic_hold': (root / '.supervisor/hold.json').exists(),
            'note': 'Stop all writers; retain historical reports and any unresolved diagnostic hold. No data removed.'}
