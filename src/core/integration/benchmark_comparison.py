"""Compare observed tuples against prior AI CSVs, without treating them as gold labels."""
import csv
from collections import Counter, defaultdict
from datetime import date

from core.drive.io_json import write_json
from core.pipeline.progress import progress_operation


def compare_previous(payload, csv_paths, output):
    references, invalid = defaultdict(Counter), 0
    with progress_operation('Benchmark | confronto con revisioni precedenti') as progress:
        for path in csv_paths:
            with open(path, encoding='utf-8-sig', newline='') as handle:
                for row in csv.DictReader(handle):
                    # These CSVs often contain additions only, not a complete page transcription.
                    if not row.get('time'):
                        continue
                    try:
                        day = date.fromisoformat(row['date']).day if row.get('date') else None
                        key = (row['time'], row.get('direction') or None, day)
                        references[(row['page_ref'], row['revision'])][key] += 1
                    except (ValueError, KeyError):
                        invalid += 1
            progress.advance()
        details = []
        for page in payload['pages']:
            reference = references.get((page['page_ref'], page['revision']), Counter())
            actual = Counter((r['time'], r.get('direction'), r.get('day')) for r in page['observations'])
            comparable = page['status'] == 'ok' and bool(reference)
            matched = sum((reference & actual).values()) if comparable else None
            details.append(dict(page_ref=page['page_ref'], revision=page['revision'],
                status=page['status'], reference_events=sum(reference.values()),
                observed_events=sum(actual.values()), comparable=comparable, matched=matched,
                reference_not_observed=sum(reference.values())-matched if comparable else None,
                observed_not_in_reference=sum(actual.values())-matched if comparable else None))
        report = dict(reference_kind='previous_ai_integrations_not_complete_ground_truth',
                      invalid_reference_rows=invalid, pages=details)
        write_json(str(output), report)
        progress.finish(details=f'pagine={len(details)} | righe riferimento invalide={invalid} | output={output}')
    return report
