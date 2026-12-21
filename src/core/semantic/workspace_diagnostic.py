"""On-demand C5 diagnostic reports and compatible report comparisons."""
from collections import Counter
from pathlib import Path

from core.drive.io_json import load_json, write_json
from core.pipeline.progress import progress_operation

SCHEMA = 'nursind.workspace.diagnostic.v1'


def compare_reports(before, after):
    for key in ('schema', 'scope', 'stage', 'profile'):
        if before.get(key) != after[key]:
            raise ValueError(f'Report Workspace incompatibili: {key}')
    if before['metrics'].keys() != after['metrics'].keys():
        raise ValueError('Metriche Workspace incompatibili')
    delta = {key: value - before['metrics'][key] for key, value in after['metrics'].items()}
    transitions = None
    if before.get('pages') is not None and after.get('pages') is not None:
        old, new = ({tuple(row[:-1]): row[-1] for row in report['pages']} for report in (before, after))
        transitions = dict(Counter(f'{old.get(key, "NEW")}->{new.get(key, "REMOVED")}'
                                   for key in old.keys() | new.keys()))
    before_reasons, after_reasons = before['gap_reasons'], after['gap_reasons']
    reason_delta = {key: after_reasons.get(key, 0) - before_reasons.get(key, 0)
                    for key in sorted(before_reasons.keys() | after_reasons.keys())}
    return dict(delta=delta, gap_reason_delta=reason_delta, page_transitions=transitions)


def diagnose_workspace(workspace, lots, *, stage, out, baseline=None, identities=False):
    lots = sorted(set(lots))
    with progress_operation(f'Diagnostica Workspace | {workspace.path} | {stage} | lotti={len(lots)}') as progress:
        out = Path(out).resolve()
        if out.suffix.lower() != '.json' or out.exists() or any(part.casefold() == 'artifacts' for part in out.parts):
            raise ValueError('Il report richiede un nuovo percorso JSON fuori dagli artefatti')
        progress.set_activity('lettura indice e conteggi SQLite')
        query = workspace.pages(lots, stage=stage, limit=1)
        revision = query['revision']
        progress.phase('Diagnostica Workspace | stati e motivi per pagina', total=query['total'])
        progress.set_activity('lettura pagine SQLite')
        reasons, pages, unverified = Counter(), [], 0
        for offset in range(0, query['total'], 100):
            batch = workspace.pages(lots, stage=stage, expected=revision, offset=offset, limit=100)
            for page in batch['rows']:
                reasons.update(gap['reason'] for gap in page['detail'].get('residual_gaps', []))
                if identities:
                    digest = page['detail'].get('source_sha256')
                    if digest and page['number'] > 0:
                        pages.append([page['lot'], page['ref'], digest, page['number'], page['state']])
                    else:
                        unverified += 1
            progress.advance(len(batch['rows']))
        report = dict(schema=SCHEMA, stage=stage, scope=lots, revision=revision, profile='operational',
                      metrics=query['summary'], gap_reasons=dict(reasons),
                      pages=pages if identities and not unverified else None,
                      unverified_pages=unverified if identities else None, report=str(out))
        if baseline:
            progress.set_activity('lettura e confronto report di riferimento')
            report['comparison'] = compare_reports(load_json(str(baseline)), report)
        progress.phase('Diagnostica Workspace | pubblicazione report')
        write_json(str(out), report)
        progress.finish(details=f'pagine={query["total"]} | revisione={revision} | report={out}')
        return report
