"""One observations file to canonical effective artifacts, optionally in an isolated run."""
from collections import Counter
from pathlib import Path

from core.drive.io_json import load_json, write_json
from core.integration.ai_review_state import INPUT, review_lock, review_has_issues
from core.integration.ai_review_trial import snapshot_lot
from core.integration.review import select_lots
from core.integration.review_inputs import route_review
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.pipeline.task_store import run_lease
from core.semantic.publication import generation


def apply_lot(root, payload):
    from core.semantic.merge import _merge_integrations
    path = root / INPUT
    with progress_operation('AI Review | pubblicazione effective') as progress, run_lease(review_lock(root)):
        old = load_json(str(path)) if path.exists() else None
        if old is not None:
            if not payload['pages']:
                raise ValueError('La nuova lettura perderebbe pagine AI gia applicate')
            previous = {p['page_ref']: p for p in old['pages']}
            incoming = {p['page_ref']: p for p in payload['pages']}
            if len(incoming) != len(payload['pages']):
                raise ValueError('Letture duplicate per la stessa pagina')
            # Keep disjoint accepted pages when the provenance is identical.
            # A different source cannot silently relabel or replace history in
            # the single-source direct contract; use separate review sources.
            if old['source'] != payload['source']:
                raise ValueError('Provenienza AI diversa: conservare la lettura accettata come fonte separata')
            for ref in previous.keys() & incoming.keys():
                before = Counter(fingerprint(o) for o in previous[ref]['observations'])
                after = Counter(fingerprint(o) for o in incoming[ref]['observations'])
                if before - after:
                    raise ValueError('La nuova lettura perderebbe osservazioni AI gia applicate')
            payload = {**payload, 'pages': [*incoming.values(), *(p for ref,p in previous.items() if ref not in incoming)]}
        # Only unchanged accepted readings may carry an older parser revision.
        from core.integration.ai_review_materialization import validate_review
        from core.integration.service import canonical_views
        from core.semantic.source import current_parsed
        from core.semantic.publication import read_documents
        views = canonical_views(read_documents(root, 'parsed', current_parsed(root)))
        accepted = ({p['page_ref']: p for p in old['pages']} if old and
                    {k:v for k,v in old.items() if k != 'pages'} == {k:v for k,v in payload.items() if k != 'pages'} else {})
        new = [p for p in payload['pages'] if accepted.get(p['page_ref']) != p]
        validate_review({**payload, 'pages':new}, views)
        write_json(str(path), payload)
        try:
            info = _merge_integrations(root)
        except Exception:
            if old is None:
                path.unlink(missing_ok=True)
            else:
                write_json(str(path), old)
            raise
        report = load_json(str(generation(root, 'effective', info) / 'merge_report.json'))['ai_review']
        progress.finish(status='partial' if review_has_issues({'ai_review':report}) else 'success',
                        details=f"eventi={report['counts']} | output={root / 'effective/run_manifest.json'}")
        return info, report


def apply_review(run, package, response, *, out_run=None):
    run = Path(run).resolve()
    output = Path(out_run).resolve() if out_run is not None else run
    if out_run is not None and (output.is_relative_to(run) or run.is_relative_to(output)):
        raise ValueError('out-run deve essere separata dalla run originale')
    routed = route_review(run, package, response)
    if any('workspace_revision' in page for page in routed['manifest']['pages']):
        raise ValueError('Per un pacchetto Workspace usare review receive e attivare esplicitamente le letture')
    roots = select_lots(run, list(routed['groups']))
    results, errors, counts = [], [], Counter()
    folder = output / 'review/apply' / fingerprint([routed['manifest']['package_id'], routed['payload']])
    with progress_operation('AI Review | da osservazioni a effective', total=len(roots)) as progress:
        for lot, root in roots.items():
            progress.set_activity(f'lotto={lot} | verifica e pubblicazione')
            try:
                if out_run is not None:
                    root = snapshot_lot(root, output / lot / 'artifacts', out_run=output)
                payload = {**routed['payload'], 'pages': routed['groups'][lot]}
                info, report = apply_lot(root, payload)
                counts.update(report['counts'])
                results.append(dict(lot=lot, generation=info['generation'], counts=report['counts'],
                                    manifest=str(root / 'effective/run_manifest.json'),
                                    report=str(generation(root, 'effective', info) / 'merge_report.json')))
            except (ValueError, KeyError, OSError, RuntimeError) as exc:
                errors.append(dict(lot=lot, error=type(exc).__name__, reason=str(exc)))
            progress.advance()
        partial = errors or review_has_issues({'ai_review': {'counts':counts}})
        result = dict(status='failed' if errors and not results else 'partial' if partial else 'success',
                      counts=dict(counts), lots=results, errors=errors,
                      **routed['counts'], output_run=str(output), report=str(folder / 'report.json'))
        write_json(result['report'], result)
        progress.finish(status=result['status'], details=f'lotti={len(results)} | errori={len(errors)} | eventi={dict(counts)} | report={result["report"]}')
    return result
