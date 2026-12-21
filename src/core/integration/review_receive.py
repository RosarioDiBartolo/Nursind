"""Import a single Colab observations file, retaining canonical per-lot validation."""
from pathlib import Path

from core.drive.io_json import write_json
from core.integration.review import select_lots
from core.integration.reporting import write_report
from core.integration.review_directions import POLICY
from core.integration.review_inputs import route_review
from core.integration.service import submit
from core.integration.workspace_review_receive import stage_readings
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation


def receive_review(run, package, response, *, ingest=True):
    run = Path(run).resolve()
    with progress_operation(f'Receive Review | {run} | verifica pacchetto e risposta') as progress:
        progress.set_activity('lettura ZIP e osservazioni')
        routed = route_review(run, package, response)
        progress.finish(details=f'pagine={routed["counts"]["received_pages"]} | lotti={len(routed["groups"])}')
    manifest, payload, groups, authorized = (routed[k] for k in ('manifest','payload','groups','authorized'))
    inferred_directions = routed['counts']['inferred_directions']
    roots = select_lots(run, list(groups))
    folder = run / 'review' / 'imports' / fingerprint([manifest['package_id'],payload,POLICY])
    results, errors = [], []
    with progress_operation('Receive Review | acquisizione letture AI', total=len(groups)) as progress:
        for lot, pages in groups.items():
            target = folder / fingerprint(lot)
            path = target / 'observations.json'
            write_json(str(path), {**payload,'pages':pages})
            try:
                if all('workspace_revision' in page for page in manifest['pages']):
                    result = stage_readings(roots[lot], {**payload,'pages':pages}, authorized[lot], ingest=ingest)
                    write_json(str(target / 'report.json'), result)
                else:
                    result = submit(roots[lot],path,ingest=ingest,strict=True,
                                    authorized=authorized[lot],batch_id=manifest['package_id'])
                    write_report(target,result,observation_batch=True)
                results.append(dict(lot=lot,persisted=result['persisted'],rejected=result['rejected'],
                                    accepted=result['accepted'],blocked=result['blocked']))
                if result['blocked']:
                    errors.append(dict(lot=lot,error='validation_rejected'))
            except (ValueError,KeyError,OSError,RuntimeError) as exc:
                errors.append(dict(lot=lot,error=type(exc).__name__))
            progress.advance()
        report = dict(status='partial' if errors else 'success', ingest=ingest,
            **routed['counts'], lots=results, errors=errors, direction_policy=POLICY,
            persisted=sum(x['persisted'] for x in results),report=str(folder/'report.json'))
        if report['missing_pages'] or report['incomplete_pages']:
            report['status'] = 'partial'
        write_json(report['report'],report)
        progress.finish(status=report['status'],details=f'persistite={report["persisted"]}'
                        f' | versi dedotti={inferred_directions} | output={folder}')
    return report
