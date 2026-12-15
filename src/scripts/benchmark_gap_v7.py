"""Compare the active v6 Effective generation with v7 in memory, without publishing."""
from _bootstrap import bootstrap
bootstrap()

from collections import defaultdict, Counter

from core.drive.io_json import load_json
from core.pipeline.fingerprints import file_digest, fingerprint
from core.semantic.ai_quality import reassess, POLICY
from core.semantic.cli import lot_command
from core.semantic.delivery_gaps import failures
from core.semantic.gap_diagnostics import classify_gaps
from core.semantic.gap_summary import summarize
from core.semantic.generation_storage import receipt_files
from core.semantic.publication import manifest, generation, expected_files, read_documents


def benchmark(root):
    info = manifest(root, 'effective')
    if info.get('ai_gap_policy') not in ('ai-gap-v6', 'ai-gap-v7'):
        raise ValueError('Benchmark requires the active ai-gap-v6 or v7 Effective generation')
    folder = generation(root, 'effective', info)
    checks = receipt_files(folder, info, expected_files(info))
    path = folder / 'merge_report.json'
    if checks.get(path.name) != file_digest(path):
        raise ValueError('Invalid merge report checksum')
    report = load_json(str(path))
    decisions = defaultdict(list)
    for decision in report.get('ai_review', {}).get('decisions', ()):
        decisions[decision['page_ref']].append(decision)
    failed = failures(root)
    before = summarize(read_documents(root, 'effective', info), failed)
    closed, reopened, methods = Counter(), Counter(), Counter()
    pages_changed = 0

    def replay():
        nonlocal pages_changed
        for doc in read_documents(root, 'effective', info):
            for page in doc['pages']:
                if not decisions.get(page['page_ref']):
                    continue
                original = fingerprint([page['entities'], page['integration_context'], page.get('ai_review')])
                old = classify_gaps(page)
                reassess(page, decisions[page['page_ref']])
                if original != fingerprint([page['entities'], page['integration_context'], page.get('ai_review')]):
                    raise ValueError('v7 modified immutable evidence or events')
                new = classify_gaps(page)
                closed.update(old[k][0] for k in old.keys()-new.keys())
                reopened.update(new[k][0] for k in new.keys()-old.keys())
                methods.update(g.get('resolution_method', 'unknown') for g in page['gaps']
                               if g['gap_id'] in old.keys()-new.keys())
                pages_changed += old != new
            yield doc

    after = summarize(replay(), failed)
    if before['coverage']['ready_events'] != after['coverage']['ready_events']:
        raise ValueError('READY event count changed')
    def metrics(summary):
        return dict(ready=summary['coverage']['ready_events'], open=summary['residual']['gaps'],
                    critical_high=sum(summary['priorities'][k]['gaps'] for k in ('critical', 'high')),
                    categories={k: v['gaps'] for k, v in summary['categories'].items()},
                    methods=summary['resolution']['methods'], delivery=summary['delivery'])
    return dict(baseline=info['generation'], policy=POLICY, before=metrics(before), after=metrics(after),
                closed=dict(closed), reopened=dict(reopened), pages_changed=pages_changed,
                entities_changed=0, newly_closed_methods=dict(methods))


if __name__ == '__main__':
    raise SystemExit(lot_command(__doc__, benchmark))
