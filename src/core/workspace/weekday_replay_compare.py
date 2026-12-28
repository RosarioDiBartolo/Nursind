"""Rule-isolated, read-only comparison on exactly the same frozen page reading."""
from collections import Counter
from contextlib import ExitStack
from copy import deepcopy
from pathlib import Path
import subprocess
import types
from unittest.mock import patch

from core.events.extraction import page_evidence
from core.events.extraction.page_analysis import parse_document_pages
from core.events.extraction.parsers import structural_rows, column_punches
from core.events.extraction.parsers.common import iter_preferred_lines
from core.events.extraction.parsers.weekday_only_grid import prove
from core.pipeline.fingerprints import fingerprint

RULE = 'src/core/events/extraction/parsers/weekday_only_grid.py'


def previous_rule(ref):
    commit = subprocess.check_output(['git', 'rev-parse', '--verify', ref+'^{commit}'], text=True).strip()
    source = subprocess.check_output(['git', 'show', commit+':'+RULE], text=True)
    module = types.ModuleType('core.events.extraction.parsers.frozen_weekday_rule')
    module.__package__ = 'core.events.extraction.parsers'
    exec(compile(source, commit+':'+RULE, 'exec'), module.__dict__)
    return module.prove, dict(commit=commit, source_digest=fingerprint(source),
                             comparison='same_current_parser_except_previous_weekday_proof')


def document(layout):
    return dict(layout=dict(pages=[layout]), document=dict(
        full_text='\n'.join(str(line['text']) for line in layout['lines'])))


def changed_proof(layout, old_prove):
    # The current proof requires this literal title. Avoid constructing word
    # views for unrelated layout families; this never admits an extra page.
    from core.events.extraction.parsers.weekday_only_grid import _TITLE
    if not any(_TITLE.search(str(line.get('text',''))) for line in layout.get('lines',())):
        return None
    lines = iter_preferred_lines(document(layout))
    current = prove(lines)
    if current is None:
        return None
    previous = old_prove(lines)
    if previous is not None and current['rows'] == previous['rows']:
        return None
    return dict(year=current['year'], month=current['month'], rows=len(current['rows']),
                previous_rows=len(previous['rows']) if previous else 0)


def literal_delta(before, after):
    left, right = Counter(map(tuple, before)), Counter(map(tuple, after))
    added, removed = list((right-left).elements()), list((left-right).elements())
    return dict(before=sum(left.values()), after=sum(right.values()), added=added, removed=removed,
                possible_date_direction_changes=[dict(before=a, after=b) for a in removed for b in added
                                                 if a[0][11:16] == b[0][11:16]])


def compare(layout, old_prove):
    def run():
        _, events, pages, *_ = parse_document_pages(document=deepcopy(document(layout)),
            source_context={'source_doc_json': 'frozen.json'}, source_path=Path('frozen.json'),
            max_unmatched_examples_per_file=0)
        return dict(events=events, state=pages[0]['quality_state'], reasons=pages[0]['quality_reasons'])
    with ExitStack() as stack:
        for module in (structural_rows, column_punches, page_evidence):
            stack.enter_context(patch.object(module, 'weekday_grid_proof', old_prove))
        before = run()
    after = run()
    delta = literal_delta([(e['event_ts'], e['event_kind']) for e in before['events']],
                          [(e['event_ts'], e['event_kind']) for e in after['events']])
    return dict(before=before, after=after, delta=delta)
