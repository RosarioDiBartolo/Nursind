"""Synthetic tests: localized signals are stronger than page-wide coincidence."""
from core.pipeline.fingerprints import fingerprint
from core.tools.parsing_failure_signals import diagnose_missing
from core.pdf import group_words_into_lines
from test_gap_v4 import punch


KEY = ('2020-11-12', '08:00', 'E')


def sample(text='E08:00', *, candidate=False):
    words = [dict(text=text, x0=10, y0=20, x1=20, y1=22, word_index=0)]
    layout = dict(width=100, height=100, page_no=1, words=words,
                  lines=group_words_into_lines(words, page_index=1, y_tolerance=3))
    page = dict(entities=[], geometry={'layout_revision': fingerprint(layout)},
                integration_context={'spatial_context': layout}, diagnostics={})
    if candidate:
        page['diagnostics']['punches'] = [dict(time='08:00', bbox=[10,20,20,22],
                                              reason='unrecognized_daily_row')]
    return page


def signal(page, box=None):
    return diagnose_missing(page, {KEY}, {KEY: [{'bbox': box}]})[0]


def test_localized_clock_and_candidate():
    assert signal(sample(), [.10,.20,.20,.22])['signal'] == 'localized_clock_not_materialized'
    result = signal(sample(candidate=True), [.10,.20,.20,.22])
    assert result['signal'] == 'localized_parser_candidate'
    assert result['candidate_reasons'] == ['unrecognized_daily_row']


def test_tokens_missing_or_unrecognized_are_signals_not_proof():
    page = sample('O?:?O')
    assert signal(page, [.10,.20,.20,.22])['signal'] == 'localized_tokens_clock_unrecognized'
    assert signal(page, [.30,.20,.40,.22])['signal'] == 'localized_no_overlapping_tokens'
    assert signal(page)['signal'] == 'page_clock_not_recognized_unlocalized'


def test_localized_date_disagreement():
    page = sample()
    e = punch('a', 13, '08:00', 'E')
    e['anchor'] = dict(layout_revision=page['geometry']['layout_revision'], boxes=[[.10,.20,.20,.22]])
    page['entities'] = [e]
    assert signal(page, [.10,.20,.20,.22])['signal'] == 'localized_date_disagreement'
    assert signal(page)['signal'] == 'page_time_direction_other_date'


def test_page_coincidences_and_unverified_layout():
    page = sample()
    assert signal(page)['signal'] == 'page_clock_present_unlocalized'
    page['geometry']['layout_revision'] = 'mismatched'
    assert signal(page, [.10,.20,.20,.22])['signal'] == 'layout_unavailable'


def test_one_signal_per_key_with_conflicting_reference_positions():
    result = diagnose_missing(sample(), {KEY}, {KEY: [
        {'bbox':[.10,.20,.20,.22]}, {'bbox':[.30,.20,.40,.22]}]})
    assert len(result) == 1
    assert result[0]['signal'] == 'reference_positions_disagree'
