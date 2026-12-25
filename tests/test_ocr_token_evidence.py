from core.events.extraction.page_evidence import analyze_page
from core.semantic.ocr_gaps import ocr_issues
from tests.test_structural_engines import document


def sample(token, score=46.8, *, token_x=47, rows=True, peers=True, header=False):
    body = ([[(5, 'GG'), (40, 'Timbrature'), (120, 'Lavorato'), (170, 'Ore')]] if header else [])
    if peers:
        body.extend([[(5, '02'), (20, 'MA'), (47, '|E1952')],
                     [(5, '03'), (20, 'ME'), (47, '|E0810')]])
    body.append(([(5, '04'), (20, 'GI')] if rows else [(5, 'Codice')]) + [(token_x, token)])
    d = document(body, title='Settembre 2020')
    layout = d['layout']['pages'][0]
    if score is not None:
        layout['words'][-1]['confidence'] = score
    ev = analyze_page(layout, d['document']['full_text'])
    return layout, ev, layout['words'][-1]


def test_ambiguous_clock_keeps_exact_token_and_never_admits_event():
    for token, reading in [('|el955', '19:55'), ('|EO801', '08:01')]:
        layout, evidence, word = sample(token)
        ambiguous, = evidence['uncertain']
        assert ambiguous['reason'] == 'ambiguous_ocr_clock_token'
        assert ambiguous['text'] == token
        assert ambiguous['page_word_index'] == word['word_index']
        assert ambiguous['word_indices'] == [word['word_index']]
        assert ambiguous['bbox'] == [word[k] for k in ('x0', 'y0', 'x1', 'y1')]
        assert ambiguous['possible_readings'][0]['time'] == reading
        assert not ambiguous.get('time') and not ambiguous.get('direction')
        assert all(candidate['text'] != token for candidate in evidence['punches'])
        issue, = ocr_issues(layout, evidence)
        assert issue['reason'] == 'low_confidence_attendance_token'
        assert issue['confidence'] == 46.8


def test_high_and_unknown_confidence_are_not_semantic_validity():
    for score in [91, None]:
        layout, evidence, _ = sample('|el955', score)
        assert [i['reason'] for i in ocr_issues(layout, evidence)] == ['ambiguous_ocr_clock_token']


def test_any_low_confidence_unrecognized_word_in_punch_column():
    layout, evidence, _ = sample('xxzz', header=True, peers=False)
    assert not evidence['uncertain']
    issue, = ocr_issues(layout, evidence)
    assert issue['reason'] == 'low_confidence_attendance_token'
    assert issue['text'] == 'xxzz'


def test_administrative_or_accounting_or_unsupported_geometry_no_gap():
    for options in [dict(rows=False), dict(token_x=160, header=True), dict(peers=False), dict(token_x=160)]:
        layout, evidence, _ = sample('|el955', **options)
        assert not any(i.get('reason') == 'ambiguous_ocr_clock_token' for i in evidence['uncertain'])
        assert not list(ocr_issues(layout, evidence))


def test_valid_compact_clock_with_low_confidence_remains_a_normal_clock_gap():
    layout, evidence, _ = sample('|E1955')
    assert not evidence['uncertain']
    issue, = ocr_issues(layout, evidence)
    assert issue['reason'] == 'low_confidence_date_or_clock'
