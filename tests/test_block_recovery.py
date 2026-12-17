from core.pipeline.fingerprints import fingerprint
from core.tools.block_recovery import page_row, structure, summarize


def page(ref='p1', state='UNRECOGNIZED', text='Data Entrata Uscita 01/01/2022', ready=False):
    layout = dict(width=100, height=200, words=[], lines=[{'text':text}])
    return dict(page_ref=ref, page_record=dict(quality_state=state, source_doc_json='doc.json',
                quality_reasons='unmatched_punch_candidates'),
                quality={'parser':state}, gaps=[],
                entities=[dict(type='event', id='e', anchor={}, value=dict(
                    event_time_hhmm='08:00', event_kind='E', event_ts='2022-01-01 08:00:00'))] if ready else [],
                geometry={'layout_revision':fingerprint(layout)},
                diagnostics=dict(rows=[{}]*25, signals={'native_text':True}),
                integration_context=dict(targets={}, spatial_context=layout))


def test_family_ignores_dates_and_unrelated_text():
    a, b = page(), page(text='Data Entrata Uscita 02/02/2023 ABC')
    assert structure(a) == structure(b)
    assert structure(a)['headings'] == ['data','entrata','uscita']
    assert structure(a)['row_band'] == '16-35'


def test_unverified_layout_does_not_contribute_headings():
    p = page()
    p['geometry']['layout_revision'] = 'mismatch'
    result = structure(p)
    assert not result['layout_verified']
    assert result['headings'] == []


def test_pending_and_zero_documents_are_separate_from_closed():
    rows = [page_row(page(), None, set()), page_row(page('p2','EMPTY_VALID'), None, set()),
            page_row(page('p3','COMPLETE',ready=True), None, set())]
    summary, groups = summarize(rows)
    assert summary['pages'] == 3
    assert summary['current_zero_pages'] == 2
    assert summary['recovery_pending'] == 1
    assert summary['pending_zero_pages'] == 1
    assert summary['documents_without_ready'] == 0
    assert groups[0]['pages'] == 1


def test_successful_review_is_not_automatically_requeued():
    p = page()
    effective = page()
    effective['ai_review'] = dict(status='ok', observations=[])
    row = page_row(p, effective, set())
    assert row['current_flagged']
    assert not row['recovery_pending']


def test_reviewed_but_unrepresented_ai_is_retained():
    p = page()
    effective = page()
    effective['ai_review'] = dict(status='ok', observations=[
        dict(type='event', date='2022-01-01', time='08:00', direction='E', day=1)])
    row = page_row(p, effective, set())
    assert row['ai_not_recovered'] == 1
    assert row['recovery_pending']


def test_index_is_authoritative_and_accepts_nonstandard_artifact_root(tmp_path):
    import json
    from core.tools.block_recovery import recovery_roots
    for name in ('Bologna', 'Ragusa/2026', 'Archive'):
        folder = tmp_path / name
        folder.mkdir(parents=True)
        (folder / 'pipeline.json').write_text(json.dumps({
            'pipeline': {'base_output_dir': '.' if name == 'Bologna' else 'artifacts'},
            'drive': {'root_id': name}}), encoding='utf-8')
    (tmp_path / 'indice.json').write_text(json.dumps({'runs': [
        {'folder':'Bologna', 'config':'Bologna/pipeline.json', 'artifacts':'Bologna'},
        {'config':'Ragusa/2026/pipeline.json'}
    ]}), encoding='utf-8')
    assert recovery_roots(tmp_path) == {
        'Bologna': tmp_path / 'Bologna',
        'Ragusa/2026': tmp_path / 'Ragusa/2026/artifacts'}
    assert recovery_roots(tmp_path, ['Ragusa/2026']) == {
        'Ragusa/2026': tmp_path / 'Ragusa/2026/artifacts'}


def test_index_rejects_mismatched_artifacts(tmp_path):
    import json
    import pytest
    from core.tools.block_recovery import recovery_roots
    folder = tmp_path / 'A'
    folder.mkdir()
    (folder / 'pipeline.json').write_text(json.dumps({
        'pipeline': {'base_output_dir':'artifacts'}, 'drive':{'root_id':'A'}}))
    (tmp_path / 'indice.json').write_text(json.dumps({'runs':[
        {'folder':'A','config':'A/pipeline.json','artifacts':'Other'}
    ]}))
    with pytest.raises(ValueError, match='discordanti'):
        recovery_roots(tmp_path)


def balance_page(body):
    from core.pdf import group_words_into_lines
    p = page()
    lines = ['Stampa del 01/01/2026 10.00.00',
             'AZIENDA SANITARIA',
             'RILEVAZIONE DEL MESE DI GENNAIO 2022',
             'MATR: 12345', *body]
    words = []
    for y, line in enumerate(lines, 1):
        x = 5
        for token in line.split():
            width = len(token) * 2
            words.append(dict(text=token, x0=x, x1=x+width, y0=y*10,
                              y1=y*10+4, word_index=len(words)))
            x += width+3
    layout = dict(page_no=1, width=300, height=500, words=words,
                  lines=group_words_into_lines(words, page_index=1, y_tolerance=3))
    p['diagnostics']['rows'] = []
    p['integration_context']['spatial_context'] = layout
    p['geometry']['layout_revision'] = fingerprint(layout)
    return p


def test_summary_continuation_requires_balanced_accounting_rows():
    from core.tools.block_recovery import summary_continuation_candidate
    body = ['CODEA ( PERMESSI PERSONALI 18.00 06.00 12.00',
            'CODEB ( RECUPERO ORE 02.45 00.00 02.45',
            'CODEC ( VISITA MEDICA 270 35 235']
    assert summary_continuation_candidate(balance_page(body))
    assert not summary_continuation_candidate(balance_page([body[0]]))
    assert not summary_continuation_candidate(balance_page(body + [
        'CODED ( RECUPERO ORE 02.45 00.00 01.45']))


def test_summary_continuation_rejects_mixed_daily_content_and_ocr():
    from core.tools.block_recovery import summary_continuation_candidate
    body = ['CODEA ( PERMESSI PERSONALI 18.00 06.00 12.00',
            'CODEB ( RECUPERO ORE 02.45 00.00 02.45']
    assert not summary_continuation_candidate(balance_page(body + ['12 LU E08:00 U14:00']))
    assert not summary_continuation_candidate(balance_page(body + ['contenuto non identificato']))
    p = balance_page(body)
    p['diagnostics']['punches'] = [{'time':'08:00','direction':'E'}]
    assert not summary_continuation_candidate(p)
    p = balance_page(body)
    layout = p['integration_context']['spatial_context']
    layout['words'][0]['confidence'] = 95
    p['geometry']['layout_revision'] = fingerprint(layout)
    assert not summary_continuation_candidate(p)
