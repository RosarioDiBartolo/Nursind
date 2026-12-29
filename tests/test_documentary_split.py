"""Bounded visual split replay. No production admission from these fixtures."""
from copy import deepcopy

import pytest

from core.pipeline.fingerprints import fingerprint
from core.semantic.models import entity_id
from core.workspace import projection as projection
from core.workspace.documentary_additions import OPERATION, ORIGIN, SCHEMA, apply_additions, sealed
from core.workspace.documentary_split import SPLIT, replay_split
from core.workspace.parser_gap_proofs import METHODS
from test_documentary_additions import page, payload


def source(value):
    return dict(id=fingerprint(['lot', 'doc#p1', 'history', value]), lot='lot', ref='doc#p1',
                kind='history', origin=ORIGIN, active=True, payload=value)


def fixture():
    raw = page()
    layout = dict(width=100, height=100, words=[])
    for day, labels in [(2, ['2', 'E', '08:00', 'U', '16:00']), (3, ['3', 'U', '07:00'])]:
        for pos, text in enumerate(labels):
            layout['words'].append(dict(text=text, line_id=str(day), word_index=len(layout['words']),
                                        x0=pos*10, x1=pos*10+8, y0=day*10, y1=day*10+8))
    revision = fingerprint(layout)
    raw['geometry']['layout_revision'] = revision
    ctx = raw['integration_context']
    ctx.update(spatial_context=layout, period='2026-01', targets={})

    def event(n, time):
        item = payload(time=time)['events'][0]
        item.update(candidate_event=str(n), adjudication_digest='b'*64,
                    visual_crop_sha256='c'*64, visual_image_sha256='d'*64)
        return item

    first = [event(i, f'{i+8:02}:00') for i in range(6)]
    first[0]['pdf_anchor']['bbox'] = [.2, .2, .28, .28]
    base = source(sealed(dict(schema=SCHEMA, operation=OPERATION, ref='doc#p1', page=1,
                              source_digest='a'*64, events=first)))
    additions = []
    for day, time, x in [(2, '16:00', 30), (3, '07:00', 10)]:
        item = event(day+4, time)
        item.update(timestamp=f'2026-01-0{day} {time}:00', direction='U', receipt='e'*64)
        parts = [[i/100, day/10, (i+8)/100, (day*10+8)/100] for i in (x, x+10)]
        item['pdf_anchor'].update(parts=parts, bbox=[*parts[0][:2], *parts[1][2:]])
        item['medium_anchor'] = dict(line_ids=[str(day)], word_indices=[day*2, day*2+1],
                                     boxes=parts, layout_revision='medium')
        additions.append(item)
    keys = [entity_id('doc#p1', 'event', [SCHEMA, first[0]])] + [
        entity_id('doc#p1', 'event', [SPLIT, i]) for i in additions]
    bindings = [dict(event_id=k, indices=[i-1, i]) for k, i in zip(keys, [2, 4, 7])]
    proofs = []
    for key, line, index, resolved in [('d2','2',2,keys[:2]), ('d3','3',7,keys[2:]),
                                       ('a','2',2,keys[:1]), ('b','2',4,keys[1:2]), ('c','3',7,keys[2:])]:
        kind = 'date' if key.startswith('d') else 'event'
        typ = 'unresolved_' + kind
        word = layout['words'][index]
        evidence = dict(line_id=line, time=word['text'], direction=layout['words'][index-1]['text'])
        ctx['targets'][key] = dict(line=line, kind=kind, evidence=evidence)
        anchor = dict(layout_revision=revision, word_indices=[index], line_ids=[line],
                      boxes=[[word[k]/100 for k in ('x0','y0','x1','y1')]])
        deps = [] if kind == 'date' else ['d'+line]
        gap = dict(gap_id=key, type=typ, status='OPEN', reason='unrecognized_daily_row',
                   anchor=anchor, depends_on=deps, integration_target=key)
        raw['gaps'].append(gap)
        proofs.append(dict(gap_id=key, gap_type=typ, gap_reason=gap['reason'], old_gap_sha=fingerprint(gap),
                           exact_gap_anchor=anchor, integration_target=key, depends_on=deps,
                           resolution_method=METHODS[typ], resolved_by=sorted(resolved)))
    before = apply_additions(raw, [base['payload']])
    packet = dict(schema=SPLIT, operation=OPERATION, trial_only=True, aliases=[['lot','doc#p1']],
                  ref='doc#p1', page=1, source_digest='a'*64, visual='b'*64,
                  prior=[base['id'],base['payload']['digest']], preimage=fingerprint(before),
                  events=additions, bindings=bindings, proofs=proofs)
    return raw, base, packet


def test_replay_preserves_first_six_and_covers_only_witnessed_ids():
    raw, base, packet = fixture()
    before = apply_additions(raw, [base['payload']])
    rows = [base, source(sealed(packet))]
    after = replay_split(raw, rows)
    assert after['entities'][:6] == before['entities']
    assert len(after['entities']) == 8
    assert {g['gap_id'] for g in after['gaps'] if g['status']=='COVERED'} == {'d2','d3','a','b','c'}
    assert replay_split(raw, rows) == after
    assert all(g['status']=='OPEN' for g in raw['gaps'])
    with pytest.raises(ValueError):
        apply_additions(before, [rows[1]['payload']])


@pytest.mark.parametrize('bad', ['alias','inactive','prior','rows','day','direction','midnight',
                                 'duplicate','proof','preimage','extra','overlap','live'])
def test_resealed_but_invalid_packet(bad):
    raw, base, packet = fixture()
    original = deepcopy(raw)
    if bad == 'alias': packet['aliases'].append(['other','doc#p1'])
    if bad == 'inactive': base['active'] = False
    if bad == 'prior': packet['prior'][0] = 'x'
    if bad == 'rows': packet['bindings'][1]['indices'] = [6,4]
    if bad == 'day': packet['bindings'][1]['indices'] = [6,7]
    if bad == 'direction': packet['events'][0]['direction'] = 'E'
    if bad == 'midnight': packet['events'][0]['timestamp'] = '2026-01-02 24:00:00'
    if bad == 'duplicate': packet['events'][1] = packet['events'][0]
    if bad == 'proof': packet['proofs'][0]['depends_on'] = ['d3']
    if bad == 'preimage': packet['preimage'] = 'x'
    if bad == 'overlap': packet['events'][0]['pdf_anchor']['parts'][0][2] = .45
    if bad == 'live': packet['trial_only'] = False
    rows = [base, source(sealed(packet))]
    if bad == 'extra': rows.append(dict(base, active=False))
    with pytest.raises(ValueError):
        replay_split(raw, rows)
    assert raw == original


def test_exact_generation_keys_and_proof_isolation():
    _, base, packet = fixture()
    p = projection
    digest = '1'*64
    key = fingerprint([p.documentary.V1_COMPOSITION, digest, [base['id']]])
    assert p.identities(digest, [base]) == (key, fingerprint([key, p.documentary.V1_PROJECTION]))
    assert p.identities(digest, [base], proof_packets=True)[0] != key
    rows = [base, source(sealed(packet))]
    assert p.identities(digest, rows) == p.identities(digest, rows, proof_packets=True)
    for policy in (p.LEGACY_POLICY, p.PARSER_PROOF_POLICY, p.documentary.V1_POLICY, p.POLICY):
        assert p.compatible_projection_policy(policy)
        assert not p.compatible_projection_policy(policy[:-1] + 'x')


@pytest.mark.parametrize('field', ['COMPOSITION_POLICY','BASE_PROJECTION_POLICY','PROJECTION_POLICY'])
def test_changed_runtime_disables_all_predecessors(monkeypatch, field):
    p = projection
    monkeypatch.setattr(p, field, 'unverified')
    for policy in (p.LEGACY_POLICY, p.PARSER_PROOF_POLICY, p.documentary.V1_POLICY):
        assert not p.compatible_projection_policy(policy)
    assert p.identities('doc', []) == p.identities('doc', [], proof_packets=True)
