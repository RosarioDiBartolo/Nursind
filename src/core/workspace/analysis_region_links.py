"""Diagnostic occurrence links for a single frozen reading. Never materialize gaps."""
from collections import defaultdict
import re

from core.documents.ocr_recovery_policy import explicit_clock, rejected_clock_strategy
from core.events.extraction.parsers.explicit_punches import _COMPACT
from core.pipeline.fingerprints import fingerprint
from core.tools.expected_punch_region import lane_is_terminal_safe


def accessory_clock(text):
    """A signed clock followed by exactly one delimited numeric code.

    Only flag a parser association to inspect. Never strip arbitrary digits,
    repair glyphs, interpret a qualifier, or create a new event.
    """
    raw = str(text).strip()
    match = _COMPACT.fullmatch(raw)
    if not match or match.start("kind") != 0:
        return None
    end = match.end("clock")
    if not re.fullmatch(r"(?:\[[0-9]{2,4}\]|-[0-9]{2,4})", raw[end:]):
        return None
    clock = explicit_clock(raw[:end], exact=True)
    if clock and clock[3] and clock[1:3] not in ((0, 0), (24, 0)):
        return clock
    return None


def _link_gap(report, search, indices, reason, existing, tokens):
    key = [report['identity']['source_digest'], report['identity']['layout_revision'],
           search['line_id'], indices, 'unrepresented_punch']
    ids = sorted(existing)
    if not ids:
        gap_id = fingerprint(key)
        ids = [gap_id]
        if not any(g['gap_id'] == gap_id for g in report['gaps']):
            boxes = [tokens[i]['bbox'] for i in indices]
            bbox = [min(b[0] for b in boxes), min(b[1] for b in boxes),
                    max(b[2] for b in boxes), max(b[3] for b in boxes)]
            report['gaps'].append(dict(bbox=bbox,
                gap_id=gap_id, kind='suspected_unrecognized_punch', reason=reason,
                status='DIAGNOSTIC_PROPOSED', origin='FROZEN_LANE_RESIDUAL',
                line_ids=[search['line_id']], word_indices=indices,
                search_id=search['search_id'], gap_fingerprint=fingerprint([key, reason])))
    search['gap_ids'] = sorted(set(search['gap_ids']).union(ids))
    return ids


def annotate_regions(report):
    """Distinguish observations, parser links and unresolved tokens in the same slot."""
    tokens = {w['word_index']: w for w in report['observed_tokens']}
    candidates = {c['candidate_id']: c for c in report['candidates']}
    existing = defaultdict(set)
    for gap in report['gaps']:
        if gap['origin'] == 'EXISTING_EFFECTIVE' and gap['status'] == 'OPEN':
            for i in gap.get('word_indices', []):
                existing[i].add(gap['gap_id'])
    _outside_lanes(report, tokens, existing)
    for s in report['searches']:
        if s['kind'] != 'expected_punch_lane' or s['status'] == 'NOT_SEARCHED':
            continue
        if not s['word_indices']:
            s['proposed_strategies'] = ['CHECK_LOCAL_INK']
            continue
        links = []
        for i in s['word_indices']:
            w = tokens[i]
            raw = str(w['text']).strip()
            matched = [candidates[c] for c in w['candidate_ids']
                       if candidates[c].get('lane_id') == s['lane_id']]
            link = dict(word_index=i, parsed_event_ids=w['parsed_event_ids'],
                        effective_event_ids=w['effective_event_ids'], gap_ids=[])
            links.append(link)
            if w['effective_event_ids'] or any(c['disposition'].get('covered') for c in matched):
                link['reason'] = 'REPRESENTED_TOKEN'
            elif w['parsed_event_ids']:
                link['reason'] = 'RECHECK_PARSED_ASSOCIATION'
            elif lane_is_terminal_safe(raw):
                link['reason'] = 'ISOLATED_TERMINAL_CODE'
            elif not matched and accessory_clock(raw):
                link['reason'] = 'CLOCK_WITH_NUMERIC_CODE'
                link['gap_ids'] = _link_gap(report, s, [i], link['reason'], existing[i], tokens)
                s['proposed_strategies'] = ['REVIEW_STRUCTURAL_EVIDENCE']
            elif matched or rejected_clock_strategy(raw) != 'HOLD_NON_TEMPORAL_WORD':
                link['reason'] = 'GEOMETRY_CANDIDATE' if matched else 'UNCONSUMED_CLOCK_SHAPE'
                group = sorted({j for c in matched for j in c['word_indices']}) or [i]
                ids = set().union(*(existing[j] for j in group))
                for c in matched:
                    ids.update(c['disposition'].get('existing_gap_ids', []))
                link['gap_ids'] = _link_gap(report, s, group, link['reason'], ids, tokens)
                for c in matched:
                    c['gap_ids'] = link['gap_ids']
            else:
                link['reason'] = 'UNCLASSIFIED_LAYOUT_TOKEN'
        s['occurrences'] = links
        if any(link['gap_ids'] for link in links) and len(links) > 1:
            s['status'] = 'UNRESOLVED_GEOMETRY_CANDIDATE'
            s['reason'] = 'MIXED_CELL_REQUIRES_ASSOCIATION'
            s.update(recovery_bbox=None, recovery_bboxes=[])
            s['proposed_strategies'] = ['REVIEW_STRUCTURAL_EVIDENCE']


def _outside_lanes(report, tokens, existing):
    # A movement list has no implied empty slots. Keep literal marked times
    # visible even if no regular lane or calendar could be proved.
    examined = {i for s in report['searches'] if s['kind'] == 'expected_punch_lane'
                for i in s['word_indices']}
    bound = {r['line_id'] for r in report['hypotheses']['rows'] if r['date_bound']}
    for search in report['searches']:
        if search['kind'] not in ('observed_daily_row', 'observed_layout_line'):
            continue
        movements = []
        for i in search['word_indices']:
            w = tokens[i]
            accessory = accessory_clock(w['text'])
            if i in examined or not (accessory or explicit_clock(w['text'], exact=True)):
                continue
            ids = []
            if w['effective_event_ids']:
                reason = 'REPRESENTED_TOKEN'
            elif w['parsed_event_ids']:
                reason = 'RECHECK_PARSED_ASSOCIATION'
            elif search['line_id'] not in bound:
                reason = 'ROW_DATE_UNBOUND'
            else:
                reason = 'CLOCK_WITH_NUMERIC_CODE' if accessory else 'EXPLICIT_CLOCK_OUTSIDE_LANES'
                ids = _link_gap(report, search, [i], reason, existing[i], tokens)
            movements.append(dict(word_index=i, bbox=w['bbox'], reason=reason, gap_ids=ids,
                                  effective_event_ids=w['effective_event_ids'],
                                  parsed_event_ids=w['parsed_event_ids']))
        if movements:
            search['marked_times'] = movements


def compare_corroborated_rows(report, linked):
    """Compare a caller-verified S6 observation on this exact reading, without importing boxes."""
    if any(linked['identity'].get(k) != report['identity'][k]
           for k in ('source_digest', 'layout_revision', 'page_ref')):
        raise ValueError('unbound_row_observations')
    rows = {r['line_id']: r for r in report['hypotheses']['rows'] if r.get('physical_row_id')}
    tokens = defaultdict(set)
    observed = {}
    for s in report['searches']:
        if s['kind'] in ('observed_daily_row', 'observed_layout_line'):
            tokens[s['line_id']].update(s['word_indices'])
            observed[s['line_id']] = s
    result = []
    for proof in linked['hypotheses']['rows']:
        if proof.get('date_status') != 'CORROBORATED':
            continue
        line, day = proof['line_id'], proof['resolved_date']
        evidence = proof['evidence']
        if (line not in rows or not day or evidence['witness']['date'] != day
                or not evidence['day_indices'] or evidence['rejected_indices']
                or not set(evidence['day_indices']) <= tokens[line]
                or set(proof['word_indices']) != tokens[line]):
            raise ValueError('unbound_day_witness')
        row = rows[line]
        conflict = row.get('resolved_date') not in (None, day)
        marks = [] if conflict else observed[line].get('marked_times', [])
        result.append(dict(line_id=line, date=day, evidence=evidence,
                           observed_search_id=observed[line]['search_id'],
                           lane_search_ids=row['lane_search_ids'], marked_times=marks,
                           status='NOT_SEARCHED' if conflict else row['search_status'],
                           reason='DATE_CONFLICT' if conflict else 'NO_SUPPORTED_LANES'
                           if not report['hypotheses']['columns'] else
                           'RECHECK_DATE_BINDING' if not row['date_bound'] else 'BOUND_DATE'))
    return result
