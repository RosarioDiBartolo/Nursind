"""Conservative, explicit parser patch compatibility against sealed inputs.

No selector may approve a different input, config, calendar or unknown origin.
Selectors return True when a page must be parsed; unknown evidence is a hit.
"""
from copy import deepcopy
import re
from core.pipeline.fingerprints import fingerprint
from core.events.extraction.versioning import document_fingerprint
from core.semantic.direct_parse import PreviousDocument, complete

_SCHEMA = 'nursind.parser_patch.v1'
_HEX = re.compile(r'[a-f0-9]{64}')
_SUFFIX = re.compile(r'(?<!\d)\d{1,2}\s*[:.,]\s*\d\s*\d\s*[0oO](?!\w)')


def _suffix_target(layout):
    # Deliberately broader than the normalizer: no quality or E/U filtering.
    words, lines = layout.get('words'), layout.get('lines')
    if not isinstance(words, list) or not words or not isinstance(lines, list) or not lines:
        return True
    if any(not isinstance(item, dict) or not isinstance(item.get('text'), str)
           or not item['text'].strip() for item in words + lines):
        return True
    try:
        width, height = float(layout['width']), float(layout['height'])
        if any(not (0 <= float(w['x0']) < float(w['x1']) <= width
                    and 0 <= float(w['y0']) < float(w['y1']) <= height) for w in words):
            return True
    except (KeyError, TypeError, ValueError):
        return True
    return any(_SUFFIX.search(item['text']) for item in words + lines)


# Selector names are part of the declaration contract. Do not silently change
# a selector's meaning: register a new version instead.
def _d9_target(layout):
    words, lines = layout.get('words'), layout.get('lines')
    if not isinstance(words,list) or not words or not isinstance(lines,list) or not lines:
        return True
    if any(not isinstance(item,dict) or not isinstance(item.get('text'),str) or not item['text'].strip()
           for item in words+lines):
        return True
    try:
        width,height=float(layout['width']),float(layout['height'])
        if any(not (0 <= float(w['x0']) < float(w['x1']) <= width
                    and 0 <= float(w['y0']) < float(w['y1']) <= height) for w in words):
            return True
    except (KeyError,TypeError,ValueError):
        return True
    # Broad lexical superset of every compact/fragment repair or new gap.
    if any(re.fullmatch(r"\d{4}0|\d{1,2}[:.,]|[:.,]\d{2}(?:0)?",w['text']) for w in words):
        return True
    # A two/three-digit pair can be fragmented text; physical ordering,
    # not text reading order, establishes a conservative candidate.
    try:
        indexed = {w['word_index']:w for w in words}
        for line in lines:
            items = sorted((indexed[i] for i in line['word_indices']), key=lambda w:float(w['x0']))
            if any(re.fullmatch(r"\d{2}",a['text']) and re.fullmatch(r"\d{3}",b['text'])
                   and float(b['x0'])-float(a['x1']) <= max(float(a['y1'])-float(a['y0']),float(b['y1'])-float(b['y0']))
                   for a,b in zip(items,items[1:])):
                return True
    except (KeyError,TypeError,ValueError):
        return True
    return False


def _uncertain_ocr_target(layout):
    """Conservative superset of every new contextual/clock OCR gap."""
    from core.events.extraction.ocr_token_evidence import malformed_reading
    words,lines=layout.get('words'),layout.get('lines')
    if not isinstance(words,list) or not words or not isinstance(lines,list) or not lines:return True
    if any(not isinstance(item,dict) or not isinstance(item.get('text'),str) or not item['text'].strip() for item in words+lines):return True
    try:
        width,height=float(layout['width']),float(layout['height'])
        if any(not (0<=float(w['x0'])<float(w['x1'])<=width and 0<=float(w['y0'])<float(w['y1'])<=height) for w in words):return True
    except (KeyError,TypeError,ValueError):return True
    for w in words:
        conf=w.get('confidence')
        if conf is not None and (not isinstance(conf,(int,float)) or not 0<=conf<=100 or conf<65):return True
        if malformed_reading(w['text']):return True
    return False


SELECTORS = {'d8.5_card_marker_zero.v1': _suffix_target, 'd9_compact_fragments.v1': _d9_target,
             'd11_uncertain_ocr_tokens.v1':_uncertain_ocr_target}


def valid_run(run):
    try:
        descriptor = {k: run[k] for k in ('parser_version','code_fingerprint','calendar_year','engines')}
        return (run.get('status') == 'complete' and bool(run.get('run_id'))
                and isinstance(run['config'], dict)
                and _HEX.fullmatch(run['code_fingerprint']) is not None
                and run['parser_fingerprint'] == fingerprint([descriptor,run['config']]))
    except (KeyError, TypeError, ValueError):
        return False


def choose_patch(declarations, prior, current):
    """Only one exact, recognized transition; no wildcard or version ranges."""
    if not valid_run(prior or {}) or not valid_run(current or {}):
        return None, 'unverified_parser_run'
    if prior['config'] != current['config'] or prior['calendar_year'] != current['calendar_year']:
        return None, 'config_or_calendar_changed'
    if not isinstance(declarations, list) or any(not isinstance(d, dict) for d in declarations):
        return None, 'invalid_patch_catalog'
    matches = [d for d in declarations if d.get('from') == prior['parser_fingerprint']
               and d.get('to') == current['parser_fingerprint']]
    if len(matches) != 1:
        return None, 'unknown_or_conflicting_patch'
    patch = matches[0]
    if (patch.get('schema') != _SCHEMA or not isinstance(patch.get('id'), str) or not patch['id']
            or not isinstance(patch.get('selector'), str) or patch['selector'] not in SELECTORS
            or patch.get('scope') not in ('page','document')
            or patch['from'] == patch['to']):
        return None, 'invalid_patch_declaration'
    return deepcopy(patch), None


def plan_document(*, patch, prior, current, manifest, doc, payload, row, input_dir):
    """Return page dispositions. Fail closed for any unverifiable document."""
    refs = [p.get('page_ref') for p in (doc or {}).get('pages', [])]
    def fallback(reason):
        return {'mode':'full','reason':reason,'reuse':[], 'parse':refs,'audit':[]}
    accepted, why = choose_patch([patch] if patch else [], prior, current)
    if not accepted:
        return fallback(why)
    try:
        key = doc['document_id']
        if manifest['parser'] != prior or manifest.get('storage') != 'sqlite' or not manifest['generation']:
            return fallback('unverified_manifest')
        if fingerprint(doc) != manifest['document_hashes'][key]:
            return fallback('invalid_previous_document_digest')
        digest = document_fingerprint(row, payload, input_dir)
        if prior['document_fingerprints'][key] != digest:
            return fallback('document_input_changed')
        layouts = payload['layout']['pages']
        if not isinstance(layouts,list) or not layouts:
            return fallback('missing_frozen_layout')
        by_no = {int(p['page_no']):p for p in layouts}
        pages = doc['pages']
        if (len(by_no) != len(layouts) or len(pages) != len(by_no)
                or set(by_no) != set(range(1, int(payload['document']['page_count'])+1))
                or {int(p['page_record']['page_no']) for p in pages} != set(by_no)):
            return fallback('incomplete_page_coverage')
        audit = []
        reuse, targets = [], []
        for page in pages:
            ref, record = page['page_ref'], page['page_record']
            number = int(record['page_no']); layout = by_no[number]
            origin = record.get('parser_run', {})
            if (ref != f'{key}#p{number}' or not origin.get('run_id')
                    or origin.get('parser_version') != prior['parser_version']
                    or origin.get('parser_fingerprint') != prior['parser_fingerprint']):
                return fallback('unknown_or_mixed_page_origin')
            if page['diagnostics']['layout_revision'] != fingerprint(layout):
                return fallback('layout_revision_mismatch')
            if not complete(page):
                reason = 'incomplete_page_retried'
            elif (page['diagnostics'].get('uncertain') or page['diagnostics'].get('geometry_issues')
                  or SELECTORS[accepted['selector']](layout)):
                reason = 'selector_target_or_unknown'
            else:
                reason = None
            if reason:
                targets.append(ref)
            else:
                reuse.append(ref)
            audit.append({'page_ref':ref,'origin_parser_fingerprint':origin['parser_fingerprint'],
                          'origin_run_id':origin['run_id'],'target_parser_fingerprint':current['parser_fingerprint'],
                          'layout_revision':page['diagnostics']['layout_revision'],
                          'decision':'parse' if reason else 'reuse','reason':reason or 'selector_no_match',
                          'patch_id':accepted['id']})
        if accepted['scope'] == 'document' and targets:
            for item in audit:
                if item['decision'] == 'reuse':
                    item.update(decision='parse',reason='document_context_dependency')
            targets, reuse = refs, []
        return {'mode':'partial' if targets and reuse else 'full' if targets else 'reuse_document',
                'reason':'declared_patch','reuse':reuse,'parse':targets,'audit':audit,
                'input_fingerprint':digest,'previous_document_digest':manifest['document_hashes'][key],
                'patch_digest':fingerprint(accepted)}
    except (KeyError,TypeError,ValueError,AttributeError):
        return fallback('missing_or_invalid_document_evidence')


class CompatibilityPreviousDocument(PreviousDocument):
    """Adapter for the existing verified page-retention path (no fake run IDs)."""
    def __init__(self, doc, plan):
        selected = set(plan['reuse'])
        filtered = deepcopy(doc)
        filtered['pages'] = [p for p in filtered['pages'] if p['page_ref'] in selected]
        super().__init__(filtered, plan['input_fingerprint'])
