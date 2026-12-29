"""Conservative, explicit parser patch compatibility against sealed inputs.

No selector may approve a different input, config, calendar or unknown origin.
Selectors return True when a page must be parsed; unknown evidence is a hit.
"""
from copy import deepcopy
from datetime import datetime
import re
import math
from core.pipeline.fingerprints import fingerprint
from core.events.extraction.versioning import document_fingerprint
from core.events.extraction.parsers.weekday_short_date import impact_layout as _weekday_short_date_target
from core.events.extraction.parsers.weekday_only_grid import (
    strict_impact_layout as _weekday_only_grid_target, impact_layout as _weekday_context_target,
)
from core.semantic.direct_parse import PreviousDocument, complete, columns
from core.events.extraction.selective_pages import retained_page
from core.events.extraction.writers import PAGE_COLUMNS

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


def _delimited_punch_target(layout):
    from core.events.extraction.parsers.delimited_punches import grid_labels, target_pattern, wrapped_shape

    words, lines = layout.get("words"), layout.get("lines")
    if not isinstance(words, list) or not words or not isinstance(lines, list) or not lines:
        return True
    try:
        width, height = float(layout["width"]), float(layout["height"])
        if any(not isinstance(w["text"], str) or not
               (0 <= float(w["x0"]) < float(w["x1"]) <= width
                and 0 <= float(w["y0"]) < float(w["y1"]) <= height) for w in words):
            return True
        indexed = {int(w["word_index"]): w for w in words}
        if len(indexed) != len(words) or any(not isinstance(line["word_indices"], list) for line in lines):
            return True
        ordered = [sorted((indexed[int(i)] for i in line["word_indices"]),
                          key=lambda w: float(w["x0"])) for line in lines]
    except (KeyError, TypeError, ValueError, OverflowError):
        return True
    if not any(grid_labels(row) for row in ordered):
        return False
    # Ignore eligibility, geometry and page quality. READY pages with either
    # candidate shape or a possible new gap must reach the production parser.
    return (any(target_pattern(w["text"]) for w in words)
            or any(wrapped_shape(row) for row in ordered))


LECCO_SELECTORS = frozenset({
    "lecco_delimited_punches.v1", "d11_lecco_delimited_punches.v1",
    "lecco_continuation_day.v1", "d11_lecco_continuation_day.v1",
})
DATE_SELECTORS = frozenset({
    "continuation_hour_as_day.v1", "lecco_continuation_day.v1", "d11_lecco_continuation_day.v1",
})
SHORT_DATE_SELECTORS = frozenset({
    "short_date_cartellino.v1", "continuation_short_date.v1", "lecco_continuation_short_date.v1",
    "d11_lecco_continuation_short_date.v1",
})
DATE_SELECTORS = DATE_SELECTORS | (SHORT_DATE_SELECTORS - {"short_date_cartellino.v1"})
EXTRA_O_SELECTORS = frozenset({"explicit_extra_o.v1", "d11_lecco_continuation_short_date_extra_o.v1"})
DATE_SELECTORS = DATE_SELECTORS | (EXTRA_O_SELECTORS - {"explicit_extra_o.v1"})
WEEKDAY_SHORT_DATE_SELECTORS = frozenset({"weekday_short_date_columns.v1", "d11_lecco_continuation_short_date_extra_o_weekday.v1"})
DATE_SELECTORS = DATE_SELECTORS | (WEEKDAY_SHORT_DATE_SELECTORS - {"weekday_short_date_columns.v1"})
WEEKDAY_ONLY_GRID_SELECTORS = frozenset({"weekday_only_grid.v1", "weekday_only_grid.v2", "d11_lecco_continuation_short_date_extra_o_weekday_grid.v1"})
CALENDAR_FOOTER_SELECTORS = frozenset({"calendar_footer_scope.v1"})
ADDITION_SELECTORS = SHORT_DATE_SELECTORS | EXTRA_O_SELECTORS | WEEKDAY_SHORT_DATE_SELECTORS | WEEKDAY_ONLY_GRID_SELECTORS | CALENDAR_FOOTER_SELECTORS | {"approved_clipped_day_lane.v1", "approved_regional_evidence.v1", "approved_visual_literal.v1"}
PRESERVE_EVENT_SELECTORS = LECCO_SELECTORS | DATE_SELECTORS | ADDITION_SELECTORS


def _continuation_day_target(layout):
    """Conservative superset of every clock-first day decision."""
    from core.events.extraction.parsers.structural_rows import explicit_clock_prefix

    words, lines = layout.get("words"), layout.get("lines")
    if not isinstance(words, list) or not words or not isinstance(lines, list) or not lines:
        return True
    try:
        width, height = float(layout["width"]), float(layout["height"])
        if any(not isinstance(w["text"], str) or not
               (0 <= float(w["x0"]) < float(w["x1"]) <= width
                and 0 <= float(w["y0"]) < float(w["y1"]) <= height) for w in words):
            return True
        indexed = {int(w["word_index"]): w for w in words}
        if len(indexed) != len(words) or any(not isinstance(line["word_indices"], list)
                                             or not isinstance(line["text"], str) for line in lines):
            return True
        for line in lines:
            if explicit_clock_prefix(line["text"]):
                return True
            ordered = sorted((indexed[int(i)] for i in line["word_indices"]), key=lambda w:float(w["x0"]))
            if explicit_clock_prefix(" ".join(w["text"] for w in ordered)):
                return True
    except (KeyError, TypeError, ValueError, OverflowError):
        return True
    return False


def _short_date_target(layout):
    """All short day/month parenthesized rows, not just admitted tables."""
    from core.events.extraction.parsers.short_date_rows import SHORT_DAY
    words, lines = layout.get("words"), layout.get("lines")
    if not isinstance(words,list) or not words or not isinstance(lines,list) or not lines:
        return True
    try:
        width,height=float(layout['width']),float(layout['height'])
        if any(not isinstance(w['text'],str) or not (0<=float(w['x0'])<float(w['x1'])<=width
                and 0<=float(w['y0'])<float(w['y1'])<=height) for w in words):
            return True
        indexed={int(w['word_index']):w for w in words}
        if len(indexed)!=len(words):
            return True
        for line in lines:
            if SHORT_DAY.match(line['text']):
                return True
            ordered=sorted((indexed[int(i)] for i in line['word_indices']), key=lambda w:float(w['x0']))
            if SHORT_DAY.match(' '.join(w['text'] for w in ordered)):
                return True
    except (KeyError,TypeError,ValueError,OverflowError):
        return True
    return False


def _continuation_short_date_target(layout):
    return _continuation_day_target(layout) or _short_date_target(layout)


def _lecco_continuation_short_date_target(layout):
    return _delimited_punch_target(layout) or _continuation_short_date_target(layout)


def _d11_lecco_continuation_short_date_target(layout):
    return _uncertain_ocr_target(layout) or _lecco_continuation_short_date_target(layout)


def _lecco_continuation_target(layout):
    return _delimited_punch_target(layout) or _continuation_day_target(layout)


def _d11_lecco_continuation_target(layout):
    return _uncertain_ocr_target(layout) or _lecco_continuation_target(layout)


def _d11_lecco_target(layout):
    # The direct D9 declaration covers both changes against the original
    # sealed snapshot. It never treats retained 1.1.5 pages as 1.1.6.
    return _uncertain_ocr_target(layout) or _delimited_punch_target(layout)


def _extra_o_target(layout):
    """All raw tokens of the repaired family, including READY and high confidence."""
    from core.events.extraction.parsers.explicit_punches import _EXTRA_O
    words = layout.get("words")
    if not isinstance(words, list) or not words:
        return True
    if any(not isinstance(w, dict) or not isinstance(w.get("text"), str) for w in words):
        return True
    return any(_EXTRA_O.fullmatch(w["text"]) for w in words)


def _d11_lecco_continuation_short_date_extra_o_target(layout):
    return _d11_lecco_continuation_short_date_target(layout) or _extra_o_target(layout)

def _d11_lecco_continuation_short_date_extra_o_weekday_target(layout):
    return _d11_lecco_continuation_short_date_extra_o_target(layout) or _weekday_short_date_target(layout)


def _d11_lecco_continuation_short_date_extra_o_weekday_grid_target(layout):
    return _d11_lecco_continuation_short_date_extra_o_weekday_target(layout) or _weekday_only_grid_target(layout)


_CALENDAR_FOOTER_DAY=re.compile(r'0?[1-9]|[12]\d|3[01]')
_CALENDAR_FOOTER_HEADER=re.compile(r'^\s*(?:giorn[oi]|gg|data)\s+timbrature\b',re.I)

def _calendar_footer_target(layout):
 words,lines=layout.get('words'),layout.get('lines')
 if not isinstance(words,list) or not words or not isinstance(lines,list) or not lines:return True
 try:
  W,H=float(layout['width']),float(layout['height']);idx={int(w['word_index']):w for w in words}
  if len(idx)!=len(words)or any(not isinstance(w['text'],str) for w in words):return True
  def clean(w):return w['text'].strip().strip('!|').strip()
  def numeric(w):return _CALENDAR_FOOTER_DAY.fullmatch(clean(w)) is not None
  def valid(w):
   try:return 0<=float(w['x0'])<float(w['x1'])<=W and 0<=float(w['y0'])<float(w['y1'])<=H and math.isfinite(W)and math.isfinite(H)
   except (ValueError,TypeError,KeyError,OverflowError):return False
  headers=[];potential=[];all_days=set()
  for line in lines:
   if not isinstance(line['text'],str)or not isinstance(line['word_indices'],list):return True
   ws=[idx[int(i)]for i in line['word_indices']]
   tokens={w['text'].strip().lower() for w in ws}
   if tokens.intersection({'giorno','giorni','gg','data'}) and any(re.match(r'^timbrature\b',t) for t in tokens):headers.append(ws)
   nums=[int(clean(w))for w in ws if numeric(w)]
   if nums:potential.append(ws);all_days.update(nums)
  # Lexical impossibility is decisive even if unrelated geometry is unknown.
  # Full calendar and later tail imply >=29 numeric rows and literal 1..28.
  if not headers or len(potential)<29 or not set(range(1,29))<=all_days:return False
  if any(not all(valid(w)for w in ws)for ws in headers+potential):return True
  has_header=any(_CALENDAR_FOOTER_HEADER.match(' '.join(w['text']for w in sorted(ws,key=lambda w:float(w['x0']))))for ws in headers)
  days=[]
  for ws in potential:
   first=next((w for w in sorted(ws,key=lambda w:float(w['x0'])) if not re.fullmatch(r'[!|]+',w['text'].strip())),None)
   if first and numeric(first):days.append((min(float(w['y0'])for w in ws),int(clean(first))))
  days.sort(key=lambda t:t[0]);values=[v for _,v in days]
  return has_header and set(range(1,29))<=set(values) and len(values)>=29 and any(a>=b for a,b in zip(values,values[1:]))
 except (KeyError,TypeError,ValueError,OverflowError):return True


def _approved_clipped_day_lane_target(layout):
    # Broad impact selector only; never grants an operation approval.
    from core.tools.clipped_day_lane_salvage import propose
    try:
        return propose(layout) is not None
    except (ValueError,TypeError,KeyError,IndexError,OverflowError):
        return True


def _printed_lane_target(layout):
    if _weekday_context_target(layout):
        return True
    return any(w["text"].casefold() in {"timbrature", "data"} for w in layout["words"])


SELECTORS = {'printed_punch_lanes.v1': _printed_lane_target,
             'approved_visual_literal.v1': lambda layout: True,  # explicit approval only; all other pages held
             'approved_regional_evidence.v1': _approved_clipped_day_lane_target,
             'approved_clipped_day_lane.v1': _approved_clipped_day_lane_target,
             'calendar_footer_scope.v1': _calendar_footer_target,
             'weekday_only_grid.v2': _weekday_context_target,
             'weekday_only_grid.v1': _weekday_only_grid_target,
             'd11_lecco_continuation_short_date_extra_o_weekday_grid.v1': _d11_lecco_continuation_short_date_extra_o_weekday_grid_target,
             'weekday_short_date_columns.v1': _weekday_short_date_target,
             'd11_lecco_continuation_short_date_extra_o_weekday.v1': _d11_lecco_continuation_short_date_extra_o_weekday_target, 'd8.5_card_marker_zero.v1': _suffix_target, 'd9_compact_fragments.v1': _d9_target,
             'd11_uncertain_ocr_tokens.v1':_uncertain_ocr_target,
             'lecco_delimited_punches.v1': _delimited_punch_target,
             'd11_lecco_delimited_punches.v1': _d11_lecco_target,
             'continuation_hour_as_day.v1': _continuation_day_target,
             'lecco_continuation_day.v1': _lecco_continuation_target,
             'd11_lecco_continuation_day.v1': _d11_lecco_continuation_target,
             'short_date_cartellino.v1': _short_date_target,
             'continuation_short_date.v1': _continuation_short_date_target,
             'lecco_continuation_short_date.v1': _lecco_continuation_short_date_target,
             'd11_lecco_continuation_short_date.v1': _d11_lecco_continuation_short_date_target,
             'explicit_extra_o.v1': _extra_o_target,
             'd11_lecco_continuation_short_date_extra_o.v1': _d11_lecco_continuation_short_date_extra_o_target}


def valid_run(run):
    try:
        descriptor = {k: run[k] for k in ('parser_version','code_fingerprint','calendar_year','engines')}
        return (run.get('status') == 'complete' and bool(run.get('run_id'))
                and isinstance(run['config'], dict)
                and _HEX.fullmatch(run['code_fingerprint']) is not None
                and run['parser_fingerprint'] == fingerprint([descriptor,run['config']]))
    except (KeyError, TypeError, ValueError):
        return False


def _is_digest(value):
    return isinstance(value, str) and _HEX.fullmatch(value) is not None


def _valid_date_changes(changes):
    """Permit only named, source-bound clock identities with an exact date transition."""
    if not isinstance(changes, dict) or not changes:
        return False
    for ref, page in changes.items():
        if (not isinstance(ref, str) or '#p' not in ref or not isinstance(page, dict)
                or set(page) != {'source_digest', 'layout_revision', 'events'}
                or not all(_is_digest(page[k]) for k in ('source_digest', 'layout_revision'))
                or not isinstance(page['events'], dict) or not page['events']):
            return False
        for ident, proof in page['events'].items():
            if (not isinstance(ident, str) or not ident.startswith('event:')
                    or not _is_digest(ident[6:]) or not isinstance(proof, dict)
                    or set(proof) != {'old_ts', 'new_ts', 'time', 'direction', 'anchor_digest'}
                    or not _is_digest(proof['anchor_digest']) or proof['direction'] not in ('E', 'U')
                    or not isinstance(proof['time'], str)
                    or not re.fullmatch(r'(?:[01]\d|2[0-3]):[0-5]\d|24:00', proof['time'])):
                return False
            try:
                before, after = [datetime.strptime(proof[k], '%Y-%m-%d %H:%M:%S')
                                 for k in ('old_ts', 'new_ts')]
                if (before.date() == after.date() or before.time() != after.time()
                        or proof['time'].replace('24:00', '00:00') != before.strftime('%H:%M')
                        or any(proof[k] != dt.strftime('%Y-%m-%d %H:%M:%S')
                               for k, dt in zip(('old_ts', 'new_ts'), (before, after)))):
                    return False
            except (TypeError, ValueError):
                return False
    return True


def _valid_additions(additions):
    if not isinstance(additions,dict) or not additions:
        return False
    for ref,page in additions.items():
        if (not isinstance(ref,str) or '#p' not in ref or not isinstance(page,dict)
                or set(page)!={'source_digest','layout_revision','events'}
                or not all(_is_digest(page[k]) for k in ('source_digest','layout_revision'))
                or not isinstance(page['events'],dict) or not page['events']):
            return False
        for ident,proof in page['events'].items():
            if (not isinstance(ident,str) or not ident.startswith('event:') or not _is_digest(ident[6:])
                    or not isinstance(proof,dict) or set(proof)!={'new_ts','time','direction','anchor_digest'}
                    or not _is_digest(proof['anchor_digest']) or proof['direction'] not in ('E','U')
                    or not isinstance(proof['time'],str)
                    or not re.fullmatch(r'(?:[01]\d|2[0-3]):[0-5]\d|24:00',proof['time'])):
                return False
            try:
                stamp=datetime.strptime(proof['new_ts'],'%Y-%m-%d %H:%M:%S')
                if (stamp.strftime('%Y-%m-%d %H:%M:%S')!=proof['new_ts']
                        or stamp.strftime('%H:%M')!=proof['time'].replace('24:00','00:00')):
                    return False
            except (TypeError,ValueError):
                return False
    return True


def valid_hold(hold):
    """Explicit deferral and exact approved changes, never unrestricted replacement."""
    required = {'generation', 'workspace_revision', 'pages', 'expected_ready_added'}
    if (not isinstance(hold, dict) or not required <= hold.keys()
            or set(hold) - required - {'date_changes','additions'}
            or not isinstance(hold['generation'], str) or not hold['generation']
            or type(hold['workspace_revision']) is not int or hold['workspace_revision'] < 0
            or type(hold['expected_ready_added']) is not int or hold['expected_ready_added'] < 0
            or not isinstance(hold['pages'], dict)
            or not hold['pages'] and not hold.get('date_changes') and hold['expected_ready_added'] == 0):
        return False
    if 'date_changes' in hold and (not _valid_date_changes(hold['date_changes'])
                                  or set(hold['pages']) & set(hold['date_changes'])):
        return False
    if 'additions' in hold and (not _valid_additions(hold['additions'])
            or set(hold['pages']) & set(hold['additions'])
            or sum(len(p['events']) for p in hold['additions'].values()) != hold['expected_ready_added']):
        return False
    if any(set(hold.get('date_changes',{}).get(ref,{}).get('events',{})) & set(p['events'])
           for ref,p in hold.get('additions',{}).items()):
        return False
    return all(isinstance(ref, str) and '#p' in ref and isinstance(proof, dict)
               and set(proof) == {'layout_revision', 'page_digest', 'reason'}
               and proof['reason'] == 'effective_identity_not_migrated'
               and all(_is_digest(proof[k]) for k in ('layout_revision', 'page_digest'))
               for ref, proof in hold['pages'].items())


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
            or patch['from'] == patch['to']
            or ('hold' in patch and (patch['scope'] != 'page' or patch['selector'] not in PRESERVE_EVENT_SELECTORS
                                     or not valid_hold(patch['hold'])
                                     or ('date_changes' in patch['hold'] and patch['selector'] not in DATE_SELECTORS)
                                     or ('additions' in patch['hold'] and patch['selector'] not in ADDITION_SELECTORS)
                                     or (patch['selector'] in ADDITION_SELECTORS and patch['hold']['expected_ready_added']>0
                                         and 'additions' not in patch['hold'])))):
        return None, 'invalid_patch_declaration'
    return deepcopy(patch), None


def plan_document(*, patch, prior, current, manifest, doc, payload, row, input_dir, allow_mixed_hold=False):
    """Return page dispositions. Fail closed for any unverifiable document."""
    refs = [p.get('page_ref') for p in (doc or {}).get('pages', [])]
    def fallback(reason):
        if isinstance(patch, dict) and 'hold' in patch:
            # Never silently discard a protected transition and reparse instead.
            return {'mode':'blocked','reason':'hold_unverified:'+reason,'reuse':[], 'parse':[], 'audit':[]}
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
        protected = accepted.get('hold')
        if protected and protected['generation'] != manifest['generation']:
            return fallback('hold_generation_changed')
        holds = {ref: proof for ref, proof in (protected or {}).get('pages', {}).items()
                 if ref.rsplit('#p', 1)[0] == key}
        date_refs = {ref for ref in (protected or {}).get('date_changes', {}) if ref.rsplit('#p', 1)[0] == key}
        addition_refs = {ref for ref in (protected or {}).get('additions', {}) if ref.rsplit('#p', 1)[0] == key}
        if not set(holds).issubset(refs) or not date_refs.issubset(refs) or not addition_refs.issubset(refs):
            return fallback('hold_page_missing')
        scoped={}
        if allow_mixed_hold and manifest.get('scoped_parser'):
            from core.workspace.scoped_parser import scoped_page_proofs,verify_scope_manifest
            verify_scope_manifest(manifest)
            scoped=scoped_page_proofs(manifest,key)
            if set(scoped)-set(holds):
                return fallback('prior_scoped_pages_require_hold')
        audit = []
        reuse, targets, deferred = [], [], []
        for page in pages:
            ref, record = page['page_ref'], page['page_record']
            number = int(record['page_no']); layout = by_no[number]
            origin = record.get('parser_run', {})
            mixed = (origin.get('parser_version') != prior['parser_version']
                     or origin.get('parser_fingerprint') != prior['parser_fingerprint'])
            # v2 only: an explicit, byte-exact HOLD may preserve a different
            # historical origin, never claim it compatible. The authoritative
            # document digest and layout/input receipt have already been checked.
            mixed_held = (allow_mixed_hold is True and mixed and ref in holds
                          and isinstance(origin.get('parser_version'),str) and bool(origin['parser_version'])
                          and _is_digest(origin.get('parser_fingerprint')) and bool(origin.get('run_id')))
            if (ref != f'{key}#p{number}' or not origin.get('run_id') or (mixed and not mixed_held)):
                return fallback('unknown_or_mixed_page_origin')
            previous_scope=scoped.get(ref)
            if previous_scope:
                expected=previous_scope['run']
                if any(origin.get(k)!=expected.get(k) for k in ('parser_version','parser_fingerprint','run_id')):
                    return fallback('prior_scoped_page_origin_changed')
            if page['diagnostics']['layout_revision'] != fingerprint(layout):
                derived=(previous_scope or {}).get('derived_page',{})
                if not (ref in holds and derived.get('ref')==ref
                        and derived.get('old_layout_sha256')==fingerprint(layout)
                        and derived.get('new_layout_sha256')==page['diagnostics']['layout_revision']
                        and derived.get('source_sha256')==page['integration_context']['page'].get('source_digest')):
                    return fallback('layout_revision_mismatch')
            if not complete(page):
                reason = 'incomplete_page_retried'
            elif (page['diagnostics'].get('uncertain') or page['diagnostics'].get('geometry_issues')
                  or SELECTORS[accepted['selector']](layout)):
                reason = 'selector_target_or_unknown'
            else:
                reason = None
            if ref in date_refs:
                date_proof = protected['date_changes'][ref]
                if (not reason or date_proof['source_digest'] != page['integration_context']['page'].get('source_digest')
                        or date_proof['layout_revision'] != page['diagnostics']['layout_revision']):
                    return fallback('date_change_page_proof_changed')
            if ref in addition_refs:
                addition = protected['additions'][ref]
                if (not reason or addition['source_digest'] != page['integration_context']['page'].get('source_digest')
                        or addition['layout_revision'] != page['diagnostics']['layout_revision']):
                    return fallback('addition_page_proof_changed')
            if ref in holds:
                proof = holds[ref]
                if ((not reason and not mixed_held and not previous_scope) or proof['layout_revision'] != page['diagnostics']['layout_revision']
                        or proof['page_digest'] != fingerprint(page)):
                    return fallback('hold_page_proof_changed')
                deferred.append(ref)
                decision, audit_reason = 'hold', proof['reason']
            elif reason:
                targets.append(ref)
                decision, audit_reason = 'parse', reason
            else:
                reuse.append(ref)
                decision, audit_reason = 'reuse', 'selector_no_match'
            audit.append({'page_ref':ref,'origin_parser_fingerprint':origin['parser_fingerprint'],
                          'origin_run_id':origin['run_id'],'target_parser_fingerprint':current['parser_fingerprint'],
                          'layout_revision':page['diagnostics']['layout_revision'],
                          'decision':decision,'reason':audit_reason,
                          'patch_id':accepted['id']})
        if accepted['scope'] == 'document' and targets:
            for item in audit:
                if item['decision'] == 'reuse':
                    item.update(decision='parse',reason='document_context_dependency')
            targets, reuse = refs, []
        return {'mode':'partial' if targets and (reuse or deferred) else 'full' if targets else 'hold_document' if deferred else 'reuse_document',
                'reason':'declared_patch','reuse':reuse,'parse':targets,'audit':audit,
                **({'hold': deferred, 'hold_page_proofs': holds} if protected else {}),
                'input_fingerprint':digest,'previous_document_digest':manifest['document_hashes'][key],
                'patch_digest':fingerprint(accepted)}
    except (KeyError,TypeError,ValueError,AttributeError):
        return fallback('missing_or_invalid_document_evidence')


def retain_unchanged_events(previous, current, offset):
    """Keep the exact entity expected by a sealed manual correction."""
    def events(doc):
        for page in doc["pages"]:
            for index, entity in enumerate(page["entities"]):
                if entity["type"] == "event":
                    yield page, index, entity

    def evidence(entity):
        value = {k: v for k, v in entity["value"].items() if k != "_semantic_order"}
        return {**entity, "provenance": None, "value": value}

    old = {event["id"]: event for _, _, event in events(previous)}
    orders = [event["value"].get("_semantic_order") for event in old.values()]
    if not orders or any(not isinstance(order, int) or order >> 32 != offset >> 32 for order in orders):
        return
    next_order = max(orders) + 1
    for page, index, event in events(current):
        original = old.get(event["id"])
        # JSON canonicalization accepts equivalent in-memory tuple/list anchors.
        if original and fingerprint(evidence(event)) == fingerprint(evidence(original)):
            page["entities"][index] = deepcopy(original)
        else:
            event["value"]["_semantic_order"] = next_order
            next_order += 1


class CompatibilityPreviousDocument(PreviousDocument):
    """Adapter for the existing verified page-retention path (no fake run IDs)."""
    def __init__(self, doc, plan, *, retain_event_evidence=False):
        self.hold_proofs = plan.get('hold_page_proofs', {})
        selected = set(plan['reuse']) | set(plan.get('hold', []))
        filtered = deepcopy(doc)
        filtered['pages'] = [p for p in filtered['pages'] if p['page_ref'] in selected]
        super().__init__(filtered, plan['input_fingerprint'])
        self.previous_entities = doc if retain_event_evidence else None

    def for_document(self, key, digest):
        retained, origins = super().for_document(key, digest)
        if not self.hold_proofs:
            return retained, origins
        if digest != self.digest or key != self.doc['document_id']:
            raise ValueError('Protected page input changed')
        for page in self.doc['pages']:
            ref = page['page_ref']
            if ref not in self.hold_proofs:
                continue
            if fingerprint(page) != self.hold_proofs[ref]['page_digest']:
                raise ValueError('Protected page digest changed')
            # The normal retention adapter requires COMPLETE; an explicit HOLD
            # preserves even incomplete published evidence and open parser gaps.
            if ref not in origins:
                row = columns(page['page_record'], PAGE_COLUMNS)
                row['quality_state'] = page['quality'].get('documentary_state', row['quality_state'])
                review_required = str(row['review_required']).lower() == 'true'
                record = retained_page(row, dict(page['diagnostics']), page['integration_context']['protected_events'])
                record['page']['review_required'] = review_required
                retained[int(row['page_no'])] = record
                origins[ref] = page['page_record']['parser_run']['run_id']
                self.kept[ref] = page
        if not set(self.hold_proofs).issubset(origins):
            raise ValueError('Protected page not retained')
        return retained, origins

    def restore(self, doc, order, offset):
        super().restore(doc, order, offset)
        if self.previous_entities:
            retain_unchanged_events(self.previous_entities, doc, offset)
        actual = {p['page_ref']: fingerprint(p) for p in doc['pages'] if p['page_ref'] in self.hold_proofs}
        if actual != {ref: proof['page_digest'] for ref, proof in self.hold_proofs.items()}:
            raise ValueError('Protected page changed during reconstruction')
