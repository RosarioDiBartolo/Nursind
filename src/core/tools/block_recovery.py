"""Read-only block recovery inventory from active semantic generations."""
from collections import Counter, defaultdict
from itertools import zip_longest
from pathlib import Path
import logging
import re

from core.config import load_pipeline_config
from core.drive.io_json import load_json, write_json
from core.errors import PipelineError
from core.integration.review import select_lots
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.semantic.delivery_gaps import failures, manual_pages, page_selection
from core.semantic.event_coverage import page_coverage
from core.semantic.gap_diagnostics import classify_gaps
from core.semantic.models import CLOSED, event_pairing_status
from core.semantic.publication import manifest, read_documents
from core.tools.consegna.plan import inside

logger = logging.getLogger(__name__)
HEADER = re.compile(r'\b(?:giorn[oi]|data|gg|timbratur\w*|transiti|entrata|uscita|verso|ora|orario|giustificativ\w*|assenze|turno|lavorato|mensa|totali?|saldo|ferie|riposo|malattia)\b', re.I)


def ready_count(page):
    return sum(e['type'] == 'event' and event_pairing_status(e) == 'READY'
               for e in page['entities'])


def state(page):
    return page['page_record'].get('quality_state') or 'UNKNOWN'


def flagged(page):
    flag = page['page_record'].get('review_required')
    return state(page) not in CLOSED or str(flag).lower() in ('true', '1')


def bucket(n):
    return '0' if n == 0 else '1-4' if n < 5 else '5-15' if n < 16 else '16-35' if n < 36 else '36+'


def structure(page):
    evidence = page.get('diagnostics') or {}
    layout = page.get('integration_context', {}).get('spatial_context') or {}
    verified = bool(layout and fingerprint(layout) == (page.get('geometry') or {}).get('layout_revision'))
    signals = evidence.get('signals') or {}
    words = layout.get('words', []) if verified else []
    # These are extraction hints, not a reconstruction of extraction metadata.
    method = ('ocr_tokens' if any(w.get('confidence') is not None for w in words)
              else 'native_signal' if signals.get('native_text') else 'unknown')
    headings = set()
    for label in evidence.get('labels', ()):
        if label.get('kind') != 'summary':
            headings.update(t.lower() for t in HEADER.findall(label.get('text') or ''))
    if verified:
        for line in layout.get('lines', ())[:12]:
            headings.update(t.lower() for t in HEADER.findall(line.get('text') or ''))
    columns = tuple(c.get('direction') for c in sorted(evidence.get('columns', ()),
                    key=lambda c: c.get('center') or 0) if c.get('direction') in ('E','U'))
    width, height = layout.get('width'), layout.get('height')
    return dict(parser=page['page_record'].get('parser_id') or 'unknown',
                extraction_hint=method, layout_verified=verified,
                orientation=('landscape' if width > height else 'portrait') if verified and width and height else 'unknown',
                row_band=bucket(len(evidence.get('rows', ()))),
                word_band=bucket(len(words)),
                headings=sorted(headings), punch_columns=list(columns),
                attendance_signal=bool(signals.get('attendance_terms')),
                administrative_signal=bool(signals.get('administrative_terms')),
                table_signal=bool(signals.get('table_present') or evidence.get('inferred_tables')),
                clock_signal=bool(signals.get('clock_signals') or evidence.get('punches')),
                absence_signal=bool(evidence.get('absence_rows')))



# Native monthly reports can contain continuation pages with only accounting
# balances. A period/title alone does not establish a daily attendance table.
_BALANCE_ROW = re.compile(
    r"^\s*[A-Z][A-Z0-9]{2,9}\s+\(\s*(?P<description>.+?)\s+"
    r"(?P<a>\d{1,5}(?:[.:]\d{2})?)\s+"
    r"(?P<b>\d{1,5}(?:[.:]\d{2})?)\s+"
    r"(?P<c>\d{1,5}(?:[.:]\d{2})?)\s*$", re.I)
_BALANCE_DESCRIPTION = re.compile(
    r"\b(?:ore|permess\w*|recuper\w*|ferie|malatti\w*|festivit\w*|"
    r"assenze?|riposo|conged\w*|visita\s+medica|saldo|maternit\w*)\b", re.I)
_MONTHLY_TITLE = re.compile(r"\brilevazione\s+del\s+mese\s+di\b", re.I)
_PRINT_HEADER = re.compile(r"^\s*stampa\s+del\b", re.I)


def _balance_value(value):
    parts = re.split(r"[.:]", value)
    if len(parts) == 1:
        return int(value), 'integer'
    hours, minutes = map(int, parts)
    return (hours * 60 + minutes, 'duration') if minutes < 60 else (None, None)


def _balance_row(text):
    match = _BALANCE_ROW.fullmatch(text)
    if not match or not _BALANCE_DESCRIPTION.search(match['description']):
        return False
    a, b, c = (_balance_value(match[k]) for k in ('a', 'b', 'c'))
    return a[1] is not None and a[1] == b[1] == c[1] and a[0] - b[0] == c[0]


def summary_continuation_candidate(page):
    """High-specificity diagnostic only; not a page-classification decision.

    Require a native monthly header, no independent daily/punch evidence,
    at least two consistent balance rows, and no unknown trailing content.
    """
    from core.events.extraction.parsers.structural_rows import probable_daily_prefix, daily_table_header
    from core.events.extraction.parsers.column_punches import _header
    from core.events.extraction.parsers.common import iter_layout_lines
    from core.events.extraction.parsers.explicit_punches import explicit_signals
    evidence = page.get('diagnostics') or {}
    signals = evidence.get('signals') or {}
    if (state(page) != 'UNRECOGNIZED' or ready_count(page)
            or page['page_record'].get('source_mismatch')
            or not signals.get('native_text') or evidence.get('rows')
            or evidence.get('punches') or evidence.get('uncertain')
            or evidence.get('columns') or evidence.get('inferred_tables')):
        return False
    layout = page.get('integration_context', {}).get('spatial_context') or {}
    if (not layout or fingerprint(layout) != (page.get('geometry') or {}).get('layout_revision')
            or any(w.get('confidence') is not None for w in layout.get('words', ()))):
        return False
    lines = [line for line in iter_layout_lines({'layout': {'pages': [layout]}}) if line.text.strip()]
    if not lines or not any(_MONTHLY_TITLE.search(l.text) for l in lines[:8]) or not any(
            _PRINT_HEADER.search(l.text) for l in lines[:3]):
        return False
    if any(probable_daily_prefix(l.text) or daily_table_header(l.text) or _header(l)
           or explicit_signals(l, 1, '') for l in lines):
        return False
    # A summary code is not sufficient. Every line after the first balance
    # row must itself be a balanced accounting row or a visual separator.
    body = [i for i, line in enumerate(lines) if _balance_row(line.text)]
    if len(body) < 2 or body[0] > 12:
        return False
    return all(_balance_row(l.text) or re.fullmatch(r"[\s_\-–|=]+", l.text)
               for l in lines[body[0]:])


def page_row(parsed, effective, reviewed):
    record = parsed['page_record']
    current = effective if effective is not None else parsed
    parsed_ready, current_ready = ready_count(parsed), ready_count(current)
    gaps = classify_gaps(current, reviewed=reviewed)
    coverage = page_coverage(current)
    selected = page_selection(current, gaps, reviewed=reviewed, coverage=coverage)
    is_flagged = flagged(current)
    # This is a diagnostic worklist, not review authorization. A closed
    # page with a residual delivery issue is still visible.
    pending = bool(selected['counts'] or (is_flagged and effective is None))
    details = structure(parsed) if flagged(parsed) or pending else None
    return dict(page_ref=parsed['page_ref'], document=record.get('source_doc_json'),
                page_no=record.get('page_no'), parsed_state=state(parsed),
                current_state=state(current), parsed_ready=parsed_ready,
                current_ready=current_ready, parsed_flagged=flagged(parsed),
                current_flagged=is_flagged, recovery_pending=pending,
                ai_review_status=coverage['review_status'], ai_not_recovered=coverage['not_recovered'],
                manually_reviewed=parsed['page_ref'] in reviewed,
                delivery_counts=selected['counts'],
                gap_categories=dict(Counter(c for c, _, _ in gaps.values())),
                gap_priorities=dict(Counter(p for _, p, _ in gaps.values())),
                parser_reasons=sorted(set(filter(None, (record.get('quality_reasons') or '').split(';')))),
                family=fingerprint(details)[:16] if details is not None else None,
                structure=details,
                summary_continuation_candidate=pending and not current_ready and summary_continuation_candidate(parsed))


def summarize(rows):
    states, current_states, reasons, categories, priorities = (Counter() for _ in range(5))
    families = {}
    counts = Counter(dict.fromkeys(('pages','parsed_ready','current_ready','parsed_zero_pages',
        'current_zero_pages','parsed_flagged','current_flagged','recovery_pending',
        'pending_zero_pages','pending_unreviewed','pending_review_incomplete','pending_review_ok',
        'ai_not_recovered','documents','documents_without_ready','documents_pending',
        'summary_continuation_candidates'), 0))
    doc_ready, pending_docs = Counter(), set()
    for row in rows:
        counts['pages'] += 1
        counts['summary_continuation_candidates'] += bool(row.get('summary_continuation_candidate'))
        states[row['parsed_state']] += 1
        current_states[row['current_state']] += 1
        for field in ('parsed_ready','current_ready','parsed_flagged','current_flagged','recovery_pending','ai_not_recovered'):
            counts[field] += row[field]
        counts['parsed_zero_pages'] += not row['parsed_ready']
        counts['current_zero_pages'] += not row['current_ready']
        doc = row['document'] or row['page_ref']
        doc_ready[doc] += row['current_ready']
        if not row['recovery_pending']:
            continue
        pending_docs.add(doc)
        counts['pending_zero_pages'] += not row['current_ready']
        status = row['ai_review_status']
        counts['pending_unreviewed' if status == 'not_reviewed' else
               'pending_review_ok' if status == 'ok' else 'pending_review_incomplete'] += 1
        reasons.update(row['parser_reasons'])
        categories.update(row['gap_categories'])
        priorities.update(row['gap_priorities'])
        family = families.setdefault(row['family'], dict(family=row['family'], structure=row['structure'],
                    pages=0, zero_pages=0, summary_continuation_candidates=0, states=Counter(), reasons=Counter(), categories=Counter(), examples=[]))
        family['pages'] += 1
        family['summary_continuation_candidates'] += bool(row.get('summary_continuation_candidate'))
        family['zero_pages'] += not row['current_ready']
        family['states'][row['parsed_state']] += 1
        family['reasons'].update(row['parser_reasons'])
        family['categories'].update(row['gap_categories'])
        if len(family['examples']) < 5:
            family['examples'].append(row['page_ref'])
    counts.update(documents=len(doc_ready), documents_without_ready=sum(n == 0 for n in doc_ready.values()),
                  documents_pending=len(pending_docs))
    groups = sorted(families.values(), key=lambda f: (-f['pages'], f['family']))
    return dict(**counts, parsed_states=dict(states), current_states=dict(current_states),
                pending_parser_reasons=dict(reasons), pending_gap_categories=dict(categories),
                pending_gap_priorities=dict(priorities), families=len(groups)), groups


def audit_lot(root):
    parsed = manifest(root, 'parsed')
    effective = None
    effective_status = 'absent'
    if (root / 'effective/run_manifest.json').exists():
        candidate = manifest(root, 'effective')
        if candidate.get('parsed_generation') == parsed['generation']:
            effective, effective_status = candidate, 'aligned'
        else:
            effective_status = 'stale'
    reviewed = manual_pages(root, 'effective') if effective else frozenset()
    rows = []
    left = read_documents(root, 'parsed', parsed)
    if effective:
        right = read_documents(root, 'effective', effective)
        pairs = zip_longest(left, right)
    else:
        pairs = ((doc, None) for doc in left)
    for pdoc, edoc in pairs:
        if pdoc is None or (effective and (edoc is None or pdoc['document_id'] != edoc['document_id'])):
            raise ValueError('Inventari Parsed/Effective discordanti')
        refs = {p['page_ref']: p for p in edoc['pages']} if edoc else {}
        if edoc and set(refs) != {p['page_ref'] for p in pdoc['pages']}:
            raise ValueError('Inventari pagine Parsed/Effective discordanti')
        for page in pdoc['pages']:
            other = refs.get(page['page_ref'])
            if other and page['integration_context']['page'].get('source_digest') != other['integration_context']['page'].get('source_digest'):
                raise ValueError('Identita sorgente discordante')
            rows.append(page_row(page, other, reviewed))
    failed = failures(root)
    if manifest(root, 'parsed')['generation'] != parsed['generation'] or (
            effective and manifest(root, 'effective')['generation'] != effective['generation']):
        raise ValueError('Generazione cambiata durante la diagnostica')
    summary, groups = summarize(rows)
    summary.update(extraction_failed_files=len(failed),
                   extraction_failed_page_refs=sum(len(set(item.get('pages', ()))) for item in failed.values()))
    return dict(parsed_generation=parsed['generation'], effective_generation=effective['generation'] if effective else None,
                effective_status=effective_status, summary=summary, families=groups, pages=rows,
                extraction_failures={fid: sorted(set(item.get('pages', ()))) for fid, item in failed.items()})


def recovery_roots(run, lots=None):
    """Prefer the explicit operational inventory over directory discovery."""
    run = Path(run).resolve()
    index = run / 'indice.json'
    if not index.is_file():
        return select_lots(run, lots)
    wanted = {name.replace(chr(92), '/').rstrip('/') for name in lots} if lots else None
    roots = {}
    seen = set()
    for entry in load_json(str(index))['runs']:
        config = inside(run, entry['config'])
        name = str(entry.get('folder') or config.parent.relative_to(run).as_posix())
        name = name.replace(chr(92), '/').rstrip('/')
        if wanted is not None and name not in wanted:
            continue
        if not name or name == '.' or name in roots:
            raise ValueError(f'Identita lotto duplicata o non valida: {name}')
        root = inside(run, load_pipeline_config(config).paths.pipeline_root)
        if 'artifacts' in entry and inside(run, entry['artifacts']) != root:
            raise ValueError(f'Artifacts discordanti dal config: {name}')
        if any(root == other or root in other.parents or other in root.parents for other in seen):
            raise ValueError(f'Artefatti sovrapposti: {name}')
        roots[name] = root
        seen.add(root)
    if wanted is not None and wanted - roots.keys():
        raise ValueError(f'Lotti assenti dall\'indice: {sorted(wanted - roots.keys())}')
    if not roots:
        raise ValueError('Nessun lotto operativo nell\'indice')
    return roots


def audit_run(run, lots, out):
    run, out = Path(run).resolve(), Path(out).resolve()
    if out == run or run in out.parents or any(p.casefold() == 'artifacts' for p in out.parts):
        raise ValueError('Output obbligatoriamente esterno alla run operativa e agli artifacts')
    if out.exists():
        raise ValueError('Il report esiste gia: scegliere un nuovo percorso')
    roots = recovery_roots(run, lots)
    results, errors = {}, {}
    with progress_operation('Censimento recupero blocco', total=len(roots)) as progress:
        for lot, root in roots.items():
            progress.set_activity(lot)
            try:
                results[lot] = audit_lot(root)
                logger.info('%s | pagine=%s | recupero=%s', lot, results[lot]['summary']['pages'],
                            results[lot]['summary']['recovery_pending'])
            except (PipelineError, ValueError, KeyError, TypeError, OSError, RuntimeError) as exc:
                errors[lot] = str(exc)
                logger.error('%s | %s', lot, exc)
            finally:
                progress.advance()
        status = 'failed' if not results else 'partial' if errors else 'success'
        total, groups = summarize(dict(row, document=(lot, row['document'] or row['page_ref']),
                             page_ref=(lot, row['page_ref']))
                            for lot, result in results.items() for row in result['pages'])
        for field in ('extraction_failed_files','extraction_failed_page_refs'):
            total[field] = sum(r['summary'][field] for r in results.values())
        total['lots_by_effective_status'] = dict(Counter(r['effective_status'] for r in results.values()))
        write_json(str(out), dict(schema_version=1, status=status, run=str(run), total=total,
                                  families=groups, lots=results, errors=errors))
        progress.finish(status=status, details=f'lotti={len(results)} | errori={len(errors)}')
    # Bounded stdout: full examples and per-page records stay in the local report.
    top = [dict(family=g['family'], pages=g['pages'], zero_pages=g['zero_pages'],
                structure=g['structure'], states=dict(g['states']),
                summary_continuation_candidates=g['summary_continuation_candidates'],
                top_reasons=dict(g['reasons'].most_common(3))) for g in groups[:10]]
    return dict(status=status, total=total, top_families=top, report=str(out),
                lots={lot: dict(effective_status=result['effective_status'], **result['summary'])
                      for lot, result in results.items()}, errors=errors)
