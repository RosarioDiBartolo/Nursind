"""Source-bound diagnostic supplement; no gold admission or Workspace mutation."""

import argparse
from collections import Counter, defaultdict
import csv
from datetime import date
import hashlib
import json
import logging
from pathlib import Path
import re
import time

from _bootstrap import bootstrap
bootstrap()
from core.drive.logging_utils import setup_logging

LOG = logging.getLogger(__name__)
SCHEMA = 'nursind.pipeline_audit.diagnostic_supplement.v1'
EXPOSURE = 'DEVELOPMENT_EXPOSED'
COD_FILES = {'diagnostica.json', 'effective_da_verificare.csv', 'esposizione.json',
             'misure.json', 'observations.json', 'pagine.csv', 'priorita.csv',
             'report.md', 'timbrature.csv'}
MODEL_FILES = {'diagnostica.json', 'luna.observations.json', 'misure.json', 'pagine.csv',
               'protocollo.json', 'report.md', 'terra.observations.json', 'timbrature.csv'}
MODELS = {'luna': 'gpt-6-luna', 'terra': 'gpt-6.1-terra'}
CATALOG = {
    'DIAG_ATTENDANCE_IN_SUMMARY': 'summary classification with complete distinct E/U readings',
    'DIAG_DAY_DECADE_CONFLICT': 'same month, clock, direction and day last digit but different day tens',
    'DIAG_PERIOD_UNPROVED': 'reading explicitly lacks month/year',
    'DIAG_CONTINUATION_DATE_UNPROVED': 'date proposed from previous page, not printed on this row',
    'DIAG_MARKER_UNRESOLVED': 'qualified literal, or model marker reservation',
    'DIAG_CLOCK_DIGIT_UNCLEAR': 'reading explicitly uncertain',
    'DIAG_MIDNIGHT_BOUNDARY': 'reading explicitly marked as midnight boundary',
    'DIAG_MODEL_DISAGREEMENT': 'nonidentical complete literal multisets on subset',
    'DIAG_ROTATION_FRAME_UNATTESTED': 'additional clockwise rotation, no independent normalized frame proof',
}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(value):
    return hashlib.sha256(value).hexdigest()


def seal(value):
    return digest(json.dumps(value, sort_keys=True, ensure_ascii=False,
                             separators=(',', ':')).encode())


def verified_packet(directory, expected):
    manifest = (directory / 'SHA256SUMS.txt').read_bytes()
    files = {}
    hashes = {}
    for line in manifest.decode('utf-8-sig').splitlines():
        sha, name = line.split(maxsplit=1)
        require(name in expected and name not in files and re.fullmatch('[0-9a-f]{64}', sha),
                'manifest unexpected or duplicate entry')
        raw = (directory / name).read_bytes()
        require(digest(raw) == sha, f'checksum mismatch: {name}')
        files[name] = raw
        hashes[name] = sha
    require(set(files) == expected, 'manifest incomplete')
    return files, {'manifest_sha256': digest(manifest), 'files': hashes}


def load(files, name):
    return json.loads(files[name])


def csv_rows(files, name):
    return list(csv.DictReader(files[name].decode('utf-8-sig').splitlines(), delimiter=';'))


def key(row):
    d, t, direction = (row.get(k) for k in ('date', 'time', 'direction'))
    if not d or not t or direction not in ('E', 'U'):
        return None
    try:
        if date.fromisoformat(d).isoformat() != d:
            return None
    except ValueError:
        return None
    if not re.fullmatch(r'(?:[01][0-9]|2[0-3]):[0-5][0-9]', t):
        return None
    return d, t, direction


def compare(reference, missing, model_rows):
    """Literal comparison is multiset arithmetic, not truth scoring."""
    full = Counter(k for r in model_rows if (k := key(r)) is not None)
    clean = Counter(k for r in model_rows if r['low'] == 'False' and
                    r['marker'] == 'False' and (k := key(r)) is not None)
    return {
        'matches': reference & full, 'matches_without_reservation': reference & clean,
        'missing_effective_matches': missing & full,
        'missing_effective_matches_without_reservation': missing & clean,
        'reference_absent_in_model': reference - full,
        'model_extra_vs_reference': full - reference,
    }


def serialized(counter):
    return [dict(date=k[0], time=k[1], direction=k[2], multiplicity=n)
            for k, n in sorted(counter.items())]


def identify_pages(cod, models, revision):
    doc, exposure, protocol = (load(cod, 'diagnostica.json'),
                               load(cod, 'esposizione.json'), load(models, 'protocollo.json'))
    require(doc['revision'] == exposure['revision'] == protocol['revision'] == revision
            and doc['publication'] == 'none', 'snapshot revision or publication mismatch')
    cases = {p['case']: p for p in doc['cases']}
    ex = {r['sample_id'].removeprefix('P'): r for r in exposure['records']}
    require(len(cases) == len(doc['cases']) == len(ex) == len(exposure['records']) == 50
            and set(cases) == set(ex), 'Codex cohort mismatch')
    require(len({(p['lot'], p['page_ref']) for p in cases.values()}) == 50
            and len({(p['source_digest'], p['page_no']) for p in cases.values()}) == 50,
            'duplicate Codex page identity')
    subset = {r['case']: r for r in protocol['inputs']}
    require(len(subset) == len(protocol['inputs']) == 10 and set(subset) < set(cases),
            'protocol not exact ten-page subset')
    for sid, p in cases.items():
        e = ex[sid]
        require(e['ref'] == p['page_ref'] and e['exposure'] == EXPOSURE and all(
            e[k] == p[k] for k in ('source_digest', 'page_no', 'layout_revision')),
            'exposure identity mismatch')
        if sid in subset:
            q = subset[sid]
            require(q['sha'] == p['source_digest'] and q['page'] == p['page_no'],
                    'protocol identity mismatch')
        for field in ('source_digest', 'layout_revision', 'detail_sha', 'parsed_sha', 'revision'):
            require(isinstance(p[field], str) and re.fullmatch('[0-9a-f]{64}', p[field]),
                    'invalid identity digest')
    # Observation packets are only historical projections; never import them.
    for files, filename, want in [(cod, 'observations.json', set(cases))] + [
        (models, f'{model}.observations.json', set(subset)) for model in MODELS
    ]:
        packet = load(files, filename)
        pages = {p['page_ref']: p for p in packet['pages']}
        require(packet['schema'] == 'nursind.observations.v2' and
                len(pages) == len(packet['pages']) == len(want), 'observation packet mismatch')
        for sid in want:
            p = cases[sid]
            q = pages.get(p['page_ref'], {})
            require(q.get('source_digest') == p['source_digest'] and
                    q.get('revision') == p['revision'], 'observation source/revision mismatch')
    responses = {}
    for row in load(models, 'diagnostica.json'):
        model = row['metrics']['modello']
        sid = row['case']
        require(sid in subset and model in MODELS and row['model'] == MODELS[model]
                and (sid, model) not in responses and row['codex_reference'] == cases[sid]['readings']
                and row['parsed_n'] == cases[sid]['parsed_n']
                and row['effective_n'] == cases[sid]['effective_n'], 'model response lineage mismatch')
        responses[sid, model] = row
    require(set(responses) == {(sid, m) for sid in subset for m in MODELS},
            'incomplete model response scope')
    for sid in subset:
        require(responses[sid, 'terra']['image_sha256'] == responses[sid, 'luna']['image_sha256']
                and responses[sid, 'terra']['prompt_sha256'] == responses[sid, 'luna']['prompt_sha256'],
                'unmatched model inputs')
    return cases, ex, subset, responses


def symptoms(page, readings, unmatched, comparisons, model_rows):
    """Source-bound diagnostic predicates, never a defect/cause proof."""
    out = {}
    def add(family, evidence):
        if evidence:
            out[family] = {'status': 'POTENTIAL_ONLY', 'evidence': evidence}
    full = [r for r in readings if r['status'] == 'lettura_completa']
    missing = [r for r in full if r['effective'] is False]
    if page['original_page_kind'] == 'summary' and {r['direction'] for r in full} == {'E', 'U'}:
        add('DIAG_ATTENDANCE_IN_SUMMARY', [r['index'] for r in full])
    decade = []
    for r in missing:
        k = key(r)
        for e in unmatched:
            ek = key(e)
            if (k and ek and k[0][:7] == ek[0][:7] and k[0][-1] == ek[0][-1]
                    and k[0] != ek[0] and k[1:] == ek[1:]):
                decade.append({'reading_index': r['index'], 'effective_unmatched': e})
    add('DIAG_DAY_DECADE_CONFLICT', decade)
    for status, family in [('periodo_assente', 'DIAG_PERIOD_UNPROVED'),
                           ('data_da_contesto', 'DIAG_CONTINUATION_DATE_UNPROVED'),
                           ('cifra_incerta', 'DIAG_CLOCK_DIGIT_UNCLEAR'),
                           ('confine_mezzanotte', 'DIAG_MIDNIGHT_BOUNDARY')]:
        add(family, [r['index'] for r in readings if r['status'] == status])
    add('DIAG_MARKER_UNRESOLVED', {'codex_indices': [r['index'] for r in readings if r['qualifier']],
         'model_rows': [r for r in model_rows if r['marker'] == 'True']}
         if any(r['qualifier'] for r in readings) or any(r['marker'] == 'True' for r in model_rows) else None)
    for model, comp in comparisons.items():
        if comp['reference_absent_in_model'] or comp['model_extra_vs_reference']:
            out.setdefault('DIAG_MODEL_DISAGREEMENT', {'status': 'POTENTIAL_ONLY', 'evidence': {}})
            out['DIAG_MODEL_DISAGREEMENT']['evidence'][model] = {
                k: serialized(comp[k]) for k in ('reference_absent_in_model', 'model_extra_vs_reference')}
    if page['additional_clockwise_degrees']:
        add('DIAG_ROTATION_FRAME_UNATTESTED', {'additional_clockwise_degrees':
             page['additional_clockwise_degrees']})
    return out


def build_report(cod, models, revision):
    cases, ex, subset, responses = identify_pages(cod, models, revision)
    LOG.info('Supplement source manifests and scope verified: 50 pages, 10 paired subset')
    by_case = defaultdict(list)
    for row in csv_rows(models, 'timbrature.csv'):
        ident = row['caso'], row['modello']
        require(ident in responses and row['low'] in ('True', 'False') and
                row['marker'] in ('True', 'False'), 'model row identity or reservation invalid')
        by_case[ident].append(row)
    priorities = defaultdict(dict)
    for row in csv_rows(cod, 'priorita.csv'):
        sid = row['caso'].removeprefix('P')
        idx = int(row['indice'])
        require(sid in cases and idx not in priorities[sid], 'duplicate priority')
        priorities[sid][idx] = row
    totals, model_totals = Counter(), defaultdict(Counter)
    pages = []
    for sid, p in sorted(cases.items()):
        readings = p['readings']
        require(len({r['index'] for r in readings}) == len(readings), 'duplicate reading index')
        by_index = {r['index']: r for r in readings}
        complete = [r for r in readings if r['status'] == 'lettura_completa']
        require(all(key(r) and isinstance(r['parsed'], bool) and isinstance(r['effective'], bool)
                    for r in complete), 'invalid complete reading')
        reference = Counter(map(key, complete))
        missing = Counter(key(r) for r in complete if not r['effective'])
        priority = Counter()
        for idx, row in priorities[sid].items():
            r = by_index[idx]
            require(r['status'] == 'lettura_completa' and r['effective'] is False
                    and (row['data'], row['ora'], row['verso']) == key(r)
                    and row['pdf'] == p['source_digest'][:12] and int(row['pagina']) == p['page_no'],
                    'priority identity mismatch')
            priority[key(r)] += 1
        comparisons, paired = {}, {}
        for model in MODELS if sid in subset else ():
            model_rows = by_case[sid, model]
            response = responses[sid, model]
            comp = compare(reference, missing, model_rows)
            comparisons[model] = comp
            fields = {'coincidenze': 'matches', 'senza_riserve': 'matches_without_reservation',
                      'conferme_assenti': 'missing_effective_matches',
                      'conferme_assenti_senza_riserve': 'missing_effective_matches_without_reservation'}
            counts = {k: sum(comp[v].values()) for k, v in fields.items()}
            require(counts == {k: response['metrics'][k] for k in counts}
                    and len(model_rows) == response['metrics']['letture']
                    and sum(reference.values()) == response['metrics']['riferimento'],
                    'literal comparison disagrees with sealed response totals')
            model_totals[model].update(counts)
            paired[model] = {'model': response['model'], 'image_sha256': response['image_sha256'],
                             'prompt_sha256': response['prompt_sha256'], 'page_result': response['result'],
                             'rows': model_rows, 'comparisons': {k: serialized(v) for k, v in comp.items()}}
        terra = comparisons.get('terra', {}).get('missing_effective_matches_without_reservation', Counter())
        union = priority | terra
        totals.update({'readings': len(readings), 'complete': len(complete),
                       'missing_effective': sum(missing.values()), 'priority': sum(priority.values()),
                       'terra_without_reservation': sum(terra.values()),
                       'priority_terra_intersection': sum((priority & terra).values()),
                       'priority_terra_union': sum(union.values()),
                       'unmatched_effective': sum(r['multiplicity'] for r in p['effective_unmatched'])})
        totals.update(r['status'] for r in readings)
        identity = {k: p[k] for k in ('lot', 'page_ref', 'source_digest', 'page_no',
                    'revision', 'layout_revision', 'detail_sha', 'parsed_sha')}
        candidates = []
        for k, n in sorted(missing.items()):
            # No arbitrary mapping of an equal-valued same-page duplicate.
            group = [r for r in complete if key(r) == k]
            ambiguous = len(group) > 1
            primary = ('EFFECTIVE_REPRESENTATION_LOSS' if all(r['parsed'] for r in group)
                       else 'UNRESOLVED_OCR_OR_PARSE')
            candidates.append(dict(finding_id=seal([SCHEMA, identity, k]), primary=primary,
                confidence='POTENTIAL_ONLY', literal=dict(date=k[0], time=k[1], direction=k[2]),
                multiplicity=n, source_reading_indices=[r['index'] for r in group],
                physical_attribution='AMBIGUOUS' if ambiguous else 'NOT_INDEPENDENTLY_ATTESTED',
                priority_count=priority[k], terra_unreserved_count=terra[k],
                verification_union_count=union[k], admission='NONE',
                reservation='SOURCE_REVIEW_REQUIRED'))
        pages.append(dict(case=sid, block=p['block'], identity=identity, exposure=ex[sid],
            evidence_role='DIAGNOSTIC_NOT_GOLD', source_binding='SEALED_HISTORICAL_METADATA_ONLY',
            model_protocol=subset.get(sid), models=paired,
            page_metadata={k: p[k] for k in ('selection','delivery_state','original_page_kind',
                'prior_review','prior_document_exposure','source_rows','manual_source',
                'previous_ai_reasons','open_gap_reasons','open_gaps','ai_missing','pending_entities',
                'pdf_rotation','additional_clockwise_degrees','flags','status','priority','nota')},
            readings=readings, unmatched_effective=p['effective_unmatched'],
            findings=candidates, signatures=symptoms(p, readings, p['effective_unmatched'],
                comparisons, [r for m in MODELS for r in by_case[sid, m]])))
    return {'schema': SCHEMA, 'revision': revision, 'exposure': EXPOSURE,
            'gold_admission': False, 'population_prevalence_allowed': False,
            'physical_page_source_rechecked': False, 'publication': 'none',
            'pages': pages, 'coverage': {'codex_pages':len(cases), 'paired_subset_pages':len(subset)},
            'counts': dict(totals), 'comparison_counts': dict(model_totals),
            'signature_catalog': CATALOG,
            'signature_page_counts': dict(Counter(k for p in pages for k in p['signatures'])),
            'limitations': ['Historical source hashes cross-bound, not fresh physical PDF verification.',
                'Differences and family symptoms are candidates, never confirmed errors, omissions or causes.',
                'No arbitrary occurrence mapping, no automated import, no new holdout, no prevalence.',
                'Model coordinates and rotations are not independently attested. Do not infer date/direction.']}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--codex', type=Path, required=True)
    parser.add_argument('--models', type=Path, required=True)
    parser.add_argument('--revision', type=int, required=True)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--json', action='store_true')
    parser.add_argument('--verbose', action='store_true')
    args = parser.parse_args()
    setup_logging(verbose=args.verbose)
    start = time.monotonic()
    LOG.info('Diagnostic supplement rev=%d: verifying manifest checksums', args.revision)
    cod, cod_manifest = verified_packet(args.codex, COD_FILES)
    models, model_manifest = verified_packet(args.models, MODEL_FILES)
    report = build_report(cod, models, args.revision)
    report['lineage'] = {'codex': cod_manifest, 'models': model_manifest}
    report['id'] = seal(report)
    raw = json.dumps(report, ensure_ascii=False, indent=2).encode('utf-8')
    args.out.parent.mkdir(parents=True, exist_ok=True)
    # Never overwrite an immutable different receipt.
    if args.out.exists():
        require(args.out.read_bytes() == raw, 'existing supplement differs; choose new output')
    else:
        with args.out.open('xb') as f:
            f.write(raw)
    LOG.info('Supplement COMPLETE: 50/50 pages; elapsed %.2fs; report %s',
             time.monotonic()-start, args.out)
    print(raw.decode('utf-8') if args.json else
          f"Diagnostic supplement 50 pages (10 paired), {report['counts']['missing_effective']} "
          f"candidate differences, {report['counts']['priority_terra_union']} priority union; {args.out}")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
