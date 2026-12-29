"""Rank physical review candidates without granting permission or rendering documents."""
from calendar import monthrange
from collections import Counter, defaultdict
from datetime import date
from statistics import median

from core.pipeline.fingerprints import fingerprint

QUOTAS = {
    'B1': {'zero': 30, 'structure': 10, 'omissions': 10, 'control': 5},
    'B2': {'semantics': 20, 'omissions': 15, 'density': 5, 'control': 5},
}
SEMANTIC = {'low_confidence_date_or_clock', 'ambiguous_direction', 'missing_date',
            'missing_period', 'qualified_punch_semantics_unverified',
            'incompatible_source_anchor', 'ambiguous_ocr_clock_token'}


def density(pages):
    """Use a calendar-day proxy for monthly grids only, never for admission."""
    periods = defaultdict(dict)
    for page in pages:
        if page['series'] and page['month'] and page['events'] and page['state'] == 'READY':
            group = periods[page['series']]
            month = page['month']
            if month in group and group[month] != (page['sha'], page['page'], page['events']):
                group[month] = None  # split months cannot serve as full reference periods
            else:
                group[month] = (page['sha'], page['page'], page['events'])
    for page in pages:
        months = periods.get(page.pop('series'), {})
        month = page.pop('month')
        reference = [v[2]/days(k) for k, v in months.items() if k != month and v]
        page['ratio'] = (round(page['events']/days(month)/median(reference), 4)
                         if month and len(reference) >= 3 else None)


def days(month):
    d = date.fromisoformat(month+'-01')
    return monthrange(d.year, d.month)[1]


def classify(p):
    signals = set(p['signals'])
    review = p['state'] == 'REVIEW_REQUIRED'
    count = p['events']
    structure = p['no_rows'] or bool(signals & {'unrecognized_daily_row', 'missing_period'})
    gaps = p['high'] >= 3 or p['geometry'] > 0 or 'missing_event' in signals
    ratio = p['ratio']
    sparse = (ratio is not None and (ratio < .5 or ratio < .7 and (review or gaps)))
    flags = []
    if (count == 0 and (structure or review or p['grid'])) or structure or (0 < count <= 4 and review):
        flags.append('P0')
    if gaps:
        flags.append('P1')
    if sparse or 0 < count <= 4 and (review or p['grid']):
        flags.append('P2')
    if review or p['critical'] or signals & SEMANTIC:
        flags.append('P3')
    return flags


def physical_groups(pages, seed):
    groups = defaultdict(list)
    for page in pages:
        groups[page['sha'], page['page']].append(page)
    for key, aliases in groups.items():
        flags = sorted({flag for p in aliases for flag in classify(p)})
        protected = sorted({v for p in aliases for v in p['protected']})
        blocks = sorted({p['block'] for p in aliases})
        reasons = sorted({v for p in aliases for v in p['hold']})
        if any(p['aliases'] != len(aliases) for p in aliases):
            reasons.append('ALIAS_COUNT')
        if any(p['state'] not in {'READY', 'REVIEW_REQUIRED'} for p in aliases):
            reasons.append('NOT_REVIEWABLE')
        if len({p['events'] for p in aliases}) > 1:
            reasons.append('ALIAS_CONFLICT')
        choices = defaultdict(set)
        for p in aliases:
            q = choices[p['block']]
            if 'P1' in classify(p):
                q.add('omissions')
            if p['block'] == 'B1':
                if not p['events'] and 'P0' in classify(p):
                    q.add('zero')
                if p['no_rows'] or set(p['signals']) & {'unrecognized_daily_row', 'missing_period'}:
                    q.add('structure')
            else:
                if p['critical'] or set(p['signals']) & SEMANTIC:
                    q.add('semantics')
                if 'P2' in classify(p) and p['events']:
                    q.add('density')
            if not flags and p['state'] == 'READY' and p['events'] > 4:
                q.add('control')
        yield dict(id=fingerprint([seed, *key]), sha=key[0], page=key[1], blocks=blocks,
                   aliases=aliases, flags=flags or ['P4'], protected=protected, hold=reasons,
                   choices={k: sorted(v) for k,v in choices.items()}, dispatch=False)


def rank(row):
    aliases = row['aliases']
    return (not any(p['critical'] for p in aliases),
            -max(max(p['high'], p['geometry']) for p in aliases),
            -max(len(p['signals']) for p in aliases),
            not any(p['medium'] for p in aliases),
            min(p['ratio'] if p['ratio'] is not None else 2 for p in aliases), row['id'])


def select(groups, *, seed, controls=300):
    """Disjoint draft quotas and a document-separated, reproducible control reserve."""
    eligible = [r for r in groups if not r['protected'] and not r['hold']]
    risk_docs = {r['sha'] for r in eligible if r['flags'] != ['P4']}
    used, reserved_docs, sample, pilot = set(), set(), [], []
    for block in QUOTAS:
        pool = [r for r in eligible if r['blocks'] == [block] and r['sha'] not in risk_docs
                and r['sha'] not in reserved_docs and 'control' in r['choices'][block]]
        # One random page per document; preserve stratum and within-document counts.
        docs = defaultdict(list)
        for r in sorted(pool, key=lambda x: x['id']):
            docs[r['sha']].append(r)
        strata = defaultdict(list)
        for doc, rows in docs.items():
            first = rows[0]['aliases'][0]
            strata[first['lot'], first['grid'], bool(first['high'])].append(doc)
        for group in strata.values():
            group.sort(key=lambda doc: fingerprint([seed, 'document', block, doc]))
        targets = Counter()
        for _ in range(min(controls, len(docs))):
            k = min((k for k in strata if targets[k] < len(strata[k])),
                    key=lambda k: (targets[k]/len(strata[k]), k))
            targets[k] += 1
        for k, n in targets.items():
            for doc in strata[k][:n]:
                reserved_docs.add(doc)
                sample.append(dict(id=docs[doc][0]['id'], block=block, stratum=k,
                                   documents=len(strata[k]), selected=n, pages=len(docs[doc]),
                                   probability=n/len(strata[k])/len(docs[doc]), dispatch=False))
    pool = defaultdict(list)
    for row in sorted(eligible, key=rank):
        if row['sha'] not in reserved_docs:
            for b, keys in row['choices'].items():
                for key in keys:
                    pool[b, key].append(row)
    docs_used, lots_used, counts = Counter(), Counter(), Counter()
    left = {(b,k): n for b,qs in QUOTAS.items() for k,n in qs.items()}
    while left:
        k = min(left, key=lambda k: (sum(r['id'] not in used for r in pool[k]) / left[k], k))
        b, q = k
        def order(r):
            lot = next(a['lot'] for a in r['aliases'] if a['block'] == b)
            strongest = max(a['high'] for a in r['aliases'])
            priority = (strongest < 3 if q == 'omissions' else
                        not any(a['critical'] for a in r['aliases']) if q == 'semantics' else
                        not any(a['state']=='REVIEW_REQUIRED' for a in r['aliases']) if q in ('zero','structure')
                        else False)
            return (priority, docs_used[r['sha']], lots_used[lot], rank(r))
        candidate = min((r for r in pool[k] if r['id'] not in used), key=order, default=None)
        if candidate is None:
            del left[k]
            continue
        r = candidate
        used.add(r['id'])
        docs_used[r['sha']] += 1
        lots_used[next(a['lot'] for a in r['aliases'] if a['block'] == b)] += 1
        counts[k] += 1
        pilot.append(dict(id=r['id'], block=b, quota=q, slot=counts[k], dispatch=False))
        left[k] -= 1
        if not left[k]:
            del left[k]
    # One per quota, then another risk page, before completing the rest.
    def wave(p):
        return (p['slot'] + (10 if p['quota']=='control' and p['slot']>1 else 0),
                p['quota']=='control', p['quota'], p['block'])
    ordered = sorted(pilot, key=wave)
    first = {p['id'] for b in QUOTAS for p in [i for i in ordered if i['block']==b][:5]}
    for p in ordered:
        p['first'] = p['id'] in first
    return sorted(ordered, key=lambda p:not p['first']), sample
