"""Conservative 12-hour expectations over explicit events, without shift publication."""
from collections import defaultdict
from bisect import bisect_left, bisect_right
from datetime import datetime, timedelta

import pandas as pd

from core.shift_logic import PairsCloser


def instant(event):
    day, clock = event['date'], event['time']
    if clock == '24:00':
        return datetime.fromisoformat(day) + timedelta(days=1)
    return datetime.strptime(day + ' ' + clock, '%Y-%m-%d %H:%M')


def assess_pairs(events):
    """Input is one verified person scope, including neighbouring month context.

    Retain occurrence IDs when equivalent events share a pairing representative.
    Only mutually unique candidates are closed. A candidate is not proof of an
    observed missing event. Every valid representative has an explicit outcome.
    """
    grouped, invalid = defaultdict(list), []
    for event in events:
        try:
            when = instant(event)
            if event['direction'] not in ('E', 'U'):
                raise ValueError('direction')
        except (KeyError, TypeError, ValueError):
            invalid.append(event.get('id'))
            continue
        grouped[(when, event['direction'])].append(event)
    nodes = [(when, direction, values) for (when, direction), values in sorted(grouped.items())]
    directional = {kind: [(ts,values) for ts,d,values in nodes if d==kind] for kind in ('E','U')}
    clocks = {kind:[ts for ts,_ in values] for kind,values in directional.items()}
    candidates = defaultdict(list)
    for i, (start, direction, _) in enumerate(nodes):
        if direction != 'E':
            continue
        for j in range(i + 1, len(nodes)):
            end, other, _ = nodes[j]
            minutes = (end - start).total_seconds() / 60
            if minutes > 720:
                break
            if other == 'U' and 0 < minutes <= 720:
                candidates[i].append(j)
                candidates[j].append(i)
    pairs, outcomes = [], []
    for i, (when, direction, occurrences) in enumerate(nodes):
        options = candidates[i]
        unique = len(options) == 1 and len(candidates[options[0]]) == 1
        status = 'PAIRED' if unique else 'AMBIGUOUS' if options else 'UNMATCHED'
        ids = [e['id'] for e in occurrences]
        beyond = []
        if not options:
            kind = 'U' if direction=='E' else 'E'
            position = bisect_right(clocks[kind],when) if direction=='E' else bisect_left(clocks[kind],when)-1
            if 0<=position<len(directional[kind]):
                other,values = directional[kind][position]
                elapsed = (other-when).total_seconds()/60 if direction=='E' else (when-other).total_seconds()/60
                if elapsed>720 and abs((other.date()-when.date()).days)<=1:
                    beyond.append(dict(ids=[e['id'] for e in values], minutes=int(elapsed)))
        outcomes.append(dict(ids=ids, date=occurrences[0]['date'], time=occurrences[0]['time'],
                             direction=direction, status=status,
                             reason='duration_exceeds_12h' if beyond else 'ambiguous_pair' if options and not unique else None,
                             beyond_limit=beyond,
                             alternatives=[[e['id'] for e in nodes[j][2]] for j in options]))
        if unique and direction == 'E':
            end, _, exits = nodes[options[0]]
            # Reuse the operational closer only after proving one-to-one
            # candidates and positive duration; its default 16h is untouched.
            closed = PairsCloser(max_gap_hours=12).close(pd.DataFrame([
                dict(entry_ts=when, exit_ts=pd.NaT), dict(entry_ts=pd.NaT, exit_ts=end)]))
            if len(closed) != 1:
                raise ValueError('pairing_contract_mismatch')
            pairs.append(dict(entry_ids=ids, exit_ids=[e['id'] for e in exits],
                              minutes=int((end-when).total_seconds()/60)))
    return dict(limit_hours=12, pairs=pairs, events=outcomes, invalid_ids=invalid,
                occurrences=len(events), representatives=len(nodes),
                paired=sum(x['status']=='PAIRED' for x in outcomes),
                ambiguous=sum(x['status']=='AMBIGUOUS' for x in outcomes),
                unmatched=sum(x['status']=='UNMATCHED' for x in outcomes),
                coverage_complete_claimed=False)
