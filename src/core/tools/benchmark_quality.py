"""Conservative error attribution for independently labelled timestamp events."""
from collections import Counter


def attribute_event_errors(actual, truth):
    """Only classify a one-field disagreement with a unique two-way match.

    Ambiguous unmatched events remain missing/false positives, not guessed
    date, time or direction errors. Duplicate occurrences remain multisets.
    """
    missing,extra=truth-actual,actual-truth
    fields=('date','time','direction')
    def parts(value):
        stamp,direction=value
        return stamp[:10],stamp[11:16],direction
    candidates={}
    reverse={}
    for wanted in missing:
        for observed in extra:
            differences=[field for field,a,b in zip(fields,parts(wanted),parts(observed)) if a!=b]
            if len(differences)==1:
                candidates.setdefault(wanted,[]).append((observed,differences[0]))
                reverse.setdefault(observed,[]).append(wanted)
    counts=Counter(date=0,time=0,direction=0)
    for wanted,matches in candidates.items():
        if len(matches)!=1:
            continue
        observed,field=matches[0]
        if len(reverse[observed])!=1:
            continue
        n=min(missing[wanted],extra[observed])
        counts[field]+=n
        missing[wanted]-=n; extra[observed]-=n
    counts['unclassified_missing']=sum(missing.values())
    counts['unclassified_false_positive']=sum(extra.values())
    return counts
