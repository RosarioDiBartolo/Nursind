"""Deterministic stratification from the already loaded selector."""

from collections import Counter, defaultdict
import json
from core.pipeline.fingerprints import fingerprint


def key(rows):
    return fingerprint([rows[0]["lot"], rows[0]["doc"]])


def stratum(rows):
    n = len(rows)
    return f"{rows[0]['lot'].split('/')[0]}|{1 if n == 1 else 5 if n <= 5 else 20 if n <= 20 else 21}|medium={int(any(r['medium_present'] for r in rows))}"


def order(groups, existing):
    bins = defaultdict(list)
    prefix = []
    sizes = Counter()
    for rows in groups:
        if key(rows) in existing:
            prefix.append(rows)
        else:
            bins[stratum(rows)].append(rows)
            sizes[stratum(rows)] += 1
    chosen = set()
    # Reserve one slot per independent PDF. Avoid a second inventory or PDF traversal.
    seen = {r[0]["sha"] for r in prefix}
    result = list(prefix)
    for block in sorted({s.split("|")[0] for s in bins}):
        names = sorted(s for s in bins if s.split("|")[0] == block)
        total = sum(sizes[s] for s in names)
        for name in names:
            quota = max(2, round(120 * sizes[name] / total))
            for rows in sorted(bins[name], key=key):
                if rows[0]["sha"] in seen:
                    continue
                chosen.add(key(rows))
                seen.add(rows[0]["sha"])
                result.append(rows)
                quota -= 1
                if not quota:
                    break
        for rows in groups:
            if stratum(rows) in names and key(rows) not in existing and key(rows) not in chosen:
                result.append(rows)
    return result, chosen, sizes


def measure(cache, key, record, kind, timing):
    if kind == "computed":
        with cache:
            cache.execute(
                "insert or replace into profile values(?,?,?)",
                (key, record["dep"], json.dumps(timing)),
            )
        return timing
    if kind == "reused":
        row = cache.execute(
            "select seconds from profile where key=? and dep=?", (key, record["dep"])
        ).fetchone()
        if row:
            return json.loads(row[0])


def report(samples, sizes):
    cohorts = defaultdict(Counter)
    for name, pages, seconds in samples:
        cohorts[name].update(seconds)
        cohorts[name].update(documents=1, pages=pages)
    for name, c in cohorts.items():
        c["population"] = sizes[name]
        c["pages_per_second"] = c["pages"] / max(c["total"], 1e-9)
    blocks = {name.split("|")[0] for name in sizes}
    by_block = {}
    for block in blocks:
        names = {name for name in sizes if name.split("|")[0] == block}
        if names <= cohorts.keys() and sum(cohorts[n]["documents"] for n in names) >= 100:
            by_block[block] = weighted_rate([cohorts[n] for n in names])
    weighted = weighted_rate(cohorts.values()) if blocks and len(by_block) == len(blocks) else None
    return dict(
        documents=len(samples),
        strata=cohorts,
        weighted_pages_per_second=weighted,
        block_pages_per_second=by_block,
    )


def weighted_rate(values):
    pages = sum(c["pages"] * c["population"] / c["documents"] for c in values)
    seconds = sum(c["total"] * c["population"] / c["documents"] for c in values)
    return pages / seconds if seconds else None
