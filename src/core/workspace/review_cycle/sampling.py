"""Deterministic rotation within documents, independent of categories or clusters."""

from collections import Counter, defaultdict


def key(page):
    return page["sha"], page["page"]


def select(pages, previous, quota):
    prior = {key(p): p for p in previous}
    docs = defaultdict(list)
    remaining = defaultdict(set)
    for page in pages:
        old = prior.get(key(page))
        page["seen"] = bool(old and old["seen"] and old["input"] == page["input"])
        page["sample"] = False
        for a in page["aliases"]:
            docs[a["lot"], a["document"]].append(page)
            remaining[a["lot"]].add(key(page))

    # Process smaller residual lots first. A shared physical selection satisfies
    # every referencing document, including partially overlapping page ranges.
    ordered = sorted(docs, key=lambda group: (len(remaining[group[0]]), group))
    for group in ordered:
        batch = docs[group]
        pool = [p for p in batch if not p["seen"] and not p["sample"]]
        selected = [p for p in batch if p["sample"]]
        common = Counter(p["stratum"] for p in pool)
        used = {p["stratum"] for p in selected}
        while pool and len(selected) < quota:
            pick = min(
                pool,
                key=lambda p: (
                    bool(p["hold"]),
                    p["stratum"] in used,
                    -common[p["stratum"]],
                    -min((abs(p["page"] - s["page"]) for s in selected), default=0),
                    p["page"],
                ),
            )
            pick["sample"] = True
            used.add(pick["stratum"])
            pool.remove(pick)
            selected.append(pick)
    for p in pages:
        if p["sample"] and p["hold"] != "error":
            p["seen"] = True
    priority = {lot: len(ids) for lot, ids in remaining.items()}
    pages.sort(key=lambda p: (min(priority[a["lot"]] for a in p["aliases"]), p["sha"], p["page"]))
    return priority
