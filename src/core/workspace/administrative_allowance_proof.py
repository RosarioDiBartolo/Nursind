"""Replay sealed allowance sheets using separate header and balance witnesses."""
from collections import Counter, defaultdict

from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.workspace import administrative_allowances as forms
from core.workspace import administrative_zero_proof as checks


def scope_pin(revision, population, candidates, grid_controls, header_controls, excluded, reviewed_pdfs,
              *, triple=False, bands=False, band_controls=None, day_credit=False):
    checks._need(type(triple) is bool and type(bands) is bool and type(day_credit) is bool
                 and not (triple and (bands or day_credit)))
    data = ["triple_allowances" if triple else "paired_allowances", revision, checks.key_pin(population),
            candidates, grid_controls, header_controls, checks.key_pin(excluded), checks.key_pin(reviewed_pdfs)]
    if bands:
        checks._need(isinstance(band_controls, dict) and band_controls)
        data.extend(("overtime_bands", band_controls))
    else:
        checks._need(band_controls is None)
    if day_credit:
        data.append("day_credit")
    return fingerprint(data)


def _supported(headers, clause, owner):
    """Require the same pair of descriptions for both independent tests."""
    for (primary, secondary), amounts in headers.items():
        if primary != clause.primary or clause.secondary and secondary != clause.secondary:
            continue
        if checks._enough(amounts[None], owner) and (
                clause.outside_clock or checks._enough(amounts[clause.amount], owner)):
            return True
    return False


def _collect(db, snapshot, grid_controls, header_controls, band_controls, progress, triple, day_credit):
    grids = defaultdict(set)
    headers = defaultdict(lambda: defaultdict(set))
    for key in sorted(grid_controls):
        layout, current, previous = checks._bound_page(db, key, snapshot[key], grid_controls[key])
        grid = forms.grid_control(layout, day_credit=day_credit)
        checks._need(current == previous == grid.period)
        for role in (None, *grid.partial_blanks):
            grids[grid.signature, role].add((key[:64], snapshot[key][1]))
        progress.advance()
    for key in sorted(header_controls):
        layout, current, previous = checks._bound_page(db, key, snapshot[key], header_controls[key])
        period, clause = forms.header_control(layout, triple=triple)
        checks._need(current == previous == period and clause.secondary)
        table = headers[clause.primary, clause.secondary]
        role = None if clause.outside_clock else clause.amount
        table[role].add((key[:64], snapshot[key][1]))
        progress.advance()
    witnesses = {"long": set(), "distinct": set()}
    for key in sorted(band_controls):
        layout, current, previous = checks._bound_page(db, key, snapshot[key], band_controls[key])
        period, role = forms.band_control(layout)
        checks._need(current == previous == period)
        witnesses[role].add((key[:64], snapshot[key][1]))
        progress.advance()
    return grids, headers, witnesses


def replay(db, *, revision, population, candidates, grid_controls, header_controls, excluded,
           reviewed_pdfs, expected_scope, receipts, expected_receipts, triple=False,
           bands=False, band_controls=None, day_credit=False):
    """Inspect saved evidence only. A receipt must refer to the exact approved candidate."""
    keys = set(candidates)
    checks._need(band_controls is None or isinstance(band_controls, dict))
    extra = band_controls or {}
    selected = keys | set(grid_controls) | set(header_controls) | set(extra)

    def check_inputs():
        merged = candidates | grid_controls | header_controls | extra
        checks._need(keys and grid_controls and header_controls and selected == set(merged)
                     and set(receipts) == keys == set(candidates) and selected <= set(population)
                     and not selected.intersection(excluded)
                     and all(checks._KEY.fullmatch(k) and checks._SHA.fullmatch(v) for k, v in merged.items())
                     and len({k[:64] for k in merged}) == len(keys) + len(grid_controls) + len(header_controls) + len(extra)
                     and not {k[:64] for k in merged}.intersection(reviewed_pdfs)
                     and scope_pin(revision, population, candidates, grid_controls, header_controls,
                                   excluded, reviewed_pdfs, triple=triple, bands=bands,
                                   band_controls=band_controls, day_credit=day_credit) == expected_scope
                     and fingerprint(receipts) == expected_receipts)
        for k in keys:
            checks._receipt(k, candidates[k], receipts[k])

    with progress_operation("Allowance sheets | preflight", interval=10) as progress:
        check_inputs()
        snapshot = checks._snapshot(db, revision, selected)
        progress.phase("Allowance sheets | disjoint controls", total=len(selected) - len(keys))
        grids, headers, witnesses = _collect(db, snapshot, grid_controls, header_controls, extra,
                                            progress, triple, day_credit)
        progress.phase("Allowance sheets | whole-page evidence", total=len(keys))
        matched, held = {}, Counter()
        for key in sorted(keys):
            layout, current, previous = checks._bound_page(db, key, snapshot[key], candidates[key])
            checks._need(receipts[key]["glyphs"] == sum(len(w["text"]) for w in layout["words"]))
            owner = snapshot[key][1]
            try:
                grid, clause = forms.statement(layout, triple=triple, bands=bands, day_credit=day_credit)
            except ValueError as exc:
                held[str(exc)] += 1
            else:
                if current != previous or grid.period != current:
                    held["period_conflict"] += 1
                elif not checks._corroborated(grids, grid, owner):
                    held["insufficient_controls"] += 1
                elif not _supported(headers, clause, owner):
                    held["unverified_allowance"] += 1
                elif bands and not all(checks._enough(records, owner) for records in witnesses.values()):
                    held["unverified_bands"] += 1
                else:
                    matched[key] = dict(rows=grid.rows, blank_partial=len(grid.partial_blanks),
                                        signature=grid.signature, paired=bool(clause.secondary),
                                        outside_clock=clause.outside_clock, surface=fingerprint(receipts[key]))
                    if triple:
                        matched[key]["triple"] = True
                    if bands:
                        matched[key]["bands"] = True
                    if day_credit:
                        matched[key]["day_credit"] = True
            progress.advance()
        progress.phase("Allowance sheets | verify read-only snapshot")
        checks._need(snapshot == checks._snapshot(db, revision, selected))
        check_inputs()
        checks._need(len(matched) + held.total() == len(keys))
        progress.finish(details=f"RAM | matched={len(matched)} held={held.total()} "
                                f"grid_controls={len(grid_controls)} header_controls={len(header_controls)} "
                                f"band_controls={len(extra)}")
        return dict(matched=matched, held=dict(held), keys=checks.key_pin(matched),
                    pin=fingerprint([expected_scope, expected_receipts, matched, dict(held)]))
