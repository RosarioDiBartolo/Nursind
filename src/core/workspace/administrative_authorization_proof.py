"""Reconcile sealed authorization sheets with independent controls and surface receipts."""
from collections import Counter, defaultdict

from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.workspace import administrative_zero_proof as checks
from core.workspace.administrative_authorization import authorization


def scope_pin(revision, population, candidates, controls, header_only, excluded, reviewed_pdfs,
              *, integer_controls=None, carry_controls=None):
    """An incomplete header is never a full-form control."""
    data = ["authorization", revision, checks.key_pin(population), candidates, controls,
            checks.key_pin(header_only), checks.key_pin(excluded), checks.key_pin(reviewed_pdfs)]
    if integer_controls is not None or carry_controls is not None:
        checks._need(all(isinstance(group, dict) and len(group) >= 2
                         for group in (integer_controls, carry_controls)))
        data.extend(("balances", integer_controls, carry_controls))
    return fingerprint(data)


def _read(db, snapshot, pins, header_only, progress, modes):
    forms, by_owner, by_badge = {}, defaultdict(set), defaultdict(set)
    for key in sorted(pins):
        layout, current, previous = checks._bound_page(db, key, snapshot[key], pins[key])
        form = authorization(layout, header_only=key in header_only, balance_mode=modes.get(key))
        checks._need(form.period == current == previous)
        owner = snapshot[key][1]
        by_owner[owner].add(form.badge)
        by_badge[form.badge].add(owner)
        forms[key] = form, sum(len(w["text"]) for w in layout["words"])
        progress.advance()
    checks._need(all(len(group) == 1 for group in (*by_owner.values(), *by_badge.values())))
    return forms


def _witnesses(snapshot, forms, controls):
    complete, sequences, fields = defaultdict(set), defaultdict(dict), defaultdict(set)
    for key in controls:
        form, _ = forms[key]
        who = key[:64], snapshot[key][1]
        page = int(key[65:])
        if form.footer and form.printed == page:
            complete[form.heading, form.footer].add(who)
        if form.printed == 2:
            sequences[form.heading, who][page] = form.period
        for field in form.fields:
            fields[form.heading, field].add(key)
    restarted = defaultdict(set)
    for (heading, who), pages in sequences.items():
        if 2 in pages and any(n > 2 and pages[n] != pages[2] for n in pages):
            restarted[heading].add(who)
    return complete, restarted, fields


def _balance_support(snapshot, forms, population):
    support = defaultdict(set)
    for key in population:
        form, _ = forms[key]
        for size in range(1, len(form.balances) + 1):
            support[form.heading, form.balances[:size]].add((key[:64], snapshot[key][1]))
    return support


def replay(db, *, revision, population, candidates, controls, header_only, excluded,
           reviewed_pdfs, expected_scope, receipts, expected_receipts,
           integer_controls=None, carry_controls=None):
    """Verify the entire scoped population. A missing surface blocks its own key."""
    keys, support = set(candidates), set(controls)
    extended = integer_controls is not None or carry_controls is not None
    integers, carries = integer_controls or {}, carry_controls or {}
    pins = candidates | controls | integers | carries
    selected = set(pins)
    groups = (keys, support, set(integers), set(carries))
    modes = (dict.fromkeys(keys, "statement") | dict.fromkeys(integers, "integer")
             | dict.fromkeys(carries, "carry")) if extended else {}

    def disjoint(value):
        indexes = [{value(k) for k in group} for group in groups]
        return len(set.union(*indexes)) == sum(map(len, indexes))

    def preflight():
        checks._need(keys and support and keys == set(candidates) and support == set(controls)
                     and set(header_only) <= support and selected <= set(population)
                     and not selected.intersection(excluded)
                     and not {key[:64] for key in selected}.intersection(reviewed_pdfs)
                     and disjoint(lambda k: k[:64])
                     and all(checks._KEY.fullmatch(k) and checks._SHA.fullmatch(v) for k, v in pins.items())
                     and pins == candidates | controls | integers | carries and set(receipts) <= keys
                     and fingerprint(receipts) == expected_receipts
                     and scope_pin(revision, population, candidates, controls, header_only,
                                   excluded, reviewed_pdfs, integer_controls=integer_controls,
                                   carry_controls=carry_controls) == expected_scope)
        for key, receipt in receipts.items():
            checks._receipt(key, pins[key], receipt)

    with progress_operation("Authorization sheets | sealed inputs", interval=10) as progress:
        preflight()
        snapshot = checks._snapshot(db, revision, selected)
        checks._need(disjoint(lambda k: snapshot[k][1]))
        progress.phase("Authorization sheets | printed fields", total=len(pins))
        forms = _read(db, snapshot, pins, header_only, progress, modes)
        complete, restarted, fields = _witnesses(snapshot, forms, controls)
        quantity = _balance_support(snapshot, forms, integers)
        minutes = _balance_support(snapshot, forms, carries)
        progress.phase("Authorization sheets | disjoint controls and ink", total=len(keys))
        matched, held, evidence = {}, Counter(), {}
        for key in sorted(keys):
            form, glyphs = forms[key]
            owner = snapshot[key][1]
            proof = {str(role): sorted(fields[form.heading, (role, phrase)])
                     for role, phrase in form.fields}
            evidence[key] = proof
            if not checks._enough(complete[form.heading, form.footer], owner):
                held["form_controls"] += 1
            elif form.printed != int(key[65:]) and not checks._enough(restarted[form.heading], owner):
                held["local_number"] += 1
            elif not all(checks._enough({(k[:64], snapshot[k][1]) for k in group}, owner)
                         for group in proof.values()):
                held["field_controls"] += 1
            elif extended and not (checks._enough(quantity[form.heading, form.balances[:2]], owner)
                                   and checks._enough(minutes[form.heading, form.balances], owner)):
                held["balance_controls"] += 1
            elif key not in receipts:
                held["missing_surface"] += 1
            else:
                checks._need(receipts[key]["glyphs"] == glyphs)
                matched[key] = dict(local_number=form.printed != int(key[65:]),
                                    fields=len(proof), surface=fingerprint(receipts[key]))
                if extended:
                    matched[key]["balances"] = len(form.balances)
            progress.advance()
        progress.phase("Authorization sheets | snapshot consistency")
        checks._need(checks._snapshot(db, revision, selected) == snapshot)
        preflight()
        checks._need(len(matched) + held.total() == len(keys))
        progress.finish(details=f"RAM | matched={len(matched)} held={held.total()} controls={len(pins)-len(keys)}")
        return dict(matched=matched, held=dict(held), keys=checks.key_pin(matched),
                    fields=fingerprint(evidence),
                    pin=fingerprint([expected_scope, expected_receipts, evidence, matched, dict(held)]))
