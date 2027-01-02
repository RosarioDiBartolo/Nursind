"""Synthetic layouts and read-only replays, with no operational inputs."""
import json
import logging
import sqlite3
import time
import zlib

import pytest

from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.workspace import administrative_allowance_proof as proof
from core.workspace.administrative_allowances import band_control, grid_control, header_control, statement
from core.workspace.administrative_zero import statement as previous
from test_administrative_zero import _layout, _replace


def _form(*, paired=True, hours=False, amount="12.45", meals="12", triple=False, article="725",
          bands=None, day_credit=False, suffix="415", days=2):
    base = _layout(extra=True, leave_hours=hours)
    rows = [[(base["words"][j]["text"], base["words"][j]["x0"]) for j in line["word_indices"]]
            for line in base["lines"]]
    primary = list(zip(("3T - 3 TURNI = " + amount).split(),
                       [17, 33.65, 45, 56.75, 90.75, 107.75 if len(amount) == 5 else 113.6], strict=True))
    secondary = list(zip(("SCELTA - REPARTI INTESA-ALFA INTESA-CENTRO E AREA (4500 UNIT) = " + amount).split(),
                         [17, 56.7, 68, 113.6, 182, 261.6, 273, 301.7, 335.7, 370,
                          387 if len(amount) == 5 else 393], strict=True))
    header = rows[:2] + [primary] + ([secondary] if paired else []) + rows[2:10]
    ys = ([33, 61, 78, 95, 113, 139, 155, 172, 191, 216, 227, 235] if paired
          else [33, 61, 78, 96, 122, 139, 155, 174, 199, 210, 218])
    if triple:
        assert paired
        header.insert(4, list(zip(f"ALFABETA - IND. CONT. DI ART. {article} C.2 SEZIONE = {amount}".split(),
                                  [16.7, 68, 79.3, 107.75, 141.9, 159, 188, 210.4, 233, 279,
                                   295.6 if len(amount) == 5 else 301.6], strict=True)))
        ys[4:] = [112, 130, 155, 172, 189, 208, 233, 244, 252]
    if meals:
        header[-4].append((meals, 188.4 if len(meals) == 2 else 194))
    balances = rows[10:16]
    if day_credit:
        day = f"A123{suffix}G LEGGE 123/2021 - A GIORNI"
        values = [f"{v}.0" for v in (days, 0, days, 0, days, 0, days, 0, 0)]
        balances.insert(0, list(zip(day.split() + values, [
            16.7, 104.7, 138.7, 190, 201, 213, 426, 481, 548, 598, 648, 705, 758.45, 820, 891.45
        ], strict=True)))
    if hours:
        balances.append(rows[18] + [("0.0", 892)])
    ys.extend((276 if triple else 260 if paired else 243) + 20 * i for i in range(len(balances)))
    bottom = ys[-1] + 26
    ys.extend([bottom, bottom + 74, bottom + 107, bottom + 140, 965])
    assembled = header + balances + rows[-5:]
    if bands:
        cells = "P STRAORDINARIO IN PAGAMENTO".split() + bands.split() * 2
        assembled.insert(-4, list(zip(cells, [16.7, 106, 186, 203, 402.7, 445, 488, 530.7,
                                              641, 684, 726.7, 769.7], strict=True)))
        ys.insert(-4, bottom + 16)
    words, lines = [], []
    for i, (row, y) in enumerate(zip(assembled, ys, strict=True)):
        line = dict(line_id=f"row-{i}", word_indices=[])
        for j, (text, x) in enumerate(row):
            pos = y - 2 if i == len(header) - 4 and j == 2 else y
            line["word_indices"].append(len(words))
            words.append(dict(text=text, x0=x, x1=x + 5.701 * len(text), y0=pos - 6.7, y1=pos + 6.7,
                              word_index=len(words), line_id=line["line_id"]))
        lines.append(line)
    return dict(words=words, lines=lines, page_no=1, width=1000, height=1000)


@pytest.mark.parametrize("paired", [True, False])
@pytest.mark.parametrize("hours", [True, False])
@pytest.mark.parametrize("meals", [None, "1", "12"])
def test_complete_form(paired, hours, meals):
    lay = _form(paired=paired, hours=hours, meals=meals)
    grid, clause = statement(lay)
    assert grid == grid_control(lay) and grid.rows == 6 + hours
    assert bool(clause.secondary) is paired
    if paired:
        assert header_control(lay) == (grid.period, clause)
    else:
        with pytest.raises(ValueError):
            header_control(lay)
    with pytest.raises(ValueError):
        previous(lay)


@pytest.mark.parametrize("amount,expected", [
    ("8.20", False), ("23.59", False), ("24.00", False), ("24.01", True), ("7.60", True),
])
def test_printed_amount(amount, expected):
    _, clause = statement(_form(amount=amount))
    assert clause.outside_clock is expected


@pytest.mark.parametrize("row,cell,value", [
    (0, -1, "14/2024"), (1, 1, "DA"), (2, 0, "4T"), (2, 1, "+"), (2, 2, "2"), (2, 3, "TIMBR"),
    (2, 4, "-"), (2, 5, "12.46"), (3, 0, "USCITA"), (3, 2, "ENTRATA"), (3, 3, "INGRES-ABCD"),
    (3, 5, "U"), (3, 6, "E123"), (3, 7, "(0715"), (3, 9, "-"), (3, 10, "07:59"),
    (3, 10, "E1245"), (3, 10, "12.4U"), (4, 3, "1"), (8, 2, "32"), (12, 0, "AAAE630A"),
    (12, 2, "8.0"), (12, -1, "1.0"), (18, 12, "18:01"), (18, -1, "9.0"), (-1, 0, "TIMBRO"),
])
def test_ambiguous_sheet(row, cell, value):
    lay = _form(hours=True)
    _replace(lay, row, cell, value)
    with pytest.raises(ValueError):
        statement(lay)


@pytest.mark.parametrize("cell", range(11))
@pytest.mark.parametrize("axis", ["x", "y"])
def test_pair_geometry(cell, axis):
    lay = _form()
    word = lay["words"][lay["lines"][3]["word_indices"][cell]]
    for edge in "01":
        word[axis + edge] += 1
    with pytest.raises(ValueError):
        statement(lay)


def _seal(args):
    inputs = {k: v for k, v in args.items() if not k.startswith("expected_") and k != "receipts"}
    args["expected_scope"] = proof.scope_pin(**inputs)
    args["expected_receipts"] = fingerprint(args["receipts"])


@pytest.fixture
def snapshot(request):
    changes = getattr(request, "param", {})
    triple = changes.get("triple", False)
    day_credit = changes.get("day_credit", False)
    layouts = [_form(paired=changes.get("paired", True), amount=changes.get("amount", "12.45"),
                     triple=triple, article=changes.get("article", "725"), bands=changes.get("bands"),
                     day_credit=day_credit, suffix=changes.get("suffix", "415"), days=changes.get("days", 2))]
    layouts += [_form(day_credit=day_credit, hours=changes.get("hours", False)), _form(day_credit=day_credit)]
    layouts += [_form(amount=p, triple=changes.get("reference", triple))
                for p in ("8.61", "28.00", "12.45", changes.get("repeat", "12.45"))]
    if changes.get("bands"):
        layouts += [_form(bands=values) for values in ("24:01 00:00 00:00 00:00", "30:15 00:00 00:00 00:00",
                                                      "10:00 11:00 02:00 01:01", "06:00 07:00 08:00 09:00")]
    db = sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE metadata(key,value);
        INSERT INTO metadata VALUES('revision',1);
        CREATE TABLE documents(lot,id,payload);
        CREATE TABLE pages(lot,doc,ref,number);
        CREATE TABLE sources(lot,ref);
        CREATE TABLE ready_projection(lot,ref);
        CREATE TABLE canonical_review_history(lot,ref);
        CREATE TABLE detail_projection(lot,ref,payload);
        CREATE TABLE explorer_projection(lot,ref,payload,stage);
    """)
    keys = [f"{i:064x}-1" for i in range(len(layouts))]
    pins = list(map(fingerprint, layouts))
    for i, (k, lay, pin) in enumerate(zip(keys, layouts, pins, strict=True)):
        owner = changes.get("owner", {}).get(i, i + 1)
        db.execute("INSERT INTO documents VALUES('lot',?,?)", (i, json.dumps(dict(source_digest=k[:64]))))
        db.execute("INSERT INTO pages VALUES('lot',?,?,1)", (i, i))
        meta = dict(source_sha256=k[:64], employee_id=owner, page=1, events=0, review_status="not_reviewed",
                    history_scope="unknown", review_history_present=False, page_state="EXCLUDED",
                    page_state_reason="not_attendance", coverage_reason="independent_whole_page_evidence_missing")
        db.execute("INSERT INTO explorer_projection VALUES('lot',?,?,'effective')", (i, json.dumps(meta)))
        rec = dict(source_digest=k[:64], source_employee_id=owner, page_ref=i, page_no=1, events_extracted=0,
                   events_dropped_missing_year_month=0, candidate_punches=0, unmatched_punches=0,
                   uncertain_signals=0, page_year=2024, page_month=2)
        page = dict(page_ref=i, page_record=rec, entities=[],
                    integration_context=dict(page=rec, period="2024-02", spatial_context=lay),
                    geometry=dict(layout_revision=pin, width=1000, height=1000),
                    diagnostics=dict(layout_revision=pin, signals=dict(native_text=True)))
        db.execute("INSERT INTO detail_projection VALUES('lot',?,?)", (i, zlib.compress(json.dumps(dict(page=page)).encode())))
    db.execute("PRAGMA query_only=ON")
    receipt = dict(key=keys[0], layout=pins[0], glyphs=sum(len(w["text"]) for w in layouts[0]["words"]),
                   paths=0, frames=["d" * 64] * 3)
    args = dict(revision=1, population=set(keys), candidates={keys[0]: pins[0]}, receipts={keys[0]: receipt},
                grid_controls=dict(zip(keys[1:3], pins[1:3])), header_controls=dict(zip(keys[3:7], pins[3:7])),
                excluded=set(), reviewed_pdfs=set())
    if changes.get("bands"):
        args.update(bands=True, band_controls=dict(zip(keys[7:], pins[7:])))
    if triple:
        args["triple"] = True
    if day_credit:
        args["day_credit"] = True
    _seal(args)
    yield db, args
    db.close()


@pytest.mark.parametrize("snapshot,expected", [
    ({}, None), ({"paired": False}, None), ({"amount": "7.61"}, None),
    ({"amount": "19.31"}, "unverified_allowance"), ({"repeat": "12.46"}, "unverified_allowance"),
    ({"owner": {3: 1}}, "unverified_allowance"), ({"owner": {6: 6}}, "unverified_allowance"),
    ({"owner": {1: 3}}, "insufficient_controls"), ({"hours": True}, "insufficient_controls"),
], indirect=["snapshot"])
def test_independent_proof(snapshot, expected, caplog):
    db, args = snapshot
    with caplog.at_level(logging.INFO):
        out = proof.replay(db, **args)
    if expected:
        assert out["held"] == {expected: 1} and not out["matched"]
        assert "matched=0 held=1" in caplog.text
    else:
        assert len(out["matched"]) == 1 and not out["held"]
        assert "matched=1 held=0" in caplog.text


@pytest.mark.parametrize("veto", ["archive", "review", "scope", "header", "grid", "history", "event", "surface"])
def test_exclude_before_detail(snapshot, veto):
    db, args = snapshot
    db.execute("PRAGMA query_only=OFF")
    candidate, = args["candidates"]
    if veto == "archive":
        args["excluded"].add(candidate)
    elif veto == "review":
        args["reviewed_pdfs"].add(next(iter(args["header_controls"]))[:64])
    elif veto == "scope":
        args["expected_scope"] = "0" * 64
    elif veto == "header":
        args["header_controls"].update(args["grid_controls"])
    elif veto == "grid":
        args["grid_controls"].update(args["candidates"])
    elif veto == "history":
        db.execute("INSERT INTO canonical_review_history VALUES('lot',3)")
    elif veto == "event":
        db.execute("INSERT INTO ready_projection VALUES('lot',1)")
    else:
        args["receipts"][candidate]["paths"] = 1
    if veto not in ("scope", "surface"):
        _seal(args)
    db.execute("PRAGMA query_only=ON")
    sql = []
    db.set_trace_callback(sql.append)
    with pytest.raises(ValueError):
        proof.replay(db, **args)
    assert not any("detail_projection" in s for s in sql)


def test_stalled_work(snapshot, monkeypatch, caplog):
    db, args = snapshot
    original = proof._collect

    def wait(*params):
        time.sleep(.05)
        return original(*params)

    monkeypatch.setattr(proof, "_collect", wait)
    monkeypatch.setattr(proof, "progress_operation",
                        lambda name, interval: progress_operation(name, interval=.01))
    with caplog.at_level(logging.INFO):
        proof.replay(db, **args)
    assert "heartbeat" in caplog.text and "whole-page evidence" in caplog.text
    assert "matched=1 held=0" in caplog.text and "INTESA" not in caplog.text


@pytest.mark.parametrize("amount", ["9.15", "18.56", "28.12"])
@pytest.mark.parametrize("hours", [True, False])
def test_three_allowances(amount, hours):
    lay = _form(amount=amount, hours=hours, triple=True)
    grid, clause = statement(lay, triple=True)
    assert grid == grid_control(lay) and grid.rows == 6 + hours
    assert header_control(lay, triple=True) == (grid.period, clause)
    with pytest.raises(ValueError):
        statement(lay)
    with pytest.raises(ValueError):
        header_control(lay)


@pytest.mark.parametrize("slot,text", [
    (0, "TIMBRATO"), (1, "E"), (2, "ING."), (3, "0000."), (4, "0E"),
    (5, "ORE."), (6, "E12"), (6, "715U"), (6, "7:15"), (7, "U.2"),
    (8, "ENTRATA"), (9, "-"), (10, "12.46"), (10, "12:45"),
])
def test_third_clause_marker(slot, text):
    lay = _form(triple=True)
    _replace(lay, 4, slot, text)
    with pytest.raises(ValueError):
        statement(lay, triple=True)


@pytest.mark.parametrize("slot", range(11))
@pytest.mark.parametrize("axis", ["x", "y"])
def test_third_clause_geometry(slot, axis):
    lay = _form(triple=True)
    word = lay["words"][lay["lines"][4]["word_indices"][slot]]
    for edge in "01":
        word[axis + edge] += 1
    with pytest.raises(ValueError):
        header_control(lay, triple=True)


@pytest.mark.parametrize("snapshot,expected", [
    ({"triple": True}, None), ({"triple": True, "amount": "7.63"}, None),
    ({"triple": True, "article": "730"}, "unverified_allowance"),
    ({"triple": True, "repeat": "12.46"}, "unverified_allowance"),
    ({"triple": True, "owner": {3: 1}}, "unverified_allowance"),
    ({"triple": True, "hours": True}, "insufficient_controls"),
], indirect=["snapshot"])
def test_triple_proof(snapshot, expected):
    db, args = snapshot
    out = proof.replay(db, **args)
    if expected:
        assert not out["matched"] and out["held"] == {expected: 1}
    else:
        assert not out["held"] and next(iter(out["matched"].values()))["triple"] is True
    args["triple"] = False
    with pytest.raises(ValueError):
        proof.replay(db, **args)


@pytest.mark.parametrize("snapshot", [{"triple": True, "reference": False}], indirect=True)
def test_missing_third_reference(snapshot):
    db, args = snapshot
    with pytest.raises(ValueError):
        proof.replay(db, **args)


@pytest.mark.parametrize("invalid", [1, "False", None])
def test_non_boolean_mode(snapshot, invalid):
    db, args = snapshot
    with pytest.raises(ValueError):
        _seal(dict(args, triple=invalid))
    with pytest.raises(ValueError):
        proof.replay(db, **args, triple=invalid)
    with pytest.raises(ValueError):
        statement(_form(triple=True), triple=invalid)
    with pytest.raises(ValueError):
        header_control(_form(triple=True), triple=invalid)
    with pytest.raises(ValueError):
        statement(_form(), bands=invalid)
    with pytest.raises(ValueError):
        _seal(dict(args, bands=invalid))


_OVERTIME = "02:19 00:00 01:12 00:00"


@pytest.mark.parametrize("paired", [True, False])
@pytest.mark.parametrize("hours", [True, False])
def test_complete_overtime(paired, hours):
    lay = _form(paired=paired, hours=hours, bands=_OVERTIME)
    assert statement(lay, bands=True) == statement(_form(paired=paired, hours=hours))
    with pytest.raises(ValueError):
        statement(lay)
    with pytest.raises(ValueError):
        statement(lay, bands=True, triple=True)
    with pytest.raises(ValueError):
        band_control(lay)


@pytest.mark.parametrize("text,expected", [
    ("24:01 00:00 00:00 00:00", "long"), ("24:00 00:00 00:00 00:00", None),
    ("07:30 07:00 06:12 05:22", "distinct"), ("07:30 07:30 06:12 05:22", None),
    ("06:00 05:00 07:00 04:00", None), ("00:00 08:00 09:00 10:00", None),
    ("24:01 01:00 02:00 03:00", None), ("00:00 00:00 00:00 00:00", None),
])
def test_dedicated_band_controls(text, expected):
    lay = _form(bands=text)
    if expected:
        assert band_control(lay) == ("2024-02", expected)
    else:
        with pytest.raises(ValueError):
            band_control(lay)


@pytest.mark.parametrize("cell", range(12))
@pytest.mark.parametrize("mutation", ["x", "y", "value"])
def test_overtime_fields(cell, mutation):
    lay = _form(bands=_OVERTIME)
    if mutation == "value":
        _replace(lay, -5, cell, "07:46" if cell >= 4 else "TIMBRO")
    else:
        word = lay["words"][lay["lines"][-5]["word_indices"][cell]]
        for edge in "01":
            word[mutation + edge] += 2
    with pytest.raises(ValueError):
        statement(lay, bands=True)


@pytest.mark.parametrize("text", ["E0715", "07.15", "07:60", "00:00", "U", "715"])
def test_mirrored_invalid_values(text):
    lay = _form(bands="02:00 00:00 00:00 00:00")
    for cell in (4, 8):
        _replace(lay, -5, cell, text)
    with pytest.raises(ValueError):
        statement(lay, bands=True)


@pytest.mark.parametrize("snapshot,expected", [
    ({"bands": _OVERTIME}, None), ({"bands": _OVERTIME, "paired": False}, None),
    ({"bands": _OVERTIME, "owner": {7: 1}}, "unverified_bands"),
    ({"bands": _OVERTIME, "owner": {10: 10}}, "unverified_bands"),
    ({"bands": _OVERTIME, "owner": {4: 1}}, "unverified_allowance"),
    ({"bands": _OVERTIME, "owner": {1: 1}}, "insufficient_controls"),
], indirect=["snapshot"])
def test_overtime_replay(snapshot, expected):
    db, args = snapshot
    out = proof.replay(db, **args)
    if expected:
        assert not out["matched"] and out["held"] == {expected: 1}
    else:
        assert next(iter(out["matched"].values()))["bands"] is True and not out["held"]
    for changes in ({"bands": False}, {"band_controls": None}, {"band_controls": {}}, {"triple": True}):
        with pytest.raises(ValueError):
            proof.replay(db, **(args | changes))
    args["band_controls"].update(args["header_controls"])
    _seal(args)
    with pytest.raises(ValueError):
        proof.replay(db, **args)


@pytest.mark.parametrize("paired", [True, False])
@pytest.mark.parametrize("bands", [None, _OVERTIME])
def test_day_row(paired, bands):
    lay = _form(day_credit=True, paired=paired, bands=bands)
    grid, _ = statement(lay, day_credit=True, bands=bool(bands))
    assert grid == grid_control(lay, day_credit=True) and grid.rows == 7
    with pytest.raises(ValueError):
        statement(lay, bands=bool(bands))
    with pytest.raises(ValueError):
        grid_control(lay)


@pytest.mark.parametrize("slot", range(15))
@pytest.mark.parametrize("kind", ["x", "y", "value"])
def test_day_position_and_balance(slot, kind):
    lay = _form(day_credit=True)
    word = lay["words"][lay["lines"][12]["word_indices"][slot]]
    if kind == "value":
        _replace(lay, 12, slot, "1.0" if slot >= 6 else "TIMBRO")
    else:
        for edge in "01":
            word[kind + edge] += 2
    with pytest.raises(ValueError):
        statement(lay, day_credit=True)


@pytest.mark.parametrize("slot,value", [
    (0, "E123415G"), (0, "U123415G"), (0, "A123415U"), (0, "A124415G"),
    (0, "A12:34:1"), (2, "124/2021"), (2, "123/2035"), (4, "E"), (5, "ENTRATA"),
    (6, "1:0"), (7, "715"), (11, "U00"), (14, "1.0"),
])
def test_day_reference(slot, value):
    lay = _form(day_credit=True)
    _replace(lay, 12, slot, value)
    with pytest.raises(ValueError):
        grid_control(lay, day_credit=True)


@pytest.mark.parametrize("snapshot,expected", [
    ({"day_credit": True}, None), ({"day_credit": True, "bands": _OVERTIME}, None),
    ({"day_credit": True, "suffix": "715"}, "insufficient_controls"),
    ({"day_credit": True, "days": 1}, "insufficient_controls"),
    ({"day_credit": True, "days": 0}, "day_balance"),
    ({"day_credit": True, "owner": {1: 1}}, "insufficient_controls"),
], indirect=["snapshot"])
def test_day_replay(snapshot, expected):
    db, args = snapshot
    out = proof.replay(db, **args)
    if expected:
        assert not out["matched"] and out["held"] == {expected: 1}
    else:
        assert next(iter(out["matched"].values()))["day_credit"] is True and not out["held"]
    with pytest.raises(ValueError):
        proof.replay(db, **(args | {"day_credit": False}))


@pytest.mark.parametrize("invalid", [1, None, "False"])
def test_day_scope(snapshot, invalid):
    db, args = snapshot
    with pytest.raises(ValueError):
        proof.replay(db, **args, day_credit=invalid)
    with pytest.raises(ValueError):
        _seal(dict(args, day_credit=True, triple=True))
    with pytest.raises(ValueError):
        grid_control(_form(day_credit=True), day_credit=invalid)
    with pytest.raises(ValueError):
        statement(_form(day_credit=True, hours=True), day_credit=True)
