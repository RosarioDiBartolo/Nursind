"""Synthetic, in-memory statements. No operational paths, keys or receipts."""
from hashlib import sha256
import json
import logging
import sqlite3
import time
import zlib

import pymupdf
import pytest

from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.workspace import administrative_zero_proof as proof
from core.workspace.administrative_surface import inspect_batch, inspect_surface
from core.workspace.administrative_zero import control, currency_control, statement
from core.workspace.administrative_zero_proof import replay, scope_pin


def _layout(extra=True, blank=False, *, euro=None, meal=False, leave_hours=False, second=None):
    rows, words = [], []

    def line(y, text, left, right=()):
        if second and 96 <= y < 965:
            y += 16 if y == 139 else 17
        lid = f"line-{len(rows)}"
        row = dict(line_id=lid, word_indices=[])
        for i, t in enumerate(text.split()):
            width = len(t) * 5.701
            x = left[i] if i < len(left) else right[i - len(left)] - width
            word = dict(text=t, x0=x, x1=x + width, y0=y - 6.7, y1=y + 6.7,
                        word_index=len(words), line_id=lid)
            row["word_indices"].append(len(words))
            words.append(word)
        rows.append(row)

    line(33, "MATRICOLA 12345 COGNOME TEST NOME TEST MESE 02/2024", [18, 76, 170, 224, 375, 430, 586, 634])
    line(61, "INDENNITA' DI PRESENZA", [17, 79, 96])
    if euro:
        line(78, "B - TURNI H24 (EURO 1,23) = " + euro,
             [16.65, 28, 39, 74, 96, 130.7, 165], [210.4])
    if second:
        line(95, "C - REPARTI OPERATIVI (EURO 1.23) = " + second,
             [16.65, 28, 39, 85, 142, 176.3, 210], [256.25])
    line(96, "REPERIBILITA' TURNI INTERI: 0 TURNI PARZIALI ORE: 00:00", [17, 154, 189, 254, 347, 381, 432, 473])
    line(122, "RIEPILOGO PASTI", [17, 74])
    line(139, "PASTI CONVENZIONATI 0", [17, 51, 194])
    line(155, "PASTI INTERI 0", [17, 51, 194])
    line(174, "BUONI PASTO" + (" 1" if meal else ""), [17, 51, 194])
    if meal:
        words[-1]["y0"] -= 2
        words[-1]["y1"] -= 2
    line(199, "ASSENZE FRUITO RESIDUO COMPETENZE FRUITO FRUITO COMP. RESIDUO" + (" FERIE" if extra else ""),
         [17, 410, 460, 513, 584, 634, 745, 790, 869])
    line(210, "RESIDUO", [684])
    line(218, "DEL MESE A.P. TOT. A.P. A.C. PAR. PAR." + (" EXTRA" if extra else ""),
         [404, 427, 469, 530, 590, 639, 748, 799, 869])
    n = (10 if extra else 8) + leave_hours
    for i in range(n):
        if leave_hours and i == n - 3:
            line(243 + i * 20,
                 "AAAA006A PERMESSO RETRIBUITO COMPARTO ART. 42 - 18 ORE "
                 "01:40 18:00 00:00 02:35 15:25 18:00 15:25",
                 [16.65, 104.65, 156, 218.6, 270, 298.2, 315, 326.7, 344],
                 [442.9, 565.2, 615.2, 665.2, 722.2, 775.9, 837.2])
            continue
        labels = f"AAAA{i:03d}A FERIE"
        amounts = " 1.0 0.0 9.0 0.0 1.0" + (" 8.0 8.0" if blank else " 8.0 9.0 8.0")
        line(243 + i * 20, labels + amounts + (" 0.0" if extra else ""), [16.65, 105],
             [443, 498, 565, 615, 665, 722] + ([] if blank else [776]) + [837, 909])
    y = 243 + (n - 1) * 20 + 26
    line(y, "PRESENZA PRESENZA IN FASCE PRESENZA LIQUIDATA IN FASCE", [17, 403, 454, 471, 637, 688, 745, 762])
    line(y + 74, "NUM. ORE DA LIQUIDARE: NUM. ORE DA RECUPERO:", [17, 45, 68, 85, 517, 545, 568, 585])
    line(y + 107, "FIRMA RESPONSABILE DI SERVIZIO FIRMA DIRIGENTE", [17, 51, 125, 142, 517, 551])
    line(y + 140, "SONO VISUALIZZATE NEL CARTELLINO MENSILE LE INFORMAZIONI CONSOLIDATE ALLA DATA DI STAMPA",
         [17, 45, 119, 142, 205, 250, 267, 342, 410, 438, 467, 484])
    line(965, "STAMPA DEL 29/02/2024 12.30.00 MATR. 1/1 FOGLIO 1", [17, 57, 78, 141, 821, 855, 912, 952])
    return dict(words=words, lines=rows, page_no=1, width=1000, height=1000)


@pytest.mark.parametrize("extra,blank", [(True, False), (False, True)])
def test_complete_form(extra, blank):
    layout = _layout(extra, blank)
    result = statement(layout)
    assert result == control(layout)
    assert result.period == "2024-02" and result.rows == (10 if extra else 8)
    assert len(result.partial_blanks) == (result.rows if blank else 0)


def _replace(layout, row, cell, text):
    word = layout["words"][layout["lines"][row]["word_indices"][cell]]
    word.update(text=text, x1=word["x0"] + len(text) * 5.701)


@pytest.mark.parametrize("row,cell,value", [
    (0, 7, "13/2024"), (0, 3, "08:00"), (1, 0, "TIMBRATURE"), (2, 3, "1"),
    (2, 7, "08:00"), (4, 2, "1"), (5, 2, "E"), (6, 1, "E0700"), (7, -1, "MENSA"),
    (8, 0, "SALDO"), (9, -1, "08:00"), (10, 0, "AAAE810A"), (10, 0, "AAAA001A"),
    (10, 1, "ENTRATA"), (10, 2, "800"), (10, 2, "E8:00"), (10, 2, "00:00"),
    (10, 2, "8.00"), (10, 2, "8,0"), (10, 2, "8.5"), (10, 2, "8.0"), (10, 3, "08"),
    (10, 4, "8.0"), (10, -2, "7.0"), (10, -1, "1.0"), (-5, -1, "U0800"),
    (-4, -1, "08:00"), (-3, -1, "U08:00"), (-2, -1, "0700"), (-1, 2, "30/02/2024"),
    (-1, 2, "31/01/2024"), (-1, 3, "24.00.00"), (-1, 5, "1/2"), (-1, 7, "2"),
])
def test_wrong_or_ambiguous_value(row, cell, value):
    layout = _layout()
    _replace(layout, row, cell, value)
    with pytest.raises(ValueError):
        statement(layout)


@pytest.mark.parametrize("field", ["x", "y", "line_id", "confidence"])
def test_moved_or_unbound(field):
    layout = _layout()
    t = layout["words"][layout["lines"][11]["word_indices"][2]]
    if field in ("x", "y"):
        t[field + "0"] += 8
        t[field + "1"] += 8
    else:
        t[field] = 1
    with pytest.raises(ValueError):
        statement(layout)


def _sheet(obstruction=False):
    with pymupdf.open() as pdf:
        page = pdf.new_page(width=200, height=100)
        page.insert_text((20, 50), "TEST", color=(0, 0, 0))
        if obstruction:
            page.draw_line((20, 70), (20, 90))
        x0, y0, x1, y1, *_ = page.get_text("words")[0]
        data = pdf.tobytes()
    key = sha256(data).hexdigest() + "-1"
    word = dict(text="TEST", x0=x0, y0=y0, x1=x1, y1=y1, line_id="L", word_index=0)
    layout = dict(width=200, height=100, page_no=1, words=[word], lines=[dict(line_id="L", word_indices=[0])])
    return data, key, layout


def test_surface_explicit_mandate_and_pixel_checks():
    data, key, layout = _sheet()
    authorized = {key: fingerprint(layout)}
    params = dict(authorized=authorized, scope_pin=fingerprint(authorized))
    result = inspect_surface(key, layout, read_pdf=lambda k: data, **params)
    assert result["glyphs"] == 4 and len(result["frames"]) == 3
    assert inspect_batch({key: layout}, read_pdf=lambda k: data, **params) == {key: result}
    with pytest.raises(ValueError, match="surface_scope"):
        inspect_batch({}, read_pdf=lambda k: pytest.fail("unexpected read"), **params)
    with pytest.raises(ValueError, match="pdf_identity"):
        inspect_surface(key, layout, read_pdf=lambda k: data + b"x", **params)
    for altered, k in [(layout, "0" * 64 + "-1"), (layout, key[:-1] + "2"), (dict(layout, width=210), key)]:
        with pytest.raises(ValueError, match="surface_scope"):
            inspect_surface(k, altered, read_pdf=lambda k: pytest.fail("unexpected read"), **params)
    layout["words"][0]["text"] = "T3ST"
    authorized[key] = fingerprint(layout)
    with pytest.raises(ValueError, match="glyph_text"):
        inspect_surface(key, layout, read_pdf=lambda k: data, authorized=authorized, scope_pin=fingerprint(authorized))
    data, key, layout = _sheet(True)
    authorized = {key: fingerprint(layout)}
    with pytest.raises(ValueError, match="drawing"):
        inspect_surface(key, layout, read_pdf=lambda k: data, authorized=authorized, scope_pin=fingerprint(authorized))


def test_accounting_variation_cannot_reuse_old_layout_pin():
    layout = _layout()
    before = statement(layout)
    key = "a" * 64 + "-1"
    authorized = {key: fingerprint(layout)}
    _replace(layout, 10, 2, "0.0")
    assert before == statement(layout)
    with pytest.raises(ValueError, match="surface_scope"):
        inspect_surface(key, layout, authorized=authorized, scope_pin=fingerprint(authorized),
                        read_pdf=lambda k: pytest.fail("unexpected read"))


@pytest.mark.parametrize("price,invalid", [
    ("9.15", False), ("23.59", False), ("24.00", False), ("24.01", True),
    ("16.60", True), ("30.01", True),
])
def test_price_requires_explicit_mode(price, invalid):
    lay = _layout(euro=price, meal=True)
    with pytest.raises(ValueError):
        statement(lay)
    assert statement(lay, euro=True) == control(lay, euro=True)
    assert statement(lay, euro=True).currency[2] is invalid
    with pytest.raises(ValueError):
        statement(_layout(), euro=True)


@pytest.mark.parametrize("cell,text", [
    (0, "E"), (1, "+"), (2, "ORE"), (3, "H12"), (4, "(ORA"), (4, "(EURO:"), (5, "1:23)"),
    (5, "1,23"), (5, "1.23)"), (6, "-"), (7, "9:01"), (7, "08.00"), (7, "E08.00"),
    (7, "23,59"), (7, "U0900"), (7, "0900"), (7, "23.5"), (7, "23.59U"),
])
def test_unsafe_price(cell, text):
    lay = _layout(euro="12.45")
    _replace(lay, 2, cell, text)
    with pytest.raises(ValueError):
        statement(lay, euro=True)


def test_moved_currency_and_meals():
    for row, col in [(2, 4), (2, 7), (7, 2)]:
        lay = _layout(euro="13.45", meal=True)
        t = lay["words"][lay["lines"][row]["word_indices"][col]]
        t["x0"] += 1
        t["x1"] += 1
        with pytest.raises(ValueError):
            statement(lay, euro=True)


@pytest.mark.parametrize("price", [None, "9.45"])
def test_hour_balance_needs_explicit_scope(price):
    layout = _layout(extra=False, leave_hours=True, meal=True, euro=price)
    for verify in (control, statement):
        with pytest.raises(ValueError):
            verify(layout, euro=bool(price))
        with pytest.raises(ValueError):
            verify(layout, leave_hours="True", euro=bool(price))
        assert verify(layout, leave_hours=True, euro=bool(price)).rows == 9
        with pytest.raises(ValueError):
            verify(_layout(leave_hours=True), leave_hours=True)
    with pytest.raises(ValueError):
        statement(layout, leave_hours=True, euro=not bool(price))


@pytest.mark.parametrize("cell,text", [
    (0, "AAAA002A"), (1, "ENTRATA"), (2, "TIMBRATURA"), (3, "USCITA"), (4, "ORA."),
    (5, "EU"), (6, "+"), (7, "17"), (8, "MIN"), (9, "02:36"), (9, "02:60"), (9, "01.40"),
    (9, "E1:40"), (9, "01:4U"), (10, "17:59"), (11, "00:01"), (12, "02:36"),
    (13, "15:24"), (14, "17:59"), (15, "15:26"),
])
def test_hour_role_and_minutes(cell, text):
    lay = _layout(extra=False, leave_hours=True)
    token = lay["words"][lay["lines"][16]["word_indices"][cell]]
    token["text"] = text
    for verify in (statement, control):
        with pytest.raises(ValueError):
            verify(lay, leave_hours=True)


@pytest.mark.parametrize("cell", range(16))
def test_hour_column_binding(cell):
    lay = _layout(extra=False, leave_hours=True)
    token = lay["words"][lay["lines"][16]["word_indices"][cell]]
    token["x0"] += 2
    token["x1"] += 2
    with pytest.raises(ValueError):
        statement(lay, leave_hours=True)


_DOUBLE = dict(euro=True, leave_hours=True, second_currency=True)


@pytest.mark.parametrize("price,invalid", [
    ("8.45", False), ("23.59", False), ("24.00", False), ("24.01", True), ("9.60", True),
])
def test_second_currency_needs_explicit_mode(price, invalid):
    lay = _layout(extra=False, leave_hours=True, euro="10.15", meal=True, second=price)
    form = statement(lay, **_DOUBLE)
    assert form.rows == 9 and form.second_currency[2] is invalid
    assert currency_control(lay) == (form.period, form.currency, form.second_currency)
    for field in _DOUBLE:
        with pytest.raises(ValueError):
            statement(lay, **dict(_DOUBLE, **{field: False}))
    with pytest.raises(ValueError):
        statement(lay, **dict(_DOUBLE, second_currency="False"))


@pytest.mark.parametrize("row,cell,value", [
    (1, 0, "TIMBRATURA"), (2, 0, "C"), (2, 5, "1.23)"), (3, 0, "B"), (3, 1, "+"),
    (3, 2, "INGRESS"), (3, 3, "TIMBRATUR"), (3, 4, "(ORE"), (3, 5, "1,23)"),
    (3, 5, "1:23)"), (3, 6, "-"), (3, 7, "8:15"), (3, 7, "0730"), (3, 7, "E8.15"),
    (3, 7, "9,15"), (3, 7, "08.15"), (3, 7, "7.5"), (4, 3, "1"),
])
def test_unsafe_second_currency(row, cell, value):
    lay = _layout(extra=False, leave_hours=True, euro="10.15", second="9.35")
    _replace(lay, row, cell, value)
    with pytest.raises(ValueError):
        statement(lay, **_DOUBLE)
    with pytest.raises(ValueError):
        currency_control(lay)


@pytest.mark.parametrize("slot", range(8))
@pytest.mark.parametrize("axis", ["x", "y"])
def test_second_currency_coordinates(slot, axis):
    lay = _layout(extra=False, leave_hours=True, euro="10.15", second="9.35")
    t = lay["words"][lay["lines"][3]["word_indices"][slot]]
    for side in "01":
        t[axis + side] += 1
    with pytest.raises(ValueError):
        statement(lay, **_DOUBLE)
    with pytest.raises(ValueError):
        currency_control(lay)


@pytest.fixture
def snapshot(request):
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
    values = getattr(request, "param", None)
    leave = isinstance(values, dict)
    second = values.get("second") if leave else None
    if leave:
        values = values["prices"]
    layouts = ([_layout(extra=not leave, leave_hours=leave, euro=x) for x in values]
               if values else [_layout(extra=not leave, leave_hours=leave) for _ in range(3)])
    if second:
        for i, price in zip((0, 3, 4), second, strict=True):
            layouts[i] = _layout(extra=False, leave_hours=True, euro=values[i], second=price)
    pins = list(map(fingerprint, layouts))
    keys = [ch * 64 + "-1" for ch in "abcde"[:len(layouts)]]
    for i, key in enumerate(keys):
        layout, pin = layouts[i], pins[i]
        db.execute("INSERT INTO documents VALUES('lot',?,?)", (i, json.dumps(dict(source_digest=key[:64]))))
        db.execute("INSERT INTO pages VALUES('lot',?,?,1)", (i, i))
        meta = dict(source_sha256=key[:64], employee_id=str(i), page=1, events=0, review_status="not_reviewed",
                    history_scope="unknown", review_history_present=False,
                    page_state="EXCLUDED", page_state_reason="not_attendance",
                    coverage_reason="independent_whole_page_evidence_missing")
        db.execute("INSERT INTO explorer_projection VALUES('lot',?,?,'effective')", (i, json.dumps(meta)))
        rec = dict(source_digest=key[:64], source_employee_id=str(i), page_ref=i, page_no=1,
                   events_extracted=0, events_dropped_missing_year_month=0, candidate_punches=0,
                   unmatched_punches=0, uncertain_signals=0, page_year=2024, page_month=2)
        page = dict(page_ref=i, page_record=rec, entities=[],
                    integration_context=dict(page=rec, period="2024-02", spatial_context=layout),
                    geometry=dict(layout_revision=pin, width=1000, height=1000),
                    diagnostics=dict(layout_revision=pin, signals=dict(native_text=True)))
        raw = zlib.compress(json.dumps(dict(page=page)).encode())
        db.execute("INSERT INTO detail_projection VALUES('lot',?,?)", (i, raw))
    db.execute("PRAGMA query_only=ON")
    receipt = dict(key=keys[0], layout=pins[0], glyphs=sum(len(w["text"]) for w in layouts[0]["words"]),
                   paths=0, frames=["d" * 64] * 3)
    args = dict(revision=1, population=set(keys), candidates={keys[0]: pins[0]}, euro=bool(values), leave_hours=leave,
                controls=dict(zip(keys[1:3], pins[1:3])), excluded=set(), reviewed_pdfs=set())
    if second:
        args.update(second_currency=True, currency_controls=dict(zip(keys[3:], pins[3:])))
    receipts = {keys[0]: receipt}
    yield db, dict(**args, expected_scope=scope_pin(**args), receipts=receipts,
                   expected_receipts=fingerprint(receipts))
    db.close()


def test_verified_replay_and_progress(snapshot, caplog):
    db, args = snapshot
    with caplog.at_level(logging.INFO):
        result = replay(db, **args)
    assert len(result["matched"]) == 1 and not result["held"]
    assert "matched=1 held=0 controls=2" in caplog.text
    assert "whole-page evidence" in caplog.text
    assert "TEST" not in caplog.text


@pytest.mark.parametrize("snapshot,expected", [
    (("15.30", "28.00", "31.47"), "unit_and_position"),
    (("29.12", "28.00", "31.47"), "outside_clock"),
    (("14.15", "14.15", "14.15"), None),
    (("14.15", "14.15", "25.15"), None),
], indirect=["snapshot"])
def test_receipt_requires_counterexamples(snapshot, expected):
    db, args = snapshot
    result = replay(db, **args)
    if expected:
        assert [x["currency"] for x in result["matched"].values()] == [expected]
    else:
        assert result["held"] == {"currency_controls": 1}
    with pytest.raises(ValueError):
        replay(db, **dict(args, euro=False))


@pytest.mark.parametrize("snapshot", [("15.30", "28.00", "31.47")], indirect=True)
@pytest.mark.parametrize("option", ["False", "True", 1, 0, None])
def test_currency_opt_in_requires_boolean(snapshot, option):
    db, args = snapshot
    with pytest.raises(ValueError):
        replay(db, **dict(args, euro=option))
    for verify in (control, statement):
        with pytest.raises(ValueError, match="currency_option"):
            verify(_layout(euro="15.30"), euro=option)


@pytest.mark.parametrize("snapshot", [{"prices": None}, {"prices": ("9.45", "41.20", "22.60")}], indirect=True)
def test_hour_proof_rejects_reuse_across_modes(snapshot):
    db, args = snapshot
    result = replay(db, **args)
    assert [r["rows"] for r in result["matched"].values()] == [9]
    for value in (False, None, "True", 1):
        with pytest.raises(ValueError):
            replay(db, **dict(args, leave_hours=value))


_PRICES = ("15.30", "28.00", "31.47", "35.40", "36.00")


@pytest.mark.parametrize("snapshot,expected", [
    (dict(prices=_PRICES, second=("7.12", "9.62", "45.50")), "unit_and_position"),
    (dict(prices=_PRICES, second=("26.05", "25.15", "26.05")), "outside_clock"),
    (dict(prices=_PRICES, second=("9.15", "25.15", "9.15")), None),
    (dict(prices=_PRICES[:-1] + ("19.00",), second=("9.15", "25.15", "31.00")), None),
], indirect=["snapshot"])
def test_second_currency_disjoint_proofs(snapshot, expected):
    db, args = snapshot
    result = replay(db, **args)
    if expected:
        row, = result["matched"].values()
        assert row["currency"] == "unit_and_position" and row["second_currency"] == expected
    else:
        assert result["held"] == {"second_currency_controls": 1}
    for changed in ({"currency_controls": None}, {"second_currency": False}, {"leave_hours": False},
                    {"euro": False}, {"second_currency": 1}):
        with pytest.raises(ValueError):
            replay(db, **dict(args, **changed))


@pytest.mark.parametrize("snapshot", [dict(prices=_PRICES, second=("7.12", "9.62", "45.50"))], indirect=True)
@pytest.mark.parametrize("other", ["controls", "candidates"])
def test_no_shared_second_currency_witness(snapshot, other):
    db, args = snapshot
    args["currency_controls"].update(args[other])
    seals = {"expected_scope", "receipts", "expected_receipts"}
    args["expected_scope"] = scope_pin(**{k: v for k, v in args.items() if k not in seals})
    queries = []
    db.set_trace_callback(queries.append)
    with pytest.raises(ValueError):
        replay(db, **args)
    assert not any("detail_projection" in sql for sql in queries)


@pytest.mark.parametrize("snapshot", [dict(prices=_PRICES, second=("7.12", "9.62", "45.50"))], indirect=True)
@pytest.mark.parametrize("row,cell,value", [(3, 2, "SETTORI"), (3, 5, "1.25)"), (2, 5, "2,23)")])
def test_second_currency_must_match_both_printed_clauses(snapshot, row, cell, value):
    db, args = snapshot
    raw = db.execute("SELECT payload FROM detail_projection WHERE ref=3").fetchone()[0]
    detail = json.loads(zlib.decompress(raw))
    page = detail["page"]
    lay = page["integration_context"]["spatial_context"]
    _replace(lay, row, cell, value)
    pin = fingerprint(lay)
    page["geometry"]["layout_revision"] = page["diagnostics"]["layout_revision"] = pin
    db.execute("PRAGMA query_only=OFF")
    db.execute("UPDATE detail_projection SET payload=? WHERE ref=3", (zlib.compress(json.dumps(detail).encode()),))
    db.execute("PRAGMA query_only=ON")
    args["currency_controls"]["d" * 64 + "-1"] = pin
    seals = {"expected_scope", "receipts", "expected_receipts"}
    args["expected_scope"] = scope_pin(**{k: v for k, v in args.items() if k not in seals})
    result = replay(db, **args)
    assert not result["matched"] and result["held"] == {"second_currency_controls": 1}


def test_slow_phase_heartbeat_and_insufficient_controls(snapshot, caplog, monkeypatch):
    db, args = snapshot
    original = proof._snapshot

    def wait(*params):
        time.sleep(.04)
        return original(*params)

    monkeypatch.setattr(proof, "_snapshot", wait)
    monkeypatch.setattr(proof, "progress_operation",
                        lambda name, interval: progress_operation(name, interval=.01))
    db.execute("PRAGMA query_only=OFF")
    db.execute("UPDATE explorer_projection SET payload=json_set(payload,'$.employee_id','1') WHERE ref=2")
    raw = db.execute("SELECT payload FROM detail_projection WHERE ref=2").fetchone()[0]
    detail = json.loads(zlib.decompress(raw))
    detail["page"]["page_record"]["source_employee_id"] = "1"
    db.execute("UPDATE detail_projection SET payload=? WHERE ref=2", (zlib.compress(json.dumps(detail).encode()),))
    db.execute("PRAGMA query_only=ON")
    with caplog.at_level(logging.INFO):
        result = replay(db, **args)
    assert not result["matched"] and result["held"] == {"insufficient_controls": 1}
    assert "heartbeat" in caplog.text and "held=1" in caplog.text


@pytest.mark.parametrize("veto", ["archive", "control", "drift", "alias", "manual", "history", "event"])
def test_fail_before_detail(snapshot, veto):
    db, args = snapshot
    key = next(iter(args["candidates"]))
    db.execute("PRAGMA query_only=OFF")
    if veto == "archive":
        args["excluded"].add(key)
    elif veto == "control":
        args["controls"].popitem()
    elif veto == "drift":
        args["receipts"][key]["glyphs"] -= 1
    elif veto == "alias":
        db.execute("INSERT INTO pages VALUES('lot',0,4,1)")
    else:
        table = dict(manual="sources", history="canonical_review_history", event="ready_projection")[veto]
        db.execute(f"INSERT INTO {table} VALUES('lot',0)")
    db.execute("PRAGMA query_only=ON")
    queries = []
    db.set_trace_callback(queries.append)
    with pytest.raises(ValueError):
        replay(db, **args)
    assert not any("detail_projection" in sql for sql in queries)


@pytest.mark.parametrize("ref", [0, 1])
@pytest.mark.parametrize("mutation", [
    "json_remove(payload,'$.review_history_present')",
    "json_set(payload,'$.review_history_present',NULL)",
    "json_set(payload,'$.revision_statuses',json_array(1))",
])
def test_unqualified_history_fails_before_detail(snapshot, ref, mutation):
    db, args = snapshot
    db.execute("PRAGMA query_only=OFF")
    db.execute(f"UPDATE explorer_projection SET payload={mutation} WHERE ref=?", (ref,))
    db.execute("PRAGMA query_only=ON")
    calls = []
    db.set_trace_callback(calls.append)
    with pytest.raises(ValueError):
        replay(db, **args)
    assert not any("detail_projection" in sql for sql in calls)
