"""Synthetic authorization sheets and a read-only replay on an in-memory database."""
import copy
import json
import logging
import sqlite3
import time
import zlib

import pytest

from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation
from core.workspace import administrative_authorization_proof as proof
from core.workspace.administrative_authorization import authorization


def _layout(page=4, badge="1210", month="MARZO", unit="ALFA E BETA", number=2,
            balances=0, code="ABC12", carry=True):
    words, lines = [], []

    def line(y, text, left, pitch=8.10, height=9.54):
        lid = str(len(lines))
        lines.append(dict(line_id=lid, word_indices=[]))
        for token, x in zip(text.split(), left, strict=True):
            i = len(words)
            lines[-1]["word_indices"].append(i)
            words.append(dict(word_index=i, line_id=lid, text=token, x0=x, x1=x + pitch * len(token),
                              y0=y - height / 2, y1=y + height / 2))

    line(7, f"STAMPA DEL 04/07/2025 09.30.12 {number}", [12, 68, 100, 189, 978])
    line(22, "ASP DI RAGUSA", [428, 472, 506], 11.13, 13.10)
    title = f"RILEVAZIONE DEL MESE DI {month} 2025"
    x = 500 - len(title) * 9.07 / 2
    columns = []
    for token in title.split():
        columns.append(x)
        x += 9.07 * (1 + len(token))
    line(40, title, columns, 9.07, 10.68)
    line(58, f"BADGE: {badge} COGNOME: PROVA NOME: TEST QLF: LIVELLO BASE",
         [22, 86, 140, 226, 393, 447, 602, 646, 720])
    line(77, "TIPO R.: RUOLO ATTIVO SEDE: PIANO U.O: " + unit,
         [140, 180, 226, 286, 393, 447, 602, 646, 700, 730])
    if balances:
        amounts = "0 0 170 0 40 130"
        minutes = ("00.00 00.00 04.00 00.00 01.25 02.35" if carry
                   else "00.00 00.00 04.50 00.00 01.15 03.35")
        cols = [385, 495, 592, 686, 796, 917]
        if balances >= 4:
            for i in range(balances - 2):
                line(91 + i * 14, "TEST", [22])
        elif balances == 3:
            line(91, "0161 ( RIEPIL 4", [22, 78, 98, 385])
        if balances > 1:
            line(91 + 14 * (balances - 2),
                 "AB12 ( RECORD NUMERO (TIPO. 100%) " + (amounts if balances >= 4 else minutes),
                 [22, 78, 98, 155, 211, 267] + cols)
        line(91 + 14 * (balances - 1) + int(balances == 5),
             code + " ( RECORD NUMERO A (TIPO. 100%) " + amounts,
             [22, 78, 98, 155, 211, 227, 283] + cols)
    shift = 15 + 14 * (balances - 1) if balances else 0
    line(92 + shift, "ABC.DEF. ____________________ PER AUTORIZZAZIONE A LIQUIDARE ______",
         [22, 94, 264, 296, 417, 433, 513])
    line(112 + shift, "AB.CD.EF.____________________ PER AUTORIZZAZIONE A COMPENSARE _____",
         [22, 264, 296, 417, 433, 521])
    line(148 + shift - int(bool(balances)), "AVVERTENZE: VEDI RETRO", [376, 489, 530])
    return dict(words=words, lines=lines, page_no=page, width=1000, height=1000)


def _replace(layout, row, slot, text):
    w = layout["words"][layout["lines"][row]["word_indices"][slot]]
    w.update(text=text, x1=w["x0"] + len(text) * 8.10)


def _seal(args):
    args["expected_scope"] = proof.scope_pin(**{k: v for k, v in args.items()
                                                if k != "receipts" and not k.startswith("expected_")})
    args["expected_receipts"] = fingerprint(args["receipts"])


@pytest.fixture
def snapshot(request):
    options = getattr(request, "param", {})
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
    docs = ("a", "b", "c", "d", "e", "f", "0") if options.get("balances") else ("a", "b", "c")
    for d in docs:
        db.execute("INSERT INTO documents VALUES('lot',?,?)", (d, json.dumps(dict(source_digest=d*64))))
    candidates, controls, receipts = {}, {}, {}
    refs = [("a", 4), ("b", 2), ("b", 4), ("c", 2), ("c", 4)]
    refs.extend((d, 2) for d in docs[3:])
    integer_controls, carry_controls = {}, {}
    for ref, (d, page) in enumerate(refs):
        owner = options.get("owners", {}).get(ref, d)
        key = f"{d*64}-{page}"
        month = options.get("months", {}).get(ref, "MARZO" if page == 4 else "GENNAIO")
        n = 3 if month == "MARZO" else 1
        layout = _layout(page, options.get("badges", {}).get(ref, str(1000 + docs.index(d))), month,
                         options.get("units", {}).get(ref, "ALFA E BETA"),
                         balances={0: options.get("balances", 0), 5: 4, 6: 5, 7: 3, 8: 3}.get(ref, 0),
                         code=options.get("codes", {}).get(ref, "ABC12"))
        pin = fingerprint(layout)
        if ref in (5, 6):
            integer_controls[key] = pin
        elif ref in (7, 8):
            carry_controls[key] = pin
        elif ref:
            controls[key] = pin
        else:
            candidates[key] = pin
            receipts[key] = dict(key=key, layout=pin, glyphs=sum(len(w["text"]) for w in layout["words"]),
                                 paths=1, frames=["d"*64]*3)
        db.execute("INSERT INTO pages VALUES('lot',?,?,?)", (d, ref, page))
        meta = dict(source_sha256=d*64, page=page, employee_id=owner, events=0, review_status="not_reviewed",
                    history_scope="unknown", review_history_present=False, page_state="EXCLUDED",
                    page_state_reason="not_attendance", coverage_reason="independent_whole_page_evidence_missing")
        db.execute("INSERT INTO explorer_projection VALUES('lot',?,?,'effective')", (ref, json.dumps(meta)))
        rec = dict(source_digest=d*64, source_employee_id=owner, page_ref=ref, page_no=page,
                   events_extracted=0, events_dropped_missing_year_month=0, candidate_punches=0,
                   unmatched_punches=0, uncertain_signals=0, page_year=2025, page_month=n)
        payload = dict(page=dict(page_ref=ref, page_record=rec, entities=[],
                                 integration_context=dict(page=rec, period=f"2025-{n:02}", spatial_context=layout),
                                 geometry=dict(layout_revision=pin, width=1000, height=1000),
                                 diagnostics=dict(layout_revision=pin, signals=dict(native_text=True))))
        db.execute("INSERT INTO detail_projection VALUES('lot',?,?)", (ref, zlib.compress(json.dumps(payload).encode())))
    db.execute("PRAGMA query_only=ON")
    args = dict(revision=1, population=set(candidates | controls | integer_controls | carry_controls),
                candidates=candidates, controls=controls,
                header_only={k for k in controls if k.endswith("-4")}, reviewed_pdfs=set(), excluded=set(),
                receipts=receipts)
    if integer_controls:
        args.update(integer_controls=integer_controls, carry_controls=carry_controls)
    _seal(args)
    try:
        yield db, args
    finally:
        db.close()


@pytest.mark.parametrize("number,page", [(2, 2), (2, 7), (6, 6)])
def test_whole_vs_header(number, page):
    lay = _layout(number=number, page=page)
    form = authorization(lay)
    assert form.printed == number and form.period == "2025-03" and form.footer
    witness = authorization(lay, header_only=True)
    assert not witness.footer and witness.heading == form.heading and form.fields == witness.fields
    _replace(lay, -3, -1, "E12:45")
    assert authorization(lay, header_only=True) == witness
    with pytest.raises(ValueError):
        authorization(lay)


@pytest.mark.parametrize("row,slot,text", [
    (0, 0, "USCITA"), (0, 2, "31/02/2025"), (0, 3, "25.15.07"), (0, 4, "3"),
    (3, 0, "ORA:"), (3, 1, "U0710"), (3, 3, "E"), (3, 3, "ORARIO"),
    (4, 0, "ORAR"), (4, 5, "12.00"), (4, 7, "U"), (4, 8, "U"), (4, 8, "12:45"),
    (4, 8, "E0415"), (4, 9, "INGRESSO"), (4, 9, "2"), (-3, -1, "07:59"),
    (-2, -1, "08.30"), (-1, 0, "TIMBRATURE"),
])
def test_no_stray_clocks(row, slot, text):
    lay = _layout()
    _replace(lay, row, slot, text)
    with pytest.raises(ValueError):
        authorization(lay)


@pytest.mark.parametrize("line", range(8))
@pytest.mark.parametrize("axis", ["x", "y"])
def test_extra_word_and_displacement(line, axis):
    lay = _layout()
    word = lay["words"][lay["lines"][line]["word_indices"][0]]
    for edge in "01":
        word[axis+edge] += 4
    with pytest.raises(ValueError):
        authorization(lay)
    lay = _layout()
    lay["words"].append(dict(word, text="E1234", x0=870, x1=910.5, word_index=len(lay["words"])))
    with pytest.raises(ValueError):
        authorization(lay)


@pytest.mark.parametrize("mode", [None, "no", 0, 1, 2])
def test_header_only_is_explicit(mode):
    with pytest.raises(ValueError):
        authorization(_layout(), header_only=mode)


def test_replay_progress(snapshot, caplog):
    db, args = snapshot
    with caplog.at_level(logging.INFO):
        result = proof.replay(db, **args)
    assert not result["held"] and set(result["matched"]) == set(args["candidates"])
    assert next(iter(result["matched"].values()))["local_number"]
    assert "printed fields" in caplog.text and "matched=1 held=0" in caplog.text
    assert "snapshot consistency" in caplog.text


@pytest.mark.parametrize("snapshot,reason", [
    ({"months": {4: "GENNAIO"}}, "local_number"),
    ({"units": {0: "ZETA E BETA"}}, "field_controls"),
    ({"units": {0: "ALFA 1 BETA"}}, "field_controls"),
    ({"units": {1: "ZETA E BETA", 2: "ZETA E BETA"}}, "field_controls"),
], indirect=["snapshot"])
def test_evidence_without_independent_controls(snapshot, reason):
    db, args = snapshot
    result = proof.replay(db, **args)
    assert not result["matched"] and result["held"] == {reason: 1}


@pytest.mark.parametrize("snapshot", [
    {"owners": {1: "a"}}, {"badges": {1: "1000"}}, {"badges": {1: "9099"}},
], indirect=True)
def test_owner_or_badge_collision(snapshot):
    with pytest.raises(ValueError):
        proof.replay(snapshot[0], **snapshot[1])


def test_missing_surface_never_confirms(snapshot):
    db, args = snapshot
    args["receipts"].clear()
    _seal(args)
    result = proof.replay(db, **args)
    assert result["held"] == {"missing_surface": 1} and not result["matched"]


def test_header_cannot_serve_as_complete_form(snapshot):
    db, args = snapshot
    args["header_only"] = set(args["controls"])
    _seal(args)
    result = proof.replay(db, **args)
    assert result["held"] == {"form_controls": 1} and not result["matched"]


@pytest.mark.parametrize("field", ["population", "controls", "candidates", "receipts", "header_only"])
def test_input_loss(snapshot, field):
    db, args = snapshot
    args[field].clear()
    with pytest.raises(ValueError):
        proof.replay(db, **args)


@pytest.mark.parametrize("mode", range(8))
def test_guard_before_attestation(snapshot, mode):
    db, args = snapshot
    k = next(iter(args["candidates"]))
    if mode == 0:
        args["reviewed_pdfs"].add(k[:64])
    elif mode == 1:
        args["excluded"].add(next(iter(args["controls"])))
    elif mode == 2:
        args["controls"].update(args["candidates"])
    elif mode == 3:
        args["header_only"].add(k)
    elif mode == 4:
        args["receipts"][k]["glyphs"] += 1
    elif mode == 5:
        args["receipts"][k]["frames"][0] = "invalid"
    elif mode == 6:
        args["candidates"][k] = "f"*64
        args["receipts"][k]["layout"] = args["candidates"][k]
    else:
        args["revision"] += 1
    _seal(args)
    with pytest.raises(ValueError):
        proof.replay(db, **args)


@pytest.mark.parametrize("table", ["sources", "ready_projection", "canonical_review_history"])
@pytest.mark.parametrize("ref", [0, 1, 4])
def test_metadata_veto_before_layout(snapshot, table, ref, monkeypatch):
    db, args = snapshot
    db.execute("PRAGMA query_only=OFF")
    db.execute(f"INSERT INTO {table} VALUES('lot',?)", (ref,))
    db.execute("PRAGMA query_only=ON")
    monkeypatch.setattr(proof, "_read", lambda *_: pytest.fail("layout opened"))
    with pytest.raises(ValueError):
        proof.replay(db, **args)


def test_stall_and_scope_change(snapshot, caplog, monkeypatch):
    db, args = snapshot
    read = proof._read
    before = copy.deepcopy(args)

    def wait(*params):
        time.sleep(.12)
        return read(*params)

    def progress(label, **kwargs):
        return progress_operation(label, **dict(kwargs, interval=.02))

    monkeypatch.setattr(proof, "_read", wait)
    monkeypatch.setattr(proof, "progress_operation", progress)
    with caplog.at_level(logging.INFO):
        assert proof.replay(db, **args)["matched"]
    assert args == before and "heartbeat" in caplog.text

    def changed(*params):
        args["excluded"].add("f"*64+"-1")
        return read(*params)

    monkeypatch.setattr(proof, "_read", changed)
    with pytest.raises(ValueError):
        proof.replay(db, **args)


@pytest.mark.parametrize("count", (1, 2, 3))
def test_balance_opt_in(count):
    lay = _layout(balances=count)
    with pytest.raises(ValueError):
        authorization(lay)
    form = authorization(lay, balance_mode="statement")
    assert len(form.balances) == count and form.footer
    with pytest.raises(ValueError):
        authorization(lay, header_only=True, balance_mode="statement")


@pytest.mark.parametrize("mode", [False, True, 1, "quantity", ""])
def test_mode_is_explicit(mode):
    with pytest.raises(ValueError):
        authorization(_layout(balances=3), balance_mode=mode)


@pytest.mark.parametrize("row,slot,text", [
    (-4, 0, "E1234"), (-4, 2, "BADGES"), (-4, 4, "U"), (-4, 6, "1730"),
    (-4, 7, "1"), (-4, 8, "2"), (-4, 9, "171"), (-4, 10, "4"), (-4, 11, "41"), (-4, 12, "131"),
    (-5, 0, "1234"), (-5, 2, "TIMBRO"), (-5, 3, "DIVERS"), (-5, 5, "105%)"),
    (-5, 6, "01.00"), (-5, 7, "00.01"), (-5, 8, "03.60"), (-5, 9, "00.03"),
    (-5, 10, "01.26"), (-5, 11, "02:35"), (-5, 11, "02.35U"),
    (-6, 0, "0141"), (-6, 0, "0815"), (-6, 1, "E"), (-6, 2, "USCITA"), (-6, 3, "32"),
])
def test_balance_reject_clock_marker_or_wrong_split(row, slot, text):
    lay = _layout(balances=3)
    _replace(lay, row, slot, text)
    with pytest.raises(ValueError):
        authorization(lay, balance_mode="statement")


@pytest.mark.parametrize("row", [-4, -5, -6])
@pytest.mark.parametrize("axis", ["x", "y"])
def test_balance_position_and_extra_cells(row, axis):
    lay = _layout(balances=3)
    w = lay["words"][lay["lines"][row]["word_indices"][-1]]
    for edge in "01":
        w[axis + edge] += 4
    with pytest.raises(ValueError):
        authorization(lay, balance_mode="statement")
    lay = _layout(balances=3)
    lay["words"].append(dict(w, text="E", word_index=len(lay["words"]), x0=960, x1=968.1))
    with pytest.raises(ValueError):
        authorization(lay, balance_mode="statement")


def test_control_roles():
    first = authorization(_layout(balances=4), balance_mode="integer")
    second = authorization(_layout(balances=3), balance_mode="carry")
    assert not first.footer and not second.footer and first.balances == second.balances[:2]
    with pytest.raises(ValueError):
        authorization(_layout(balances=3, carry=False), balance_mode="carry")
    with pytest.raises(ValueError):
        authorization(_layout(balances=4), balance_mode="statement")
    with pytest.raises(ValueError):
        authorization(_layout(balances=3), balance_mode="integer")
    lay = _layout(balances=4)
    _replace(lay, -5, -1, "140")
    _replace(lay, -5, -2, "30")
    with pytest.raises(ValueError):
        authorization(lay, balance_mode="integer")
    for i in (-5, -4):
        _replace(lay, i, -4, "150")
        _replace(lay, i, -2, "30")
        _replace(lay, i, -1, "120")
    with pytest.raises(ValueError):
        authorization(lay, balance_mode="integer")


@pytest.mark.parametrize("mode,count", [("integer", 4), ("carry", 3)])
def test_two_digits_cannot_prove_incompatible_hmm(mode, count):
    lay = _layout(balances=count)
    for row in ([-4, -5] if mode == "integer" else [-4]):
        _replace(lay, row, -4, "70")
        _replace(lay, row, -1, "30")
    with pytest.raises(ValueError, match="control_shape"):
        authorization(lay, balance_mode=mode)


@pytest.mark.parametrize("row", [-4, -5, -6])
def test_last_numeric_position_is_fixed(row):
    lay = _layout(balances=3)
    word = lay["words"][lay["lines"][row]["word_indices"][-1]]
    for edge in "01":
        word["x"+edge] += 1
    with pytest.raises(ValueError):
        authorization(lay, balance_mode="statement")


@pytest.mark.parametrize("snapshot", [{"balances": 1}, {"balances": 2}, {"balances": 3}], indirect=True)
def test_balance_replay(snapshot, caplog):
    db, args = snapshot
    with caplog.at_level(logging.INFO):
        out = proof.replay(db, **args)
    assert next(iter(out["matched"].values()))["balances"] in (1, 2, 3)
    assert not out["held"] and "controls=8" in caplog.text
    controls = args.pop("integer_controls")
    with pytest.raises(ValueError):
        _seal(args)
    args["integer_controls"] = args.pop("carry_controls")
    args["carry_controls"] = controls
    with pytest.raises(ValueError):
        proof.replay(db, **args)


@pytest.mark.parametrize("snapshot", [{"balances": 3, "codes": {ref: "ABC13"}} for ref in (0, 5, 7)], indirect=True)
def test_missing_joint_descriptions(snapshot):
    db, args = snapshot
    out = proof.replay(db, **args)
    assert not out["matched"] and out["held"] == {"balance_controls": 1}


@pytest.mark.parametrize("snapshot", [{"balances": 2, "owners": {5: "a"}}, {"balances": 3, "owners": {7: "b"}},
                                     {"balances": 1, "owners": {6: "f"}}], indirect=True)
def test_independent_balance_controls(snapshot, monkeypatch):
    db, args = snapshot
    monkeypatch.setattr(proof, "_read", lambda *_: pytest.fail("layout opened"))
    with pytest.raises(ValueError):
        proof.replay(db, **args)
