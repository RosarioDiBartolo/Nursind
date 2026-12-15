from copy import deepcopy

from pdfminer.high_level import extract_text

from core.tools.consegna.lacune import export_lacune, regenerate
from core.tools.recupero_lacune.inventory import read_rows


def test_only_extraction_gaps_are_exported(tmp_path):
    base = dict(dipendente="Persona", nome="cartellino.pdf", eventi="2",
                pagine_errori="", pagine_errori_estrazione="",
                senza_coppia="1", pagine_senza_coppia="3", mezzanotte_filtrate="1",
                esito="Timbrature di mezzanotte filtrate / Timbrature senza coppia")
    rows = [dict(base, id="unpaired"),
            dict(base, id="zero", eventi="0", esito="Senza eventi estratti"),
            dict(base, id="parse", pagine_errori="2",
                 esito="Errore di parsing pagina / Timbrature senza coppia"),
            dict(base, id="partial", pagine_errori_estrazione="4",
                 esito="Estrazione parziale / Timbrature di mezzanotte filtrate"),
            dict(base, id="valid", senza_coppia="0", mezzanotte_filtrate="0")]
    before = deepcopy(rows)
    assert export_lacune("Gruppo", tmp_path, rows) == 3
    result = list(read_rows(tmp_path / "lacune_file.csv"))
    assert [r["id"] for r in result] == ["zero", "parse", "partial"]
    assert rows == before
    assert all("Timbrature" not in r["esito"] for r in result)
    text = extract_text(tmp_path / "lacune_file.pdf")
    assert "senza coppia" not in text
    assert "Estrazione parziale" in text


def test_regenerate_only_changes_gap_files(tmp_path, write_csv):
    folder = tmp_path / "Gruppo"
    write_csv(folder / "copertura_file.csv", [dict(
        dipendente="Persona", nome="ok.pdf", eventi="1", pagine_errori="",
        pagine_errori_estrazione="", esito="Timbrature senza coppia")])
    (folder / "conteggi.csv").write_bytes(b"preserve counts")
    before = {p: p.read_bytes() for p in folder.iterdir()}
    regenerate(tmp_path)
    assert all(p.read_bytes() == content for p, content in before.items())
    assert list(read_rows(folder / "lacune_file.csv")) == []
    assert "Nessuna lacuna" in extract_text(folder / "lacune_file.pdf")


def test_semantic_export_selects_only_critical_files_and_pages(tmp_path):
    base = dict(lotto="LOT", dipendente="Persona", nome="cartellino.pdf", eventi="2",
                pagine_errori="9", pagine_errori_estrazione="8", pagine_senza_coppia="7",
                esito="Errore di parsing pagina")
    rows = [dict(base, id="high"), dict(base, id="critical"),
            dict(base, lotto="OTHER", id="critical")]
    before = deepcopy(rows)
    selected = {("LOT", "critical"): dict(pages=[2, 4], counts={"critical": 3})}
    assert export_lacune("Gruppo", tmp_path, rows, critical=selected) == 1
    result = list(read_rows(tmp_path / "lacune_file.csv"))
    assert len(result) == 1 and result[0]["id"] == "critical" and result[0]["lotto"] == "LOT"
    assert result[0]["pagine_lacune_critiche"] == "2, 4"
    assert result[0]["lacune_critiche"] == "3"
    assert "pagine_errori" not in result[0] and rows == before
    assert "pagine 2, 4" in extract_text(tmp_path / "lacune_file.pdf")
    assert export_lacune("Gruppo", tmp_path, rows, critical={}) == 0
    assert list(read_rows(tmp_path / "lacune_file.csv")) == []


def test_ai_only_residual_export(tmp_path):
    base = dict(lotto="LOT", id="a", dipendente="Persona", nome="file.pdf", eventi="3",
                esito="Con eventi")
    selected = {("LOT", "a"): dict(pages=[2], counts={"ai_not_recovered": 3},
        page_details={"2": dict(counts={"ai_not_recovered": 3}, reasons={"missing_period": 3})})}
    assert export_lacune("Gruppo", tmp_path, [base], critical=selected) == 1
    row = list(read_rows(tmp_path / "lacune_file.csv"))[0]
    assert row["pagine_osservazioni_non_integrate"] == "2"
    assert row["osservazioni_ai_non_integrate"] == "3"
    assert row["lacune_critiche"] == "0"
    assert "missing_period: 3" in row["motivi_osservazioni"]
