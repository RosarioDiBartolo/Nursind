import pytest

from core.tools.consegna.plan import DOCUMENTED_LONG_SHIFTS, LONG_SHIFTS, discover
from core.tools.consegna.service import build


def test_index_selects_operational_lots_and_checks_before_writing(tmp_path):
    from conftest import declare_lot
    for lot in ("Citta/A", "Citta/B", "Altra"):
        root = declare_lot(tmp_path, lot)
        quote = DOCUMENTED_LONG_SHIFTS if lot.startswith("Citta/") else "Da confermare."
        (root.parent / "Quesito.md").write_text("> " + quote, encoding="utf-8")
    groups = {g.name: g for g in discover(tmp_path)}
    city, other = groups['Citta'], groups['Altra']
    assert (city.name, city.rule, len(city.roots)) == ("Citta", LONG_SHIFTS, 2)
    assert other.rule == "in_attesa"
    before = set(tmp_path.iterdir())
    with pytest.raises(ValueError, match="filter_midnight"):
        build(tmp_path, tmp_path / "Consegna", 1)
    assert set(tmp_path.iterdir()) == before
    declare_lot(tmp_path, 'Citta')
    with pytest.raises(ValueError, match="sovrapposti"):
        discover(tmp_path)
