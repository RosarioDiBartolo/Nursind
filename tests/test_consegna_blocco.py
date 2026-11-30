import json
from pathlib import Path

import pytest

from core.tools.consegna.plan import DOCUMENTED_LONG_SHIFTS, LONG_SHIFTS, discover
from core.tools.consegna.service import build


def test_index_selects_operational_lots_and_checks_before_writing(tmp_path):
    runs = []
    for lot in ("Citta/A", "Citta/B", "Citta", "Altra"):
        folder = tmp_path / lot
        folder.mkdir(parents=True, exist_ok=True)
        config = folder / "pipeline.json"
        config.write_bytes(Path("pipeline.example.json").read_bytes())
        if lot == "Citta":
            continue
        quote = DOCUMENTED_LONG_SHIFTS if lot.startswith("Citta/") else "Da confermare."
        (folder / "Quesito.md").write_text("> " + quote, encoding="utf-8")
        runs.append({"config": config.relative_to(tmp_path).as_posix()})
    index = tmp_path / "indice.json"
    index.write_text(json.dumps({"runs": runs}))
    city, other = discover(tmp_path)
    assert (city.name, city.rule, len(city.roots)) == ("Citta", LONG_SHIFTS, 2)
    assert other.rule == "in_attesa"
    before = set(tmp_path.iterdir())
    with pytest.raises(ValueError, match="filter_midnight"):
        build(tmp_path, tmp_path / "Consegna", 1)
    assert set(tmp_path.iterdir()) == before
    index.write_text(json.dumps({"runs": runs + [{"config": "Citta/pipeline.json"}]}))
    with pytest.raises(ValueError, match="sovrapposti"):
        discover(tmp_path)
