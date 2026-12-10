"""Resolve delivery groups and counting rules from a block's operational inventory."""

import json
from dataclasses import dataclass, field
from pathlib import Path

from core.config import load_pipeline_config
from core.tools.consegna.scopes import GROUPS, QUESTIONS


LONG_SHIFTS = "oltre_6_ore_con_festivi"
DOCUMENTED_LONG_SHIFTS = (
    "Fare conteggi per turni superiori alle 6 ore, suddivisi tra turni antimeridiani, "
    "pomeridiani e notturni, nonché per tutti i turni festivi per tutti i ricorrenti."
)


@dataclass
class DeliveryGroup:
    name: str
    rule: str
    question: str
    roots: list[Path] = field(default_factory=list)

    @property
    def columns(self):
        if self.rule == LONG_SHIFTS:
            categories = ["M", "P", "N", "festivi"]
        elif self.rule in ("ragusa", "in_attesa"):
            categories = ["M", "P", "N"]
        else:
            categories = self.rule.split()
        fields = ["dipendente", "anno", *categories, "totale"]
        if self.rule == "ragusa":
            fields.append("di_cui_oltre_6_ore")
        return fields


def inside(block, relative):
    path = (block / relative).resolve()
    if not path.is_relative_to(block) or path == block:
        raise ValueError(f"Percorso esterno al blocco: {relative}")
    return path


def discover(block):
    index = block / "indice.json"
    if not index.is_file() and (block / "struttura_perimetri.json").is_file() and all((block / name).is_dir() for name in GROUPS):
        groups = []
        for name, (rule, lots) in GROUPS.items():
            question = QUESTIONS[rule]
            if name.startswith("Ragusa"):
                rule = "ragusa"
                question = "Quanti turni di mattina, pomeriggio e notte risultano per dipendente e anno e quanti superano le sei ore?"
            groups.append(DeliveryGroup(name, rule, question, [block / name / lot for lot in lots]))
        return groups

    if index.is_file():
        runs = json.loads(index.read_text(encoding="utf-8-sig"))["runs"]
    else:
        configs = sorted(block.rglob("pipeline.json"))
        runs = [{"config": p.relative_to(block)} for p in configs]
    groups = {}
    selected = set()
    for run in runs:
        config = inside(block, run["config"])
        scope = config.parent
        if scope == block or any(scope == p or scope in p.parents or p in scope.parents for p in selected):
            raise ValueError(f"Lotti sovrapposti: {scope}. Elencare i soli lotti operativi in indice.json.")
        selected.add(scope)
        name = run.get("gruppo", scope.relative_to(block).parts[0])
        if not name or Path(name).name != name or name in {".", ".."}:
            raise ValueError(f"Nome gruppo non valido: {name}")
        root = inside(block, load_pipeline_config(config).output_dir_stem)
        if "artifacts" in run and inside(block, run["artifacts"]) != root:
            raise ValueError(f"Percorso artifacts diverso dal config: {config}")
        question_path = inside(block, run.get("quesito", scope / "Quesito.md"))
        source = question_path.read_text(encoding="utf-8-sig") if question_path.is_file() else ""
        quote = next((line[1:].strip() for line in source.splitlines() if line.startswith(">")), "")
        rule = run.get("criterio")
        if rule is None:
            rule = LONG_SHIFTS if quote == DOCUMENTED_LONG_SHIFTS and run.get("quesito_status", "documentato") == "documentato" else "in_attesa"
        if rule not in (*QUESTIONS, LONG_SHIFTS, "in_attesa"):
            raise ValueError(f"Criterio sconosciuto per {scope}: {rule}")
        question = quote or QUESTIONS.get(rule) or source.strip() or "Quesito da confermare."
        if rule == LONG_SHIFTS and not quote:
            question = DOCUMENTED_LONG_SHIFTS
        group = groups.setdefault(name, DeliveryGroup(name, rule, question))
        if group.rule != rule or group.question != question:
            raise ValueError(f"Quesiti diversi nei lotti di {name}: separare i gruppi di consegna.")
        if any(root in g.roots for g in groups.values()):
            raise ValueError(f"Artefatti duplicati: {root}")
        group.roots.append(root)
    if not groups:
        raise ValueError(f"Nessun lotto operativo in {block}")
    return list(groups.values())


def prerequisites(groups, *, semantic=False):
    required = ("scan/included.index.json", "documents/included_documents.index.json",
                "documents/excluded_documents.index.json", "events/pages.csv",
                "events/events.csv", "events/events.cleaned.csv")
    issues = []
    for group in groups:
        for root in group.roots:
            required_files = required[:3] if semantic else required
            missing = [name for name in required_files if not (root / name).is_file()]
            if missing:
                issues.append(f"{root}: mancano {', '.join(missing)}")
            elif semantic:
                from core.semantic.delivery import delivery_sources
                try:
                    delivery_sources(root)
                except (OSError,ValueError,RuntimeError,KeyError) as exc:
                    issues.append(f"{root}: {exc}")
            elif (root / required[-1]).stat().st_mtime_ns < (root / required[-2]).stat().st_mtime_ns:
                issues.append(f"{root}: filtro mezzanotte obsoleto")
    return issues
