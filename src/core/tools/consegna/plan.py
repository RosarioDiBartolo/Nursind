"""Resolve delivery groups and counting rules from a block's operational inventory."""

from dataclasses import dataclass, field
from pathlib import Path

from core.run_manifest import discover as discover_manifest_lots, read_manifest, read_lot
from core.tools.consegna.scopes import QUESTIONS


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
    block = Path(block).resolve()
    if read_manifest(block, "block"):
        groups = {}
        for key, root in discover_manifest_lots(block).items():
            meta = read_lot(root.parent).manifest
            name = meta.get("delivery_group", key.split("/")[0])
            question_path = inside(block, root.parent / meta.get("question_file", "Quesito.md"))
            _add_group(groups, name, root, meta.get("counting_rule"), question_path,
                       meta.get("question_status", "documentato"))
        if not groups:
            raise ValueError(f"Nessun lotto operativo in {block}")
        return list(groups.values())
    raise ValueError(f'Manifest blocco mancante: {block / "manifest.json"}; migrare prima il blocco')


def _add_group(groups, name, root, rule, question_path, status):
    if not isinstance(name, str) or not name or Path(name).name != name or name in {".", ".."}:
        raise ValueError(f"Nome gruppo non valido: {name}")
    source = question_path.read_text(encoding="utf-8-sig") if question_path.is_file() else ""
    quote = next((line[1:].strip() for line in source.splitlines() if line.startswith(">")), "")
    if rule is None:
        rule = LONG_SHIFTS if quote == DOCUMENTED_LONG_SHIFTS and status == "documentato" else "in_attesa"
    if rule not in (*QUESTIONS, LONG_SHIFTS, "in_attesa", "ragusa"):
        raise ValueError(f"Criterio sconosciuto per {root.parent}: {rule}")
    question = quote or QUESTIONS.get(rule) or source.strip() or "Quesito da confermare."
    if rule == LONG_SHIFTS and not quote:
        question = DOCUMENTED_LONG_SHIFTS
    group = groups.setdefault(name, DeliveryGroup(name, rule, question))
    if group.rule != rule or group.question != question:
        raise ValueError(f"Quesiti diversi nei lotti di {name}: separare i gruppi di consegna.")
    if any(root in g.roots for g in groups.values()):
        raise ValueError(f"Artefatti duplicati: {root}")
    group.roots.append(root)

def prerequisites(groups, *, semantic=False):
    required = ("scan/included.index.json", "documents/included_documents.index.json",
                "documents/excluded_documents.index.json", "events/pages.csv",
                "events/events.csv", "events/events.cleaned.csv")
    issues = []
    for group in groups:
        for root in group.roots:
            required_files = required[:3] if semantic else required
            from core.drive.scan.inventory import read_inventory
            missing = [name for name in required_files[1:] if not (root / name).is_file()]
            try:
                if read_inventory(root, strict=False) is None:
                    missing.append("Scan inventory")
            except ValueError:
                missing.append("Complete Scan inventory")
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
