"""Local-only phase boundaries. Never pass the local mapping or keys to the service."""
from dataclasses import dataclass
import importlib
import json
from pathlib import Path
import sys

from core.workspace.medium_campaign.checks import checked, digest, encode, need, safe, seal
from core.workspace.medium_campaign.images import capture, manifest, partition
from core.workspace.medium_campaign.program import cells
from core.workspace.medium_campaign.qualification import live_exclusions, previous_images, qualify
from core.workspace.medium_campaign.results import normalize, results


@dataclass(frozen=True)
class Paths:
    root: Path

    @property
    def campaign(self):
        return safe(self.root/"runs"/"diagnostics"/"PATR-13")

    @property
    def transit(self):
        return safe(self.campaign/"temporanei")

    @property
    def medium(self):
        return safe(self.campaign.parent/"ocr-v6-medium-20261228")

    @property
    def workspace(self):
        return self.root/"runs"/".workspace.sqlite"

    @property
    def archive(self):
        return self.root/"recovery"/"accepted"/"pages.csv"


def runtime(paths, plan):
    # Reuse the approved local producer; never import the injected GPU worker.
    hashes = {name: digest(safe(paths.medium/f"{name}.py").read_bytes())
              for name in ("render", "storage", "receipt")}
    need(seal(hashes) == plan["runtime_code"], "diagnostic_code_changed")
    sys.path.insert(0, str(paths.medium))
    try:
        modules = [importlib.import_module(n) for n in hashes]
        for n, mod in zip(hashes, modules):
            need(Path(mod.__file__).resolve() == paths.medium/f"{n}.py", "wrong_runtime")
        return modules
    finally:
        sys.path.remove(str(paths.medium))


def inspect_entry(plan, worker, entry, pins):
    need(digest(worker) == plan["worker"] and digest(entry) == plan["entry"], "worker_changed")
    cell = cells(json.loads(entry))[1]["source"]
    need(digest(cell.encode()) == plan["cell"], "cell_changed")
    # These are operator-reviewed, sealed programs. They are never evaluated locally.
    need(plan["worker"] in cell and all(tag in cell for tag in pins), "unbound_private_entry")
    source = worker.decode()
    need(all(p["sha256"] in source and all(name in source and sha in source
             for name, sha in p["files"].items()) for p in pins.values()), "unbound_worker")


def render_inputs(paths, plan, selection, progress):
    allowed = qualify(plan, paths, selection)
    rgb, models = previous_images(paths.medium, selection, progress)
    render, _, _ = runtime(paths, plan)
    mapping, images = {}, {}
    source = render.Source()
    progress.phase("Medium | originali integrali", total=len(allowed))
    try:
        for key, (row, binding) in allowed.items():
            pdf = safe(paths.root/row["pdf"])
            need(pdf.is_relative_to(paths.root/"runs"), "source_path")
            image, frame = render.raster(source, row, binding)
            item, png = capture(plan, row, binding, image, frame)
            original = frame["original_rgb_sha256"]
            need(original not in rgb and item["model"] not in models, "duplicate_or_reserved")
            rgb.add(original)
            models.add(item["model"])
            mapping[key], images[key] = item, png
            progress.advance()
    finally:
        if source.doc is not None:
            source.doc.close()
    inputs, pins = partition(mapping, images)
    return inputs, pins, mapping


def prepare(paths, plan, selection, worker, entry, progress):
    inputs, pins, mapping = render_inputs(paths, plan, selection, progress)
    inspect_entry(plan, worker, entry, pins)
    inputs[f"medium{plan['dataset_version']}.py"] = worker
    private = {"mapping.local.json": encode(mapping), "entry.ipynb": entry}
    info = dict(files=manifest(inputs), private=manifest(private), pins=pins,
                rasters=sorted(v["frame"]["original_rgb_sha256"] for v in mapping.values()))
    return info, {**inputs, **private}


def write_once(path, data):
    path = safe(path)
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as stream:
            stream.write(data)
    need(path.read_bytes() == data, "transit_conflict")


def inspect_transit(paths, prepared):
    expected = {**prepared["files"], **prepared["private"]}
    need({p.name for p in paths.transit.iterdir()} == set(expected), "transit_contents")
    for name, info in expected.items():
        checked(paths.transit/name, info)


def revalidate(paths, row, progress):
    plan, prepared = row["plan"], row["prepared"]
    inspect_transit(paths, prepared)
    mapping = json.loads(checked(paths.transit/"mapping.local.json", prepared["private"]["mapping.local.json"]))
    check_binding(paths, plan, mapping, retiring=False)
    rgb, models = previous_images(paths.medium, {"held_rgb": [], "held_models": []}, progress)
    for item in mapping.values():
        need(item["frame"]["original_rgb_sha256"] not in rgb and item["model"] not in models,
             "live_duplicate")


def check_binding(paths, plan, mapping, *, retiring):
    expected = qualify(plan, paths, None, retiring=retiring)
    need(set(mapping) == set(expected), "live_scope_changed")
    for key, (manifest_row, binding) in expected.items():
        item = mapping[key]
        need(item["row"] == manifest_row and item["binding"] == binding, "live_binding_changed")


def retire(paths, row, *, verify_only):
    plan, prepared, bundle = row["plan"], row["prepared"], row["downloaded"]
    _, storage, receipt = runtime(paths, plan)
    raw = checked(paths.transit/bundle["name"], {k: bundle[k] for k in ("size", "sha256")})
    mapping = json.loads(checked(paths.transit/"mapping.local.json", prepared["private"]["mapping.local.json"]))
    predictions = results(raw, plan, prepared["pins"], mapping, bundle)
    records = {k: normalize(receipt, mapping[k], predictions[k], plan["producer"]) for k in mapping}
    if not verify_only:
        with storage.single_writer():
            # Keep the downloaded bundle if the campaign scope changed. Never re-run it.
            check_binding(paths, plan, mapping, retiring=True)
            for key, rec in records.items():
                dest = safe(receipt.destination(mapping[key]["row"]))
                need(not dest.exists() or dest.read_bytes() == storage.compressed(rec), "receipt_conflict")
            for key, rec in records.items():
                source = mapping[key]["row"]
                dest = safe(receipt.destination(source))
                if not dest.exists():
                    receipt.archive(source, rec)
                need(dest.read_bytes() == storage.compressed(rec), "receipt_conflict")
    for key, rec in records.items():
        source = mapping[key]["row"]
        need(receipt.load_page(source) == rec and safe(receipt.destination(source)).read_bytes()
             == storage.compressed(rec), "receipt_reread_failed")
    return receipt_summary(records)


def receipt_summary(records):
    words = [len(item["layout"]["pages"][0]["words"]) for item in records.values()]
    empty = words.count(0)
    return dict(total=len(words), read=len(words)-empty, no_text_recognized=empty, words=sum(words),
                digest=seal({k: r["receipt_sha256"] for k, r in records.items()}))


def verify_published(paths, row):
    """Remain recoverable if cleanup was interrupted after some temporary files vanished."""
    from core.workspace.attendance_medium import archive_index
    _, storage, receipt = runtime(paths, row["plan"])
    _, rows, _ = archive_index(paths.medium)
    records = {}
    for key in row["plan"]["keys"]:
        sha, page = key.split("-")
        source = rows[sha, int(page)]
        record = receipt.load_page(source)
        need(safe(receipt.destination(source)).read_bytes() == storage.compressed(record),
             "receipt_corruption")
        records[key] = record
    need(receipt_summary(records) == row["retired"], "archived_receipts_changed")


def compare(paths, row):
    from core.workspace.medium_compare import compare_batch
    plan = row["plan"]
    report = compare_batch(keys=plan["keys"], workspace=paths.workspace, medium=paths.medium,
                           archive=paths.archive, expected_revision=plan["revision"], detailed=False)
    need(report["status"] == "ok" and report["total"] == len(plan["keys"]), "comparison_incomplete")
    need(all(isinstance(name, str) and name.isidentifier() and type(value) is int
             for name, value in report["summary"].items()), "unsafe_summary")
    return {k: report[k] for k in ("status", "summary", "digest", "total")}


def cleanup(paths, row):
    prepared, bundle = row["prepared"], row["downloaded"]
    assets = {**prepared["files"], **prepared["private"],
              bundle["name"]: {k: bundle[k] for k in ("size", "sha256")}}
    root = paths.transit
    if root.exists():
        need({p.name for p in root.iterdir()} <= assets.keys(), "unknown_transit")
        for name, info in assets.items():
            path = safe(root/name)
            if path.exists():
                checked(path, info)
                path.unlink()
        root.rmdir()
    need(not root.exists(), "cleanup_incomplete")
    return {"remaining": 0}
