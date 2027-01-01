"""Shared invariants for the local coordinator and the isolated SDK process."""
from hashlib import sha256
import json
from pathlib import Path
import re

TRANSIT_LIMIT = 65_000_000
RESULT_MARGIN = 2_000_000


class Hold(ValueError):
    """Fixed diagnostic codes only. No driver messages, filenames or OCR content."""


def need(condition, reason):
    if not condition:
        raise Hold(reason)


def encode(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def digest(raw):
    return sha256(raw).hexdigest()


def seal(obj):
    return digest(encode(obj))


def pin(value):
    need(isinstance(value, str) and re.fullmatch("[a-f0-9]{64}", value), "invalid_pin")
    return value


def file_info(data):
    return {"size": len(data), "sha256": digest(data)}


def safe(path):
    path = Path(path).absolute()
    need(not path.is_symlink() and path.resolve() == path, "unsafe_path")
    return path


def checked(path, expected):
    data = safe(path).read_bytes()
    need(file_info(data) == expected, "file_changed")
    return data


def keys(batch):
    value = batch["keys"]
    need(isinstance(value, list) and 2 <= len(value) <= 32, "batch_size")
    need(value == sorted(set(value)), "batch_order_or_duplicates")
    for key in value:
        need(re.fullmatch(r"[a-f0-9]{64}-[1-9]\d*", key), "invalid_key")
    need(digest("\n".join(value).encode()) == batch["scope"], "scope_changed")
    return value


def worker_name(plan):
    suffix = f"_b{plan['number']}" if plan.get("separated") else ""
    return f"medium{plan['dataset_version']}{suffix}.py"


def previous_worker(plan):
    version = plan["dataset_version"] - 1
    names = [name for name in plan["previous_files"] if name.endswith(".py")]
    need(len(names) == 1 and re.fullmatch(rf"medium{version}(?:_b[1-9]\d*)?\.py", names[0]),
         "previous_script_name")
    return names[0]


def check_assets(plan, prepared, *, bundle=None):
    files, private = prepared["files"], prepared["private"]
    worker = worker_name(plan)
    lanes = prepared["pins"]
    need(len(lanes) == 2 and set(files) == {worker, *(t+".bin" for t in lanes)}
         and all(t == pin(v["sha256"])[:32] and files[t+".bin"]["sha256"] == v["sha256"]
                 for t, v in lanes.items()), "upload_allowlist")
    need(set(private) == {"entry.ipynb", "mapping.local.json"} and files[worker]["sha256"] == plan["worker"]
         and private["entry.ipynb"]["sha256"] == plan["entry"], "private_assets")
    if plan.get("separated"):
        for field in ("models", "rasters"):
            values = prepared.get(field, [])
            need(len(values) == len(plan["keys"]) and values == sorted(set(map(pin, values))),
                 "image_inventory")
    total = sum(v["size"] for v in [*files.values(), *private.values()])
    need(total + RESULT_MARGIN <= TRANSIT_LIMIT, "reduce_batch_size")
    if bundle is not None:
        need(re.fullmatch(rf"medium{plan['dataset_version']}-[a-f0-9]{{16}}\.zip", bundle["name"])
             and 0 < bundle["size"] <= TRANSIT_LIMIT - total and pin(bundle["sha256"]), "result_limit")
    return total


def check_plan(batch):
    need("separated" not in batch or batch["separated"] is True, "separation_marker")
    need(set(batch) - {"separated"} == {"number", "revision", "dataset_version", "kernel_version", "kernel_id",
                        "owner", "dataset", "kernel", "archive", "reviews", "manifest", "exclusions",
                        "producer", "previous_cell", "cell", "entry", "worker", "selection", "runtime_code",
                        "previous_files", "previous_bundle", "scope", "keys"}, "unexpected_plan_fields")
    keys(batch)
    for field in ("number", "revision", "dataset_version", "kernel_version", "kernel_id"):
        need(type(batch[field]) is int and batch[field] > 0, "invalid_version")
    for field in ("owner", "dataset", "kernel"):
        need(re.fullmatch("[A-Za-z0-9_-]+", batch[field]), "invalid_resource")
    for field in ("archive", "reviews", "manifest", "exclusions", "producer", "previous_cell",
                  "cell", "entry", "worker", "selection", "runtime_code"):
        pin(batch[field])
    need(batch["cell"] != batch["previous_cell"], "unchanged_notebook")
    previous = batch["previous_files"]
    if batch.get("separated"):
        previous_worker(batch)
    need(previous and all(re.fullmatch(r"(?:[a-zA-Z0-9_-]+\.bin|medium\d+(?:_b[1-9]\d*)?\.py)", n)
                          for n in previous), "invalid_previous_files")
    need(set(batch["previous_bundle"]) == {"name", "sha256", "size"}
         and all(set(f) == {"size", "sha256"} for f in previous.values()), "invalid_previous_metadata")
    pin(batch["previous_bundle"]["sha256"])
    need(re.fullmatch(r"medium\d+-[a-f0-9]{16}\.zip", batch["previous_bundle"]["name"]),
         "invalid_previous_bundle")
    for item in [*previous.values(), batch["previous_bundle"]]:
        pin(item["sha256"])
        need(type(item["size"]) is int and item["size"] > 0, "invalid_size")
