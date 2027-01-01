"""Rebind a previously attested private two-lane program without executing or saving it."""
import ast
import json
import re

from core.workspace.medium_campaign.checks import digest, encode, file_info, need, pin, previous_worker, worker_name


def _assignments(text):
    result = {}
    for node in ast.parse(text).body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            name = getattr(node.targets[0], "id", None)
            if name in ("pins", "expected"):
                need(name not in result and node.lineno == node.end_lineno, "program_assignment")
                result[name] = ast.literal_eval(node.value)
    need(set(result) == {"pins", "expected"}, "program_schema")
    return result["pins"], result["expected"]


def _count(lanes):
    need(len(lanes) == 2 and sorted(x["order"] for x in lanes.values()) == [1, 2], "lane_count")
    members = set()
    for tag, lane in lanes.items():
        need(set(lane) == {"files", "order", "sha256"} and tag == pin(lane["sha256"])[:32]
             and lane["files"], "lane_schema")
        for name, checksum in lane["files"].items():
            need(re.fullmatch(r"[a-f0-9]{32}-r(0|90|180|270)\.png", name)
                 and pin(checksum) and name not in members, "lane_member")
            members.add(name)
    need(2 <= len(members) <= 32, "member_count")
    return len(members)


def _replace(text, old, new):
    need(text.count(old) == 1, "program_marker")
    return text.replace(old, new)


def cells(notebook):
    entries = notebook["cells"]
    need(len(entries) == 2 and entries[0]["cell_type"] == "markdown"
         and entries[1]["cell_type"] == "code" and all(isinstance(c["source"], str) for c in entries),
         "notebook_structure")
    return entries


def verify_worker_name(plan, source):
    name = worker_name(plan)
    literals = [node.value for node in ast.walk(ast.parse(source))
                if isinstance(node, ast.Constant) and isinstance(node.value, str)]
    need(source.count(name) == literals.count(name) == 4, "worker_references")
    need(set(re.findall(r"medium\d+(?:_b\d+)?\.py", source)) == {name}, "worker_name")


def from_previous(settings, worker_bytes, entry_bytes, *, entry_sha):
    """Accept only the exact prior script and canonical notebook from an approved release."""
    version = settings["dataset_version"] - 1
    files = settings["previous_files"]
    name = previous_worker(settings)
    need(file_info(worker_bytes) == files[name] and digest(entry_bytes) == pin(entry_sha),
         "untrusted_private_program")
    notebook = json.loads(entry_bytes)
    md, code = cells(notebook)
    need(digest(code["source"].encode()) == settings["previous_cell"], "previous_entry")
    script = worker_bytes.decode()
    placeholder = "__PRIVATE_WORKER_NAME__"
    source = code["source"]
    if settings.get("separated"):
        need(name not in script and name not in md["source"] and placeholder not in source
             and source.count(name) == 4, "prior_worker_references")
        source = source.replace(name, placeholder)
    previous, n = _assignments(script)
    need(_count(previous) == n and set(files) == {name, *(t+".bin" for t in previous)}
         and all(files[t+".bin"]["sha256"] == p["sha256"] for t, p in previous.items()),
         "previous_script")
    prefixes = ("medium", "MEDIUM", "PATR", "env", "started", "ort", "version=", "input v")
    def update(text):
        for prefix in prefixes:
            text = text.replace(prefix+str(version), prefix+str(version+1))
        return text

    def make_code(pins):
        total = _count(pins)
        ordered = {t: {k: v[k] for k in ("files", "sha256", "order")} for t, v in pins.items()}
        current, count = re.subn(r"^pins=.*$", lambda _: "pins="+repr(ordered), update(script), flags=re.M)
        need(count == 1, "program_pins")
        current = _replace(current, f"expected={n}", f"expected={total}")
        need(_assignments(current) == (pins, total), "program_binding")
        worker = current.encode()
        body = _replace(update(source), digest(worker_bytes), digest(worker))
        if settings.get("separated"):
            body = body.replace(placeholder, worker_name(settings))
            verify_worker_name(settings, body)
        body = _replace(body, f"{n} ingressi", f"{total} ingressi")
        body = _replace(body, f"{n}/{n} 100%", f"{total}/{total} 100%")
        need(not set(previous).intersection(pins), "repeated_input")
        for old, new in zip(sorted(previous), sorted(pins)):
            body = _replace(body, old, new)
        title = _replace(update(md["source"]), f"{n} immagini", f"{total} immagini")
        entry = encode(dict(notebook, cells=[dict(md, source=title), dict(code, source=body)]))
        return worker, entry

    return make_code
