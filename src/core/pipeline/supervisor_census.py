"""Compare ordinary scan output with the classified block census."""

from collections import defaultdict

from core.drive.io_json import load_json


def census_scopes(block, index):
    scopes = defaultdict(list)
    if "manifest" not in index:
        return scopes
    roots = {run["drive_root_id"] for run in index["runs"]}
    if len(roots) != len(index["runs"]):
        raise ValueError("Duplicate operational root in block manifests")
    for row in load_json(str(block / index["manifest"])):
        if not row["supported"]:
            continue
        matches = roots.intersection(row["path_ids"])
        if len(matches) != 1:
            raise ValueError(f"Ambiguous or missing lot for {row['id']}")
        scopes[matches.pop()].append(row)
    if roots != scopes.keys():
        raise ValueError("Operational root missing from census manifest")
    return scopes


def scan_differences(paths, records):
    included = load_json(str(paths.scan_included_index))["files"]
    filtered = load_json(str(paths.scan_filtered_index))["files"]
    expected = {row["id"]: row for row in records}
    issues = []
    for fid, row in expected.items():
        if fid in included and included[fid].get("employee_id") == row["employee_id"]:
            continue
        if fid not in included and any(key in filtered for key in row["path_ids"]):
            continue
        image_only = fid not in included and row["mimeType"].startswith("image/")
        reason = "Immagine da verificare" if image_only else "File assente o dipendente diverso dal censimento"
        issues.append(dict(file_id=fid, employee=row["employee"], file_name=row["name"],
                           code=reason, requires_rescan=not image_only))
    for fid in included.keys() - expected.keys():
        issues.append(dict(file_id=fid, code="File incluso estraneo al censimento", requires_rescan=True))
    return issues
