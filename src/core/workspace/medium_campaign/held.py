"""Pin rejected raw geometry without creating an OCR receipt or dropping earlier holds."""
from io import BytesIO
import json
import os
import re
from zipfile import ZIP_STORED, ZipFile, ZipInfo

from core.workspace.medium_campaign.checks import digest, encode, file_info, need, pin, safe, seal
from core.workspace.medium_campaign import quarantine


LIMIT = 2_000_000


def approval(row, keys):
    return seal(dict(batch=row["plan"]["number"], keys=sorted(keys), bundle=row["downloaded"]["sha256"]))


def valid_keys(row):
    """The queue consumes every submitted key. Only valid keys have receipts."""
    if quarantine.PENDING in row or quarantine.TERMINAL in row:
        quarantine.audit(row)
        return []
    keys = row["plan"]["keys"]
    isolated = row.get("isolation")
    if isolated is None:
        need(not row.get("retired", {}).get("held"), "missing_hold")
        return keys
    entries = isolated["entries"]
    need(entries and entries.keys() < set(keys) and isolated["approval"] == approval(row, entries),
         "hold_approval")
    usable = [k for k in keys if k not in entries]
    if "retired" in row:
        r = row["retired"]
        need(r["total"] == r["read"] + r["no_text_recognized"] == len(usable)
             and r["held"] == len(entries) and r["hold_digest"] == seal(entries), "hold_totals")
    if "compared" in row:
        need(row["compared"]["total"] == len(usable) and row["compared"]["status"] == "ok",
             "hold_comparison")
    return usable


def _names(row, token):
    need(re.fullmatch(r"[a-f0-9]{32}", token), "hold_token")
    stem = f"{row['plan']['number']}/{token}"
    return stem+".json.gz", stem+".binding.json"


def pack(files):
    out = BytesIO()
    with ZipFile(out, "w") as archive:
        for name, value in sorted(files.items()):
            info = ZipInfo(name)
            info.create_system, info.external_attr = 0, 32
            archive.writestr(info, value)
    result = out.getvalue()
    need(len(result) <= LIMIT, "raw_hold_full")
    return result


def _read(path):
    if not path.exists():
        return {}, None
    need(path.stat().st_size <= LIMIT, "raw_hold_full")
    raw = path.read_bytes()
    with ZipFile(BytesIO(raw)) as archive:
        names = archive.namelist()
        need(names and len(names) == len(set(names)) and all(
            f.compress_type == ZIP_STORED and f.file_size == f.compress_size for f in archive.infolist()
        ) and sum(f.file_size for f in archive.infolist()) <= LIMIT, "raw_hold_contents")
        data = {n: archive.read(n) for n in names}
    need(pack(data) == raw, "raw_hold_changed")
    return data, file_info(raw)


def audit(folder, rows, *, complete=False):
    """Accept an interrupted write only at the exact journalled downloaded stage."""
    files, actual = _read(safe(folder/"raw-hold.zip"))
    part = safe(folder/"raw-hold.zip.part")
    expected, last, pending = {}, None, False
    for row in rows:
        valid_keys(row)
        if "isolation" not in row:
            continue
        claim = row["isolation"]
        stage = row["history"][-1]
        need(stage in ("downloaded", "retired", "compared", "cleaned"), "hold_stage")
        pending = stage == "downloaded" and not complete and actual == last
        if pending:
            break
        for key, entry in claim["entries"].items():
            raw, proof = _names(row, entry["token"])
            need(raw not in expected and entry["rgb"] in row["prepared"]["rasters"], "hold_identity")
            pin(entry["model"])
            need(proof in files, "raw_hold_missing")
            evidence = json.loads(files[proof])
            item = evidence["mapping"]
            need(evidence["key"] == key and evidence["original"] == entry["raw"]
                 and evidence["plan"] == seal(row["plan"]) and evidence["prepared"] == seal(row["prepared"])
                 and evidence["bundle"] == row["downloaded"] and evidence["reason"] == "word_out_of_frame"
                 and item["member"].split("-r")[0] == entry["token"]
                 and item["frame"]["original_rgb_sha256"] == entry["rgb"]
                 and item["model"] == entry["model"], "hold_identity")
            expected.update({raw: entry["raw"], proof: entry["proof"]})
        last = claim["archive"]
        need(expected.keys() <= files.keys() and file_info(pack({k: files[k] for k in expected})) == last,
             "raw_hold_history")
    need((pending or not part.exists()) and actual == last
         and {n: digest(data) for n, data in files.items()} == expected, "raw_hold_inconsistent")


def evidence(row, mapping, rejected):
    files, entries = {}, {}
    for key, raw in sorted(rejected.items()):
        item = mapping[key]
        token = item["member"].split("-r")[0]
        names = _names(row, token)
        need(names[0] not in files and item["frame"]["original_rgb_sha256"] in row["prepared"]["rasters"],
             "hold_identity")
        proof = encode(dict(schema=1, key=key, reason="word_out_of_frame", mapping=item,
                            plan=seal(row["plan"]), prepared=seal(row["prepared"]),
                            bundle=row["downloaded"], original=digest(raw)))
        files.update({names[0]: raw, names[1]: proof})
        entries[key] = dict(token=token, rgb=item["frame"]["original_rgb_sha256"],
                            model=pin(item["model"]), raw=digest(raw), proof=digest(proof))
    return files, entries


def publish(folder, row, files, entries, authorize, *, verify_only):
    """Journal before writing. Retrying only completes a prefix of exactly the same bytes."""
    path = safe(folder/"raw-hold.zip")
    part = safe(folder/"raw-hold.zip.part")
    old, info = _read(path)
    need(all(name not in old or old[name] == data for name, data in files.items()), "raw_hold_conflict")
    data = pack({**old, **files})
    expected = dict(approval=approval(row, entries), entries=entries, archive=file_info(data))
    if "isolation" not in row:
        need(not verify_only and authorize is not None, "hold_consent_required")
        authorize(expected)
    need(row["isolation"] == expected, "hold_identity")
    if info != expected["archive"]:
        need(not verify_only, "raw_hold_missing")
        size = 0
        if part.exists():
            size = part.stat().st_size
            need(size <= len(data) and part.stat().st_nlink == 1
                 and part.read_bytes() == data[:size], "raw_hold_interrupted")
        with part.open("ab" if part.exists() else "xb") as stream:
            stream.write(data[size:])
            stream.flush()
            os.fsync(stream.fileno())
        need(part.read_bytes() == data and _read(path)[1] == info, "raw_hold_changed")
        os.replace(part, path)
    need(not part.exists() and path.read_bytes() == data, "raw_hold_reread")
