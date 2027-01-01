"""Strict integrity checks for a completed batch, no direct archive extraction."""
from gzip import GzipFile
from io import BytesIO
import json
from zipfile import ZipFile

from core.workspace.medium_campaign.checks import Hold, digest, need, seal


class OutsideFrame(Hold):
    """Only the producer's specific rejection of an already bound prediction."""


def unpack(raw, names, limit=128*1024*1024):
    with ZipFile(BytesIO(raw)) as z:
        need(len(z.namelist()) == len(names) and set(z.namelist()) == set(names),
             "bundle_members")
        need(sum(f.file_size for f in z.infolist()) <= limit, "bundle_size")
        need(z.testzip() is None, "bundle_crc")
        return {name: z.read(name) for name in names}


def results(raw, plan, pins, mapping, bundle, *, originals=None):
    need(len(raw) == bundle["size"] and digest(raw) == bundle["sha256"], "bundle_hash")
    cp = f"medium{plan['dataset_version']}.json"
    doc = unpack(raw, [cp, *(f"result-{tag}.zip" for tag in pins)])
    checkpoint = json.loads(doc[cp])
    total = len(mapping)
    need(checkpoint["version"] == plan["dataset_version"]
         and checkpoint["total"] == checkpoint["completed"] == total
         and checkpoint["status"] == "success" and checkpoint["exit_codes"] == [0, 0]
         and checkpoint["inputs"] == {tag: p["sha256"] for tag, p in pins.items()}
         and set(checkpoint["outputs"]) == set(checkpoint["started"]) == set(pins),
         "incomplete_checkpoint")
    need(bundle["name"] == f"medium{plan['dataset_version']}-{digest(doc[cp])[:16]}.zip",
         "checkpoint_name")
    expected = {item["member"]: key for key, item in mapping.items()}
    need(len(expected) == total and set(mapping) == set(plan["keys"]), "mapping_changed")
    pages = {}
    for tag, lane in pins.items():
        data = doc[f"result-{tag}.zip"]
        need(digest(data) == checkpoint["outputs"][tag], "lane_hash")
        names = {name.split("-r")[0]+".json.gz": name for name in lane["files"]}
        for name, page in unpack(data, names).items():
            member = names[name]
            key = expected[member]
            need(key not in pages and lane["files"][member] == mapping[key]["sha256"], "unexpected_page")
            with GzipFile(fileobj=BytesIO(page)) as stream:
                text = stream.read(32*1024*1024+1)
            need(len(text) <= 32*1024*1024, "page_result_size")
            pages[key] = json.loads(text)
            if originals is not None:
                originals[key] = page
    need(set(pages) == set(mapping), "missing_results")
    return pages


def normalize(receipt, item, result, producer_pin):
    runtime, pred = result["runtime"], result["prediction"]
    producer = receipt.producer(runtime)
    need(runtime["model"] == "PP-OCRv6 Medium" and len(runtime["providers"]) == 2
         and all(p[0] == "CUDAExecutionProvider" for p in runtime["providers"])
         and seal(producer) == producer_pin, "producer_changed")
    frame = item["frame"]
    need(result["angle"] == frame["rotation_ccw"]
         and result["rgb_sha256"] == frame["original_rgb_sha256"]
         and pred["model_rgb_sha256"] == item["model"]
         and pred["model_raster_px"] == item["model_size"], "prediction_unbound")
    try:
        record = receipt.normalize(item["row"], item["binding"], frame, pred, producer)
    except ValueError as exc:
        if type(exc) is ValueError and exc.args == ("word_out_of_frame",):
            raise OutsideFrame("word_out_of_frame") from None
        raise
    record = receipt.validate(record, item["row"])
    page, = record["layout"]["pages"]
    expected = "read" if page["words"] else "no_text_recognized"
    need(record["use"] == "diagnostic_only" and record["outcome"] == expected, "unread_page")
    return record
