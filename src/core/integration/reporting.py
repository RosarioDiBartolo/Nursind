"""Write machine-readable batch outcomes and CSVs suitable for retry."""
import csv
from pathlib import Path

from core.drive.fs_utils import atomic_output
from core.drive.io_json import write_json
from core.integration.validation import FIELDS, SPATIAL_FIELDS
from core.pipeline.fingerprints import fingerprint

REPORT_FIELDS = [*FIELDS, *SPATIAL_FIELDS, "depends_on", "proposal_id", "csv_line", "document", "page", "code", "reason"]


def write_report(folder: Path, report, *, observation_batch=False):
    folder.mkdir(parents=True, exist_ok=True)
    partitions = {"accepted": [], "rejected": [], "skipped": []}
    for result in report["results"]:
        code = result["code"]
        category = ("accepted" if code == "ACCEPTED" else
                    "skipped" if code in {"DUPLICATE", "REDUNDANT"} else "rejected")
        row = dict(result["proposal"])
        if report.get("schema") == "nursind.observations.v2":
            row["_proposal"] = dict(result["proposal"])
            row["_page_receipt"] = result["page_receipt"]
        row.update({key: result[key] for key in
                    ("proposal_id", "csv_line", "document", "page", "code", "reason")})
        partitions[category].append(row)
    if observation_batch and report.get('schema') == 'nursind.observations.v2':
        for category, rows in partitions.items():
            pages = {}
            for row in rows:
                page = row['_proposal']['page']
                key = fingerprint([page.get('page_ref'),page.get('revision')])
                pages.setdefault(key, {**page, 'observations':[]})
                observed = row['_proposal'].get('observation')
                if not row['_page_receipt']:
                    pages[key]['observations'].append(observed)
            write_json(str(folder / (category + '.json')), {'schema':report['schema'],
                'source':report['source'], 'pages':list(pages.values())})
    elif observation_batch:
        for category, rows in partitions.items():
            write_json(str(folder / (category + ".json")), {"schema": "nursind.observations.v1",
                "observations": [{k:v for k,v in row.items() if k not in
                    {"proposal_id","csv_line","document","page","code","reason"}} for row in rows]})
    for category, rows in partitions.items():
        if observation_batch:
            continue
        with atomic_output(folder / (category + ".csv"), encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=REPORT_FIELDS, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)
    write_json(str(folder / "report.json"), report)
