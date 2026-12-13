"""Refresh a derived report on an unchanged, verified Effective generation."""
from shutil import copyfile

from core.drive.io_json import write_json
from core.pipeline.completion import track_progress
from core.pipeline.progress import current_operation
from core.semantic.diagnostics import diagnostics_report
from core.semantic.generation_storage import generation_identity, publish_generation
from core.semantic.publication import expected_files, read_documents


def refresh_report(root, previous, folder, checksums, metadata, report):
    current_operation().phase('Merge Integrations | rivalutazione diagnostica Effective')
    pages = (p for doc in read_documents(root, 'effective', previous) for p in doc['pages'])
    report['diagnostics'] = diagnostics_report(pages, report)
    ident = generation_identity(['effective', previous['document_hashes'], metadata, report])
    info = dict(previous, generation=ident)
    unchanged = {name:digest for name,digest in checksums.items() if name != 'merge_report.json'}

    def build(out):
        (out/'docs').mkdir(exist_ok=True)
        for name in track_progress(sorted(unchanged), total=len(unchanged),
                                   stage='Merge Integrations | riuso artifact invariati'):
            copyfile(folder/name, out/name)
        write_json(str(out/'merge_report.json'), report)
        # The publisher checks every copied byte against the previous receipt
        # before switching the manifest, including events, pages and gaps.
        return unchanged

    publish_generation(root, 'effective', info, expected_files(info), build)
    return info
