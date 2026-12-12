"""Read-only parser/history snapshots for isolated end-to-end review trials."""
import os
from shutil import copyfile

from core.drive.io_json import load_json, write_json
from core.pipeline.completion import track_progress
from core.pipeline.task_store import run_lease
from core.semantic.source import current_parsed, parser_lock, verify_parsed, source_receipt, seal_source
from core.semantic.publication import generation, expected_files
from core.semantic.generation_storage import RECEIPT


def snapshot_lot(source, target):
    from core.integration.service import HISTORY
    from core.semantic.merge import history_revision
    with run_lease(parser_lock(source)):
        info = current_parsed(source)
        verify_parsed(source, info)
        snapshot_config(source, target)
        if (target / 'parsed/run_manifest.json').exists():
            if current_parsed(target) != info or history_revision(target) != history_revision(source):
                raise ValueError('Snapshot di prova diverso dalla sorgente: scegliere un nuovo out-run')
            return target
        folder = generation(source, 'parsed', info)
        dest = target / 'parsed/generations' / info['generation']
        files = [*expected_files(info), RECEIPT]
        for relative in track_progress(files, total=len(files),
                                       stage='AI Review | snapshot parser senza copiare PDF'):
            path = dest / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            if not path.exists():
                try:
                    os.link(folder / relative, path)
                except OSError:
                    copyfile(folder / relative, path)
        receipt = source_receipt(source, info)
        if receipt.exists():
            saved = target / 'parsed/sources' / receipt.name
            saved.parent.mkdir(parents=True, exist_ok=True)
            copyfile(receipt, saved)
        else:
            seal_source(target, info, source / 'events')
        if (source / HISTORY).exists():
            (target / HISTORY).parent.mkdir(parents=True, exist_ok=True)
            copyfile(source / HISTORY, target / HISTORY)
        write_json(str(target / 'parsed/run_manifest.json'), info)
    return target


def snapshot_config(source, target):
    original = source.parent / 'pipeline.json'
    destination = target.parent / 'pipeline.json'
    if original.exists() and not destination.exists():
        config = load_json(str(original))
        config['pipeline']['base_output_dir'] = str(target.resolve())
        write_json(str(destination), config)
