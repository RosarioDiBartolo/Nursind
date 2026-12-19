"""Read-only parser/history snapshots for isolated end-to-end review trials."""
import os
from shutil import copyfile

from core.drive.io_json import load_json, write_json
from core.pipeline.completion import track_progress
from core.pipeline.task_store import run_lease
from core.semantic.source import current_parsed, parser_lock, verify_parsed, source_receipt, seal_source
from core.semantic.publication import generation, expected_files
from core.semantic.generation_storage import RECEIPT


def snapshot_lot(source, target, *, out_run=None):
    from core.integration.service import HISTORY
    from core.semantic.merge import history_revision
    with run_lease(parser_lock(source)):
        info = current_parsed(source)
        verify_parsed(source, info)
        snapshot_config(source, target, out_run=out_run)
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


def snapshot_config(source, target, *, out_run=None):
    from pathlib import Path
    from core.config import load_lot_config
    from core.run_manifest import read_manifest, read_lot, CONFIG, MANIFEST
    if not read_manifest(source.parent, 'lot'):
        # Isolated artifact-only trial has no execution configuration.
        return
    original = read_lot(source.parent)
    config = load_lot_config(source.parent)
    block = Path(out_run or target.parent.parent).resolve()
    key = target.parent.relative_to(block).as_posix()
    block.mkdir(parents=True, exist_ok=True)
    path = block / CONFIG
    settings = load_json(str(path)) if path.exists() else {'steps': {}, 'overrides': {}}
    overrides = settings.setdefault('overrides', {})
    if key in overrides and overrides[key] != config.steps:
        raise ValueError('Configurazione snapshot diversa dalla sorgente')
    overrides[key] = config.steps
    target.parent.mkdir(parents=True, exist_ok=True)
    manifest_path = target.parent / MANIFEST
    if manifest_path.exists() and load_json(str(manifest_path)) != original.manifest:
        raise ValueError('Manifest snapshot diverso dalla sorgente')
    write_json(str(path), settings)
    write_json(str(manifest_path), original.manifest)
    if not (block / MANIFEST).exists():
        write_json(str(block / MANIFEST), {'type': 'block', 'name': block.name})
