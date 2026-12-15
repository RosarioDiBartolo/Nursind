"""Offline garbage collection of superseded semantic publications.

Only the current manifest is a retention root. Never traverse unrelated artifact
trees. The caller must stop readers (including Explorer and delivery): the
existing writer leases do not pin a generation for the lifetime of a reader.
"""
from contextlib import ExitStack
import logging
import os
from pathlib import Path
import re
import shutil
import stat

from core.drive.io_json import load_json
from core.pipeline.task_store import run_lease
from core.semantic.downstream import FILTERED_FILES
from core.semantic.generation_storage import PROTOCOL, RECEIPT, generation_identity, verify_generation
from core.semantic.publication import expected_files, generation, manifest
from core.semantic.source import current_parsed, parser_lock, pending_path, verify_parsed

logger = logging.getLogger(__name__)
STAGES = ('parsed', 'effective', 'filtered')
IDENT = re.compile(r'[0-9a-f]{64}')


def _plain(path, *, directory):
    """Reject symlinks, Windows reparse points and unexpected file types."""
    mode = path.lstat()
    return (not stat.S_ISLNK(mode.st_mode)
            and not getattr(mode, 'st_file_attributes', 0) & 0x400
            and (stat.S_ISDIR(mode.st_mode) if directory else stat.S_ISREG(mode.st_mode)))


def _directory(path):
    if not _plain(path, directory=True) or path.resolve() != path:
        raise ValueError(f'Unsafe cleanup directory: {path}')


def _size(path, directory):
    if not _plain(path, directory=directory):
        raise ValueError(f'Unsafe cleanup entry: {path}')
    if not directory:
        return path.stat().st_size
    total = 0

    def fail(exc):
        raise exc

    for folder, dirs, files in os.walk(path, followlinks=False, onerror=fail):
        for name in dirs:
            child = Path(folder) / name
            if not _plain(child, directory=True):
                raise ValueError(f'Unsafe cleanup entry: {child}')
        for name in files:
            child = Path(folder) / name
            if not _plain(child, directory=False):
                raise ValueError(f'Unsafe cleanup entry: {child}')
            total += child.stat().st_size
    return total


def _entries(folder, active, *, sources=False):
    if not folder.exists() and not folder.is_symlink():
        return []
    _directory(folder)
    result = []
    for path in sorted(folder.iterdir()):
        name = path.stem if sources else path.name
        if not IDENT.fullmatch(name) or (sources and path.suffix != '.json') or name == active:
            continue
        # Unknown files and links are never garbage-collection targets.
        if not _plain(path, directory=not sources):
            logger.warning('Cleanup | elemento non gestito, conservato: %s', path)
            continue
        result.append((path, not sources))
    return result


def _active(root, stage):
    pointer = root / stage / 'run_manifest.json'
    if not _plain(pointer, directory=False):
        raise ValueError(f'Manifest {stage} non sicuro')
    info = manifest(root, stage)
    ident = info['generation']
    if (info.get('stage') != stage or not isinstance(ident, str)
            or not IDENT.fullmatch(ident) or info.get('publication_protocol') != PROTOCOL):
        raise ValueError(f'Manifest {stage} non valido o non supportato')
    target = generation(root, stage, info)
    _directory(target)
    return info


def _verify(root, stage, info):
    target = generation(root, stage, info)
    if stage == 'parsed':
        if current_parsed(root) != info:
            raise ValueError('Parsed cambiato durante il cleanup')
        verify_parsed(root, info)
        return
    verify_generation(target, info, FILTERED_FILES if stage == 'filtered' else expected_files(info))
    if stage == 'effective':
        metadata = {k: v for k, v in info.items() if k not in
                    {'schema_version', 'stage', 'generation', 'document_hashes', 'publication_protocol'}}
        ident = generation_identity([stage, info['document_hashes'], metadata,
                                     load_json(str(target / 'merge_report.json'))])
    else:
        ident = generation_identity(['filter_midnights.v1', info['effective_generation']])
    if ident != info['generation']:
        raise ValueError(f'Identità {stage} non valida')


def plan_cleanup(root):
    """Inspect under caller-held writer leases; do not mutate artifacts."""
    if pending_path(root).exists():
        raise ValueError('Pubblicazione Parsed pendente: completare il recupero prima del cleanup')
    infos, candidates = {}, {}
    for stage in STAGES:
        base = root / stage
        folder = base / 'generations'
        if not (base / 'run_manifest.json').is_file():
            if _entries(folder, None) or (stage == 'parsed' and _entries(base / 'sources', None, sources=True)):
                raise ValueError(f'Manifest {stage} mancante: nessuna rimozione senza uno stato attivo')
            continue
        info = infos[stage] = _active(root, stage)
        candidates[stage] = _entries(folder, info['generation'])
        if stage == 'parsed':
            candidates['sources'] = _entries(base / 'sources', info['generation'], sources=True)

    # Parent identities are freshness tokens, not retention roots. A stale
    # downstream publication remains intact and its consumers still reject it.
    # Only a missing parent publication prevents safe cleanup of the lot.
    stale = []
    for child, parent in (('effective', 'parsed'), ('filtered', 'effective')):
        if child not in infos:
            continue
        if parent not in infos:
            raise ValueError(f'Manifest {parent} mancante per {child}')
        linked = infos[child][parent + '_generation']
        if not isinstance(linked, str) or not IDENT.fullmatch(linked):
            raise ValueError(f'Identità parent {parent} non valida per {child}')
        if linked != infos[parent]['generation']:
            stale.append(child)
            logger.warning('%s | %s e %s disallineati: cleanup consentito, aggiornare prima del consumo',
                           root, child, parent)

    if any(candidates.values()):
        for stage, info in infos.items():
            _verify(root, stage, info)

    plan = []
    for stage, entries in candidates.items():
        for path, directory in entries:
            plan.append(dict(stage=stage, path=str(path.relative_to(root)),
                             directory=directory, bytes=_size(path, directory)))
    return {stage: info['generation'] for stage, info in infos.items()}, plan, stale


def cleanup_lot(root, *, dry_run=False):
    """Retain the active publications; offline readers are a precondition."""
    root = Path(root).absolute()
    _directory(root)
    with ExitStack() as stack:
        # Match the canonical writer order; acquire all stage locks before
        # planning, including low-level publishers that do not take parser_lock.
        for stage in STAGES:
            base = root / stage
            if base.exists() or base.is_symlink():
                _directory(base)
        stack.enter_context(run_lease(parser_lock(root)))
        for stage in STAGES:
            base = root / stage
            if base.is_dir():
                stack.enter_context(run_lease(base / '.generation-writer.lock'))
        active, plan, stale = plan_cleanup(root)
        result = dict(active=active, stale_stages=stale, dry_run=dry_run, candidates=plan, removed=[],
                      deferred=[], planned_bytes=sum(item['bytes'] for item in plan),
                      removed_bytes=0)
        if dry_run:
            return result
        for item in plan:
            path = root / item['path']
            try:
                # A partially removed directory must never retain a completion
                # receipt: a future identical publication can then rebuild it.
                if item['directory']:
                    (path / RECEIPT).unlink(missing_ok=True)
                    shutil.rmtree(path)
                else:
                    path.unlink()
            except OSError as exc:
                result['deferred'].append(dict(item, error=type(exc).__name__))
                logger.warning('Cleanup | rimozione rinviata: %s | %s', path, exc)
            else:
                result['removed'].append(item)
                result['removed_bytes'] += item['bytes']
        return result
