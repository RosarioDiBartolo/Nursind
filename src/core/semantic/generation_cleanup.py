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
import stat
import time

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
    if stage == 'parsed' and info.get('storage') == 'sqlite':
        if current_parsed(root) != info:
            raise ValueError('Invalid SQLite revision')
        return info
    if (info.get('stage') != stage or not isinstance(ident, str)
            or not IDENT.fullmatch(ident) or info.get('publication_protocol') != PROTOCOL):
        raise ValueError(f'Manifest {stage} non valido o non supportato')
    target = generation(root, stage, info)
    _directory(target)
    return info


def _verify(root, stage, info):
    if stage == 'parsed':
        if current_parsed(root) != info:
            raise ValueError('Parsed cambiato durante il cleanup')
        verify_parsed(root, info)
        return
    target = generation(root, stage, info)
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
        if stage == 'parsed' and info.get('storage') == 'sqlite':
            continue  # Keep the pre-migration generation and source receipt for rollback.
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


def _retry_remove(action):
    """Retry transient access-denied errors, without changing filesystem ACLs."""
    for attempt in range(4):
        try:
            action()
            return
        except FileNotFoundError:
            return
        except PermissionError:
            if attempt == 3:
                raise
            time.sleep(0.05 * 2 ** attempt)


def _remove_file(path):
    if not _plain(path, directory=False):
        raise ValueError(f'Unsafe cleanup entry: {path}')
    size = path.stat().st_size
    _retry_remove(path.unlink)
    return size


def _remove_directory(path):
    """Clear the Windows ReadOnly attribute only on obsolete directories.

    Windows chmod toggles the ReadOnly attribute; it does not change ACLs.
    Reparse points and non-directories must never be modified.
    """
    if not _plain(path, directory=True):
        raise ValueError(f'Unsafe cleanup directory: {path}')
    mode = path.lstat()
    if getattr(mode, 'st_file_attributes', 0) & stat.FILE_ATTRIBUTE_READONLY:
        path.chmod(mode.st_mode | stat.S_IWRITE)
    path.rmdir()


def _remove_candidate(path, directory):
    """Remove all obsolete files before pruning directories, even if rmdir fails."""
    if not directory:
        return _remove_file(path), []
    _directory(path)
    errors, removed = [], 0
    receipt = path / RECEIPT
    # Invalidate the completion receipt first. If it cannot be removed,
    # do not modify any other contents of this publication.
    if receipt.exists():
        removed += _remove_file(receipt)

    def record(exc):
        errors.append(dict(path=str(exc.filename or path), error=str(exc)))

    # Plan validation has already rejected nested reparse points. Walk top-down
    # again to avoid following any newly encountered link; prune bottom-up only
    # after all files have been processed.
    directories = [path]
    for folder, dirs, names in os.walk(path, topdown=True, followlinks=False, onerror=record):
        base = Path(folder)
        for name in list(dirs):
            child = base / name
            if not _plain(child, directory=True):
                dirs.remove(name)
                errors.append(dict(path=str(child), error='Unsafe cleanup directory'))
            else:
                directories.append(child)
        for name in names:
            child = base / name
            try:
                removed += _remove_file(child)
            except (OSError, ValueError) as exc:
                errors.append(dict(path=str(child), error=str(exc)))
    for folder in reversed(directories):
        try:
            _retry_remove(lambda: _remove_directory(folder))
        except (OSError, ValueError) as exc:
            errors.append(dict(path=str(folder), error=str(exc)))
    return removed, errors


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
                removed, errors = _remove_candidate(path, item['directory'])
            except (OSError, ValueError) as exc:
                removed, errors = 0, [dict(path=str(path), error=str(exc))]
            result['removed_bytes'] += removed
            if errors:
                # Count the bytes actually removed even if empty directories
                # or individual locked files could not be deleted.
                result['deferred'].append(dict(item, removed_bytes=removed, errors=errors))
                logger.warning('Cleanup | rimozione parziale/rinviata: %s | byte eliminati=%d | '
                               'elementi non rimossi=%d | primo errore=%s',
                               path, removed, len(errors), errors[0]['error'])
            else:
                result['removed'].append(item)
        return result
