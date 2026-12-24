"""Canonical block/lot identity and discovery, independent of processed artifacts."""
from dataclasses import dataclass
import logging
from pathlib import Path

from core.drive.io_json import load_json
from core.pipeline.progress import progress_operation

logger = logging.getLogger(__name__)
MANIFEST = 'manifest.json'
CONFIG = 'config.json'
SKIP = frozenset({'artifacts', 'review', 'reviews', 'censimento', 'consegna-v2',
                  'diagnostics', 'documents', 'generations', 'mapping', 'node_modules', 'docs'})


def relative_path(value):
    path = Path(str(value).replace('\\', '/'))
    if (path.is_absolute() or path.drive or not path.parts or any(
            part == '..' or part.startswith('.') or part.casefold() in SKIP for part in path.parts)):
        raise ValueError(f'Percorso lotto non valido: {value}')
    return path


def _raw_manifest(folder, kind=None):
    path = Path(folder) / MANIFEST
    if not path.is_file():
        return None
    value = load_json(str(path))
    # Other tools have their own manifests (census, review, benchmark).
    if not isinstance(value, dict) or value.get('type') not in ('block', 'lot'):
        return None
    if kind and value['type'] != kind:
        raise ValueError(f'Manifest {kind} atteso: {path}')
    if not isinstance(value.get('name'), str) or not value['name'].strip():
        raise ValueError(f'Nome mancante nel manifest: {path}')
    if value['type'] == 'lot' and (not isinstance(value.get('drive_root_id'), str)
                                  or not value['drive_root_id'].strip()):
        raise ValueError(f'drive_root_id mancante nel manifest: {path}')
    return value


def declared_entries(block, info):
    """Validate all explicit lot paths once; never discover nested files."""
    if 'lots' not in info:
        return None
    if not isinstance(info['lots'],list) or not isinstance(info.get('id'),str) or not info['id']:
        raise ValueError(f'Invalid explicit block manifest: {block}')
    block=Path(block).resolve()
    entries={}
    ids=set()
    for entry in info['lots']:
        if not isinstance(entry,dict):
            raise ValueError('Invalid lot declaration')
        rel=relative_path(entry.get('path',''))
        path=block/rel
        ident=entry.get('id')
        if (path.resolve()!=path or not isinstance(ident,str) or not ident or ident in ids
                or not isinstance(entry.get('name'),str) or not entry['name'].strip()
                or not isinstance(entry.get('drive_root_id'),str) or not entry['drive_root_id'].strip()):
            raise ValueError(f'Invalid explicit lot declaration: {rel}')
        if any(path==other or path.is_relative_to(other) or other.is_relative_to(path) for other in entries):
            raise ValueError(f'Overlapping explicit lots: {rel}')
        ids.add(ident)
        entries[path]=dict(entry,type='lot')
    return entries


def read_manifest(folder, kind=None):
    """The central block declaration overrides all historical per-lot files."""
    folder=Path(folder).resolve()
    if kind=='block':
        return _raw_manifest(folder,kind)
    # Check outer declarations first: obsolete nested manifests cannot override
    # or even invalidate a migrated block's explicit inventory.
    for parent in reversed(folder.parents):
        owner=_raw_manifest(parent)
        if owner and owner['type']=='block':
            entries=declared_entries(parent,owner)
            if entries is not None:
                return entries.get(folder)
    return _raw_manifest(folder,kind)


def owning_block(folder):
    folder = Path(folder).resolve()
    for parent in folder.parents:
        info = read_manifest(parent)
        if info and info['type'] == 'block':
            return parent
        if info and info['type'] == 'lot':
            raise ValueError(f'Lotti sovrapposti: {folder}')
    return None


@dataclass(frozen=True)
class Lot:
    folder: Path
    block: Path | None
    manifest: dict

    @property
    def artifacts(self):
        root = self.folder / 'artifacts'
        if root.resolve() != root:
            raise ValueError(f'Percorso artifacts non valido: {root}')
        return root

    @property
    def key(self):
        return self.folder.relative_to(self.block).as_posix() if self.block else self.folder.name


def read_lot(folder):
    folder = Path(folder).resolve()
    info = read_manifest(folder, 'lot')
    if info is None:
        raise ValueError(f'Manifest lotto mancante: {folder / MANIFEST}')
    return Lot(folder, owning_block(folder), info)


def discover(run, *, detached=False):
    """Find declared lots; detached mode only admits pre-manifest isolated snapshots.

    A declared block is always manifest-only, even for empty/unprocessed lots.
    """
    run = Path(run).resolve()
    if not run.is_dir():
        raise ValueError(f'Run inesistente: {run}')
    found = {}
    def walk(folder, block):
        info = _raw_manifest(folder)
        if info and info['type'] == 'block':
            if block is not None and block != folder:
                raise ValueError(f'Blocchi annidati non supportati: {folder}')
            block = folder
            entries=declared_entries(folder,info)
            if entries is not None:
                for path,entry in entries.items():
                    found[path.relative_to(run).as_posix()]=Lot(path,folder,entry).artifacts
                return
        if info and info['type'] == 'lot':
            lot = Lot(folder, block, info)
            if folder != run:
                found[folder.relative_to(run).as_posix()] = lot.artifacts
            # Nested lot manifests are invalid, not silently ignored.
            child = next(_nested_manifests(folder), None)
            if child is not None:
                raise ValueError(f'Lotti sovrapposti: {folder} e {child}')
            return
        if detached and block is None:
            root = folder / 'artifacts'
            if folder != run and _artifact_root(root):
                found[folder.relative_to(run).as_posix()] = root
                return
            if folder != run and (folder / 'documents/docs').is_dir():
                found[folder.relative_to(run).as_posix()] = folder
                return
        for child in children(folder):
            walk(child, block)

    with progress_operation(f'Ricerca manifest | {run}', quiet=True) as progress:
        owner=owning_block(run)
        entries=declared_entries(owner,_raw_manifest(owner)) if owner is not None else None
        if entries is not None:
            for path,entry in entries.items():
                if path!=run and path.is_relative_to(run):
                    found[path.relative_to(run).as_posix()]=Lot(path,owner,entry).artifacts
        else:
            walk(run,owner)
        progress.advance(len(found))
        progress.finish(details=f'lotti={len(found)} | run={run}')
    return dict(sorted(found.items()))


def children(folder):
    return sorted((entry for entry in folder.iterdir() if entry.is_dir()
                   and not entry.name.startswith('.') and entry.name.casefold() not in SKIP
                   and not entry.is_symlink() and not getattr(entry, 'is_junction', lambda: False)()),
                  key=lambda p: p.name.casefold())


def _nested_manifests(folder):
    for child in children(folder):
        if _raw_manifest(child) is not None:
            yield child
        else:
            yield from _nested_manifests(child)


def _artifact_root(path):
    return path.is_dir() and path.resolve() == path and any(
        (path / name).is_dir() for name in ('parsed', 'events', 'documents', 'scan'))


def select_lots(run, lot=None):
    run = Path(run).resolve()
    if not run.is_dir() or any(p.casefold() == 'artifacts' for p in run.parts):
        raise ValueError(f'Indicare una directory run valida, non artifacts: {run}')
    if lot is None:
        result = discover(run, detached=True)
        if not result:
            raise ValueError(f'Nessun lotto trovato in {run}')
        return result
    names = [lot] if isinstance(lot, str) else lot
    if not names:
        raise ValueError('Selezione lotti vuota')
    result = {}
    for name in names:
        relative = relative_path(name)
        folder = run / relative
        if folder.resolve() != folder:
            raise ValueError(f'Lotto non valido: {name}')
        info = read_manifest(folder, 'lot')
        if info:
            declared = read_lot(folder)
            scope = read_manifest(run)
            if scope and scope['type'] == 'block' and declared.block != run:
                raise ValueError(f'Lotto fuori dal blocco: {name}')
            root = declared.artifacts
        elif owning_block(folder) is None and _artifact_root(folder / 'artifacts'):
            # Detached snapshots used for review/inspection, never pipeline config.
            root = folder / 'artifacts'
        else:
            raise ValueError(f'Lotto non trovato: {name}')
        result[relative.as_posix()] = root
        logger.info('Lotto selezionato direttamente: %s', relative.as_posix())
    return result
