"""One-way migration of an indexed operational block without touching artifacts."""
from pathlib import Path
from copy import deepcopy
from collections import Counter
import json
import logging
import os

from core.config import load_pipeline_config, load_lot_config, merge_steps
from core.drive.io_json import load_json, write_json
from core.pipeline.progress import progress_operation
from core.pipeline.task_store import run_lease
from core.run_manifest import CONFIG, MANIFEST, discover, relative_path
from core.tools.consegna.plan import discover as delivery_groups, _add_group, inside

logger = logging.getLogger(__name__)


def common_steps(values):
    """Use the most frequent value for keys present in every lot; omit optional keys."""
    result = {}
    for key, value in values[0].items():
        if any(key not in other for other in values[1:]):
            continue
        peers = [other[key] for other in values]
        if all(isinstance(item, dict) for item in peers):
            shared = common_steps(peers)
            if shared or all(not item for item in peers):
                result[key] = shared
        elif all(not isinstance(item, dict) for item in peers):
            encoded = [json.dumps(item, sort_keys=True) for item in peers]
            result[key] = json.loads(Counter(encoded).most_common(1)[0][0])
    return result


def differences(value, base):
    result = {}
    for key, item in value.items():
        if key not in base:
            result[key] = deepcopy(item)
        elif isinstance(item, dict) and isinstance(base[key], dict):
            delta = differences(item, base[key])
            if delta:
                result[key] = delta
        elif type(item) is not type(base[key]) or item != base[key]:
            result[key] = deepcopy(item)
    return result


def _group_signature(groups):
    return {group.name: (group.rule, group.question, tuple(sorted(group.roots))) for group in groups}


def _read_plan(block, index, progress):
    rows = index['runs']
    if not isinstance(rows, list) or not rows:
        raise ValueError('Indice senza lotti operativi')
    originals, manifests, paths = {}, {}, {}
    progress.phase('Validazione configurazioni originali', total=len(rows))
    for row in rows:
        relative = relative_path(row['config'])
        if relative.name != 'pipeline.json':
            raise ValueError('Configurazione precedente non canonica')
        folder = block / relative.parent
        if folder == block or folder.resolve() != folder:
            raise ValueError('Percorso lotto non valido')
        key = relative.parent.as_posix()
        if key in originals or any(folder in p.parent.parents or p.parent in folder.parents for p in paths.values()):
            raise ValueError("Lotti sovrapposti nell'indice")
        path = block / relative
        if path.resolve() != path:
            raise ValueError(f'Collegamento config non consentito: {key}')
        old = load_pipeline_config(path)
        if old.paths.pipeline_root != folder / 'artifacts' or (row.get('artifacts') and
                (block / row['artifacts']).resolve() != old.paths.pipeline_root):
            raise ValueError(f'Gli artifacts non sono nel percorso canonico: {key}')
        if row.get('drive_root_id') and row['drive_root_id'] != old.drive_root_id:
            raise ValueError(f'Identita Drive diversa dal censimento: {key}')
        manifest = {'type': 'lot', 'name': old.name, 'drive_root_id': old.drive_root_id,
                    'delivery_group': row.get('gruppo', relative.parent.parts[0])}
        if row.get('criterio') is not None:
            manifest['counting_rule'] = row['criterio']
        if row.get('quesito'):
            question = (block / row['quesito']).resolve()
            if not question.is_relative_to(block):
                raise ValueError('Quesito fuori dal blocco')
            manifest['question_file'] = Path(os.path.relpath(question, folder)).as_posix()
        if row.get('quesito_status'):
            manifest['question_status'] = row['quesito_status']
        originals[key], manifests[key], paths[key] = old, manifest, path
        progress.advance()
    base = common_steps([old.steps for old in originals.values()])
    overrides = {key: delta for key, old in originals.items()
                 if (delta := differences(old.steps, base))}
    for key, old in originals.items():
        if merge_steps(base, overrides.get(key, {})) != old.steps:
            raise ValueError(f'Configurazione non preservata: {key}')
    return originals, manifests, paths, {'steps': base, **({'overrides': overrides} if overrides else {})}


def migrate(block, *, apply=False):
    block = Path(block).resolve(strict=True)
    index_path = block / 'indice.json'
    with progress_operation(f'Migrazione manifest | {block}') as progress:
        index = load_json(str(index_path))
        originals, manifests, paths, config = _read_plan(block, index, progress)
        old_groups = {}
        for row in index['runs']:
            key = Path(row['config']).parent.as_posix()
            root = originals[key].paths.pipeline_root
            question = inside(block, row.get('quesito', root.parent / 'Quesito.md'))
            _add_group(old_groups, row.get('gruppo', key.split('/')[0]), root,
                       row.get('criterio'), question, row.get('quesito_status', 'documentato'))
        before = _group_signature(old_groups.values())
        # Preserve the censused metadata and original inventory as an audit artifact,
        # not as a second operational index. The artifact trees are never written.
        audit = block / 'diagnostics' / 'manifest_migration_inventory.json'
        from core.workspace.block_catalog import stable_id
        block_manifest = {'type': 'block', 'name': block.name,'id':stable_id('block',block.name),
                          'lots':[dict({k:v for k,v in manifests[key].items() if k!='type'},
                                       id=stable_id('lot',block.name+'/'+key),path=key) for key in sorted(manifests)]}
        if index.get('manifest'):
            block_manifest['census_manifest'] = index['manifest']
        targets = {block / CONFIG: config,
                   block / MANIFEST: block_manifest, audit: index}
        if any(path.resolve() != path or not path.is_relative_to(block) for path in targets):
            raise ValueError('Destinazione fuori dal blocco o collegamento non consentito')
        if any(path.exists() for path in targets):
            raise ValueError('Destinazione gia esistente: migrazione interrotta senza sovrascrivere')
        report = {'block': str(block), 'lots': len(paths), 'overrides': len(config.get('overrides', {})),
                  'delivery_groups': len(before), 'config': str(block / CONFIG),
                  'inventory': str(audit), 'status': 'planned'}
        if not apply:
            progress.finish(details=f"lotti={len(paths)} | override={report['overrides']} | sola lettura")
            return report
        with run_lease(block / '.manifest-migration.lock'):
            written = []
            try:
                progress.phase('Pubblicazione manifest e config', total=len(targets))
                # Publish the block marker last; old files remain intact until verification.
                for path in [p for p in targets if p != block / MANIFEST] + [block / MANIFEST]:
                    if path.exists():
                        raise ValueError('Destinazione comparsa durante la migrazione')
                    write_json(str(path), targets[path])
                    written.append(path)
                    progress.advance()
                progress.phase('Verifica configurazioni e consegne', total=len(paths))
                if set(discover(block)) != set(paths):
                    raise ValueError('Perimetro dei lotti modificato')
                for key, old in originals.items():
                    new = load_lot_config(paths[key].parent)
                    if (new.name, new.drive_root_id, new.paths, new.steps) != (old.name, old.drive_root_id, old.paths, old.steps):
                        raise ValueError(f'Configurazione effettiva modificata: {key}')
                    progress.advance()
                if _group_signature(delivery_groups(block)) != before:
                    raise ValueError('Raggruppamento o quesiti di consegna modificati')
            except BaseException:
                for path in reversed(written):
                    path.unlink()
                raise
            progress.phase('Rimozione configurazioni sostituite', total=len(paths)+1)
            removed, failures = 0, []
            for path in [*paths.values(), index_path]:
                try:
                    path.unlink()
                    removed += 1
                except OSError as exc:
                    failures.append(str(path.relative_to(block)))
                    logger.warning('Rimozione file precedente non riuscita: %s (%s)', path.relative_to(block), type(exc).__name__)
                progress.advance()
        report['status'] = 'partial' if failures else 'success'
        report['removed'] = removed
        report['remaining'] = failures
        progress.finish(status=report['status'], details=f"lotti={len(paths)} | rimossi={removed} | errori={len(failures)} | config={report['config']}")
        return report
