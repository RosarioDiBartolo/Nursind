"""Publish only the explicit block manifests, retaining exact originals."""
import json
from pathlib import Path
from core.drive.fs_utils import atomic_output
from core.pipeline.fingerprints import file_digest
from core.pipeline.progress import progress_operation
from core.workspace.block_catalog_migration import plan,apply


def publish_and_activate(runs,expected,backup):
    runs=Path(runs).resolve();backup=Path(backup).resolve()
    if backup.is_relative_to(runs):raise ValueError('Backup must be outside runs')
    actual=plan(runs)
    if actual!=expected or actual['problems']:raise ValueError('Catalog plan stale or invalid')
    backup.mkdir(parents=True,exist_ok=False)
    staged=[]
    with progress_operation('Catalog | publish explicit block manifests',total=len(actual['manifests'])) as work:
        for index,(scope,manifest) in enumerate(actual['manifests'].items()):
            path=runs/scope/'manifest.json'
            if path.resolve()!=path:raise ValueError('Manifest path escapes scope')
            original=backup/f'{index}.manifest.json'
            original.write_bytes(path.read_bytes())
            staged.append((path,original,file_digest(original),manifest))
        ledger={'plan_identity':actual['identity'],'originals':[{'block':path.parent.name,'backup':original.name,'sha256':sha} for path,original,sha,_ in staged]}
        with atomic_output(backup/'ledger.json',encoding='utf-8') as stream:json.dump(ledger,stream)
        published=[]
        try:
            for path,original,sha,manifest in staged:
                if file_digest(path)!=sha:raise ValueError('Block manifest changed after backup')
                with atomic_output(path,encoding='utf-8') as stream:json.dump(manifest,stream,ensure_ascii=True,indent=2)
                published.append((path,original,file_digest(path)))
                work.advance()
            result=apply(runs,actual)
        except BaseException:
            for path,original,after in reversed(published):
                if file_digest(path)!=after:raise RuntimeError('Concurrent manifest change; manual restore from backup required')
                with atomic_output(path,'wb') as stream:stream.write(original.read_bytes())
            raise
        work.finish(details=f'blocks={len(published)} backup={backup}')
    return result
