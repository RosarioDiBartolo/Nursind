"""Publish immutable generations without renaming or deleting directories."""
import logging

from core.drive.io_json import load_json, write_json
from core.pipeline.completion import track_progress
from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.progress import current_operation
from core.pipeline.task_store import run_lease

logger = logging.getLogger(__name__)
PROTOCOL = 'direct-files-v2'
RECEIPT = '.complete.json'


def generation_identity(payload):
    # Separate this protocol from old directory-rename generations, including
    # historical ones still pinned by readers and manifests.
    return fingerprint([PROTOCOL, payload])


def _checksums(target, expected, stage):
    return {name: file_digest(target / name) for name in track_progress(
        sorted(expected), total=len(expected), stage=f'{stage} | verifica integrità file')}


def publish_generation(root, stage, info, expected, build):
    """Serialize writers; only the manifest makes a verified generation visible.

    Incomplete, unpublished directories can be overwritten on retry. Completed
    directories are never modified, even if a manifest switch was interrupted.
    """
    base = root / stage
    target = base / 'generations' / info['generation']
    pointer = base / 'run_manifest.json'
    receipt = target / RECEIPT
    expected = frozenset(expected)
    current_operation().phase(f'{stage} | acquisizione lock pubblicazione')
    with run_lease(base / '.generation-writer.lock'):
        reused = receipt.is_file()
        if reused:
            record = load_json(str(receipt))
            if (record.get('generation') != info['generation'] or
                    record.get('files') != _checksums(target, expected, stage)):
                raise ValueError(f'Corrupt completed semantic generation: {target}')
        else:
            if pointer.is_file() and load_json(str(pointer)).get('generation') == info['generation']:
                raise ValueError(f'Published semantic generation missing completion receipt: {target}')
            if target.exists():
                logger.warning('%s | recupero generazione non pubblicata: %s', stage, target.name)
            target.mkdir(parents=True, exist_ok=True)
            build(target)
            files = _checksums(target, expected, stage)
            current_operation().phase(f'{stage} | registrazione generazione completa')
            write_json(str(receipt), {'generation': info['generation'], 'files': files})
        current_operation().phase(f'{stage} | pubblicazione manifest atomico')
        write_json(str(pointer), info)
    return reused
