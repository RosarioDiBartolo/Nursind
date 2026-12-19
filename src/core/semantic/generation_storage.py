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


def retire_external_summary(root, info):
    """Only retire the previous recovery tool's sidecar after successful activation."""
    stage = info['stage']
    if stage not in ('parsed', 'effective') or info.get('gap_summary_version', 0) < 2:
        return
    path = root / stage / 'gap_summary.json'
    if path.is_file() and not path.is_symlink():
        try:
            data = load_json(str(path))
            if isinstance(data, dict) and data.get('schema_version') == 2 and data.get('stage') == stage:
                path.unlink()
        except (ValueError, OSError):
            logger.warning('%s | riepilogo esterno non rimosso', stage)


def generation_identity(payload):
    # Separate this protocol from old directory-rename generations, including
    # historical ones still pinned by readers and manifests.
    return fingerprint([PROTOCOL, payload])


def _checksums(target, expected, stage):
    return {name: file_digest(target / name) for name in track_progress(
        sorted(expected), total=len(expected), stage=f'{stage} | verifica integrità file')}


def receipt_files(target, info, expected):
    """Read the completion receipt and check its exact scope before reuse."""
    record = load_json(str(target / RECEIPT))
    files = record.get('files', {})
    if record.get('generation') != info['generation'] or set(files) != set(expected):
        raise ValueError(f'Corrupt completed semantic generation: {target}')
    return files


def verify_generation(target, info, expected):
    files = receipt_files(target, info, expected)
    if files != _checksums(target, expected, info['stage']):
        raise ValueError(f'Corrupt completed semantic generation: {target}')
    return files


def publish_generation(root, stage, info, expected, build, *, activate=True):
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
            verify_generation(target, info, expected)
        else:
            if pointer.is_file() and load_json(str(pointer)).get('generation') == info['generation']:
                raise ValueError(f'Published semantic generation missing completion receipt: {target}')
            if target.exists():
                logger.warning('%s | recupero generazione non pubblicata: %s', stage, target.name)
            target.mkdir(parents=True, exist_ok=True)
            copied = build(target) or {}
            files = _checksums(target, expected, stage)
            if any(files.get(name) != digest for name, digest in copied.items()):
                raise ValueError(f'Corrupt reused semantic file in {target}')
            current_operation().phase(f'{stage} | registrazione generazione completa')
            write_json(str(receipt), {'generation': info['generation'], 'files': files})
        if not activate:
            return reused
        current_operation().phase(f'{stage} | pubblicazione manifest atomico')
        if not pointer.is_file() or load_json(str(pointer)) != info:
            write_json(str(pointer), info)
        retire_external_summary(root, info)
    return reused
