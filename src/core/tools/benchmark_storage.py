"""Local, immutable benchmark inputs and receipts; never write into runs."""
import re
from pathlib import Path
from shutil import copyfileobj

from core.drive.fs_utils import atomic_output
from core.drive.io_json import load_json, write_json
from core.pipeline.fingerprints import file_digest, fingerprint


def location(root, *names):
    root = Path(root).resolve()
    if any(part.lower() in {'runs', 'artifacts', '.git', 'workspace', '.nursind-server'} for part in root.parts):
        raise ValueError('Benchmark storage must be outside operational and Git directories')
    repository = Path(__file__).resolve().parents[3]
    if root.is_relative_to(repository) and (root == repository or root.relative_to(repository).parts[0] not in {'benchmarks','.tmp'}):
        raise ValueError('Use the Git-ignored benchmarks or .tmp directory inside the repository')
    if any(not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,100}', name) for name in names):
        raise ValueError('Invalid benchmark name')
    path = root.joinpath(*names)
    if path.resolve() != path:
        raise ValueError('Benchmark paths must not traverse links')
    return path


def reserve(path):
    path.mkdir(parents=True, exist_ok=False)
    return path


def seal(path, payload):
    result = dict(payload, identity=fingerprint(payload))
    write_json(str(path), result)
    return result


def receipt(path, schema):
    result = load_json(str(path))
    if result.get('schema') != schema or result.get('identity') != fingerprint({k: v for k, v in result.items() if k != 'identity'}):
        raise ValueError('Invalid benchmark receipt')
    return result


def checked(root, relative, expected):
    path = root / relative
    if path.resolve() != path or not path.is_relative_to(root) or not path.is_file() or file_digest(path) != expected:
        raise ValueError('Benchmark input missing or changed')
    return path


def freeze(source, target, expected):
    with source.open('rb') as stream, atomic_output(target, 'wb') as out:
        copyfileobj(stream, out)
    if file_digest(target) != expected:
        target.unlink(missing_ok=True)
        raise ValueError('Source changed while freezing benchmark input')
