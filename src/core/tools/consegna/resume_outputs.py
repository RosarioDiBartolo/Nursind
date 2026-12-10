"""Retain previous derived outputs and restore them if regeneration fails."""

from contextlib import contextmanager
import time

from core.tools.consegna.resume_plan import owned_outputs


@contextmanager
def replace_stage(config, step, *, paths=None):
    root = config.paths.pipeline_root.resolve()
    directory = root / ".pipeline-resume/backups" / step / str(time.time_ns())
    moved = []
    prepared = False
    try:
        for path in owned_outputs(config, step, paths=paths):
            if not path.is_file():
                continue
            if not path.resolve().is_relative_to(root):
                raise ValueError(f"Derived output outside lot: {path}")
            directory.mkdir(parents=True, exist_ok=True)
            backup = directory / path.name
            path.replace(backup)
            moved.append((path, backup))
        prepared = True
        yield
    except BaseException:
        if prepared:
            for path in owned_outputs(config, step, paths=paths):
                if path.is_file() and path.resolve().is_relative_to(root):
                    path.unlink()
        for original, backup in moved:
            backup.replace(original)
        raise
