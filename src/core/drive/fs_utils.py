import os
from contextlib import contextmanager
from pathlib import Path
from tempfile import NamedTemporaryFile



def ensure_dir(path: str):
    os.makedirs(path, exist_ok=True)


def ensure_parent_dir(path: str) -> None:
    ensure_dir(os.path.dirname(path) or ".")


@contextmanager
def atomic_output(path, mode="w", **kwargs):
    """Publish a complete file on the same filesystem; preserve the old file on error."""
    destination = Path(path)
    ensure_parent_dir(str(destination))
    temporary = None
    try:
        with NamedTemporaryFile(mode=mode, dir=destination.parent, prefix=".write-",
                                suffix=".tmp", delete=False, **kwargs) as handle:
            temporary = Path(handle.name)
            yield handle
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, destination)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


