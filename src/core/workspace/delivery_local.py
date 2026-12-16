"""Replace a complete local group, preserving unowned files and crash recovery."""
from shutil import copytree, copy2, rmtree
from pathlib import Path
from core.workspace.delivery import OUTPUTS


def replace_group(staged,target):
    target=Path(target)
    target.parent.mkdir(parents=True,exist_ok=True)
    state=target.parent.parent/'.delivery-state'/target.name
    state.mkdir(parents=True,exist_ok=True)
    previous=state/'previous'
    # Recover an interrupted rename before attempting a new publication.
    if previous.exists() and not target.exists():
        previous.rename(target)
    if target.exists():
        if target.is_symlink() or not target.is_dir():
            raise ValueError('Invalid local delivery directory')
        for path in target.iterdir():
            if path.name in OUTPUTS:
                continue
            if path.is_symlink():
                raise ValueError('Symlink in local delivery')
            if path.is_dir():
                copytree(path,staged/path.name)
            else:
                copy2(path,staged/path.name)
        if previous.exists():
            rmtree(previous)
        target.rename(previous)
    try:
        staged.rename(target)
    except BaseException:
        if previous.exists() and not target.exists():
            previous.rename(target)
        raise
