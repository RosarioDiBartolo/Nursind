"""Execution modes shared by the semantic runner and migrated stage adapters."""
from enum import Enum


class ExecutionMode(str, Enum):
    RESUME = "resume"
    VERIFY = "verify"
    REFRESH = "refresh"


# S2/S3 register only their fully migrated stage actions here.
# Signature: action(config, verbose, *, mode: ExecutionMode).
# The adapter owns source discovery, verification and the lot lease.
def _scan(*args, **kwargs):
    from core.drive.scan.checkpoint_runtime import run_checkpoint_scan
    return run_checkpoint_scan(*args, **kwargs)


def _collect(*args, **kwargs):
    from core.documents.collection.runtime import collect_pdfs
    return collect_pdfs(*args, **kwargs)


def _extract(*args, **kwargs):
    from core.documents.checkpoint_runtime import run_checkpoint_extract
    return run_checkpoint_extract(*args, **kwargs)


def _parse(config, verbose, *, mode):
    from core.semantic.parse_runtime import parse_config
    parse_config(config, verbose, mode=mode)
    return {'status': 'ok'}


CHECKPOINT_ACTIONS = {"parse_documents": _parse, "scan": _scan, "collect_pdfs": _collect, "extract_documents": _extract}
