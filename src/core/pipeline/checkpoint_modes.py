"""Execution modes shared by the semantic runner and migrated stage adapters."""
from enum import Enum


class ExecutionMode(str, Enum):
    RESUME = "resume"
    VERIFY = "verify"
    REFRESH = "refresh"


# S2/S3 register only their fully migrated stage actions here.
# Signature: action(config, verbose, *, mode: ExecutionMode).
# The adapter owns source discovery, verification and the lot lease.
CHECKPOINT_ACTIONS = {}
