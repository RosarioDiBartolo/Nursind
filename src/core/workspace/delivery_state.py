"""Explorer projection reader. Missing canonical data cannot authorize recovery."""
from core.workspace.canonical_page_state import STATES, state_aliases


def describe_delivery(row, stage):
    if "page_state_policy" not in row:
        return dict(state=None, page_state=None, delivery_state=None, delivery_reason=None,
                    operational_queue_eligible=False)
    return state_aliases(row, stage)
