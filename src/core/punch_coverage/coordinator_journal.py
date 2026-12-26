"""M3 append-only diagnostic attempt journal. No operational storage."""

from pathlib import Path
import json

from core.pipeline.fingerprints import fingerprint
from core.punch_coverage.audit import _publish

SCHEMA = "nursind.punch_coordinator.journal.v1"


class Journal:
    """One writer holds the caller's OS lease. Immutable files form a hash chain."""

    def __init__(self, path, run_id):
        self.path = Path(path)
        self.run_id = run_id
        self.path.mkdir(parents=True, exist_ok=True)
        self.events = []
        for file in sorted(self.path.glob("*.json")):
            event = json.loads(file.read_bytes())
            payload = {k: v for k, v in event.items() if k != "id"}
            ordinal = len(self.events) + 1
            prev = self.events[-1]["id"] if self.events else None
            if (
                file.name != f"{ordinal:08d}.json"
                or event.get("seq") != ordinal
                or event.get("previous") != prev
                or event.get("run_id") != run_id
                or event.get("schema") != SCHEMA
                or event.get("id") != fingerprint(payload)
            ):
                raise ValueError("invalid_journal_chain")
            self.events.append(event)

    def append(self, kind, page_id, request_id, payload):
        seq = len(self.events) + 1
        event = dict(
            schema=SCHEMA,
            run_id=self.run_id,
            seq=seq,
            previous=self.events[-1]["id"] if self.events else None,
            kind=kind,
            page_id=page_id,
            request_id=request_id,
            payload=payload,
        )
        event = dict(id=fingerprint(event), **event)
        _publish(self.path / f"{seq:08d}.json", event)
        # Re-read canonical JSON types (tuple/list invariance across resume).
        event = json.loads((self.path / f"{seq:08d}.json").read_bytes())
        self.events.append(event)
        return event
