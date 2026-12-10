"""Local-only Inspector annotations; never alter event artifacts."""
import json
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock
from uuid import uuid4

class AnnotationStore:
    def __init__(self, path: Path):
        self.path = path
        self.lock = RLock()

    def list(self):
        with self.lock:
            if not self.path.exists():
                return []
            return json.loads(self.path.read_text(encoding="utf-8"))

    def add(self, payload):
        if not isinstance(payload, dict):
            raise ValueError("Invalid annotation")
        note, reference = payload.get("note"), payload.get("reference")
        if not isinstance(note, str) or not note.strip() or len(note) > 16000:
            raise ValueError("Invalid note")
        if not isinstance(reference, dict) or not all(reference.get(k) for k in ("lot", "document_id", "page_no", "layer")):
            raise ValueError("Invalid reference")
        idempotent = payload.get("idempotent", False)
        if not isinstance(idempotent, bool):
            raise ValueError("Invalid idempotent flag")
        with self.lock:
            items = self.list()
            if idempotent:
                for existing in items:
                    if existing["note"] == note.strip() and existing["reference"] == reference:
                        return existing
            entry = {"id": uuid4().hex, "number": max((n["number"] for n in items), default=0)+1,
                     "created_at": datetime.now(timezone.utc).isoformat(),
                     "note": note.strip(), "reference": reference}
            temporary = self.path.with_suffix(".tmp")
            temporary.write_text(json.dumps([*items, entry], ensure_ascii=False, indent=2), encoding="utf-8")
            temporary.replace(self.path)
            return entry
