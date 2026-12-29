"""Verify approved batch artifacts before the normal transactional AI import."""
import json
from hashlib import sha256
from pathlib import Path
from zipfile import ZipFile

from core.integration.review_inputs import route_review
from core.integration.review_page_identity import normalized_pdf_digest, physical_page
from core.pipeline.fingerprints import file_digest, fingerprint
from core.pipeline.progress import progress_operation
from core.workspace.historical_review_coverage import SCOPE_SCHEMA


def integrate_review(ws, args):
    approved = args.approved_review_scope
    with progress_operation("Workspace | integrazione AI") as progress:
        progress.set_activity(f"verifica pacchetto e risposta | attestazioni={len(approved)}")
        artifacts = (args.package, args.response)
        hashes = tuple(map(file_digest, artifacts)) if approved else ()
        routed = route_review(args.run, *artifacts)
        if args.assignment not in routed["groups"]:
            raise ValueError("Assignment not in package")
        pages = routed["groups"][args.assignment]
        payload = {**routed["payload"], "pages": pages}
        scopes = {}
        if approved:
            if hashes != tuple(map(file_digest, artifacts)):
                raise ValueError("Review artifacts changed during routing")
            assigned = {a["page_ref"]: p for p in routed["manifest"]["pages"]
                        for a in p["assignments"] if a["lot"] == args.assignment}
            readings = {p["page_ref"]: p for p in pages}
            for path, digest in approved:
                scope = json.loads(Path(path).read_text(encoding="utf-8-sig"))
                if not isinstance(scope, dict) or not isinstance(scope.get("page_ref"), str):
                    raise ValueError("Invalid review scope")
                ref = scope["page_ref"]
                if (ref in scopes or ref not in readings or scope.get("schema") != SCOPE_SCHEMA
                        or fingerprint(scope) != digest
                        or hashes != (scope.get("assignment_artifact_sha256"),
                                      scope.get("response_artifact_sha256"))
                        or physical_page(assigned[ref]) != (scope.get("source_digest"), scope.get("page_no"))
                        or scope.get("review_revision") != readings[ref]["revision"]
                        or scope.get("reading_sha") != fingerprint(readings[ref])
                        or scope.get("run_id") != payload["source"].get("run_id")):
                    raise ValueError("Unbound or ambiguous review scope")
                scopes[ref] = scope
            with ZipFile(args.package) as archive:
                for ref in scopes:
                    entry = assigned[ref]
                    pdf = archive.read(entry["pdf"])
                    if (sha256(pdf).hexdigest() != entry["exported_pdf_sha256"]
                            or normalized_pdf_digest(pdf) != entry["normalized_pdf_sha256"]):
                        raise ValueError("Review page PDF does not match package manifest")
        progress.set_activity(f"composizione e proiezione | pagine={len(pages)}")
        result = ws.import_ai(args.lot, payload, scope_receipts=scopes,
                              approved_scope_digests={digest for _, digest in approved})
        progress.finish(details=f"pagine={len(pages)} | attestazioni={len(scopes)} | "
                                f"revisione={result['revision']} | DB={ws.path}")
        return result
