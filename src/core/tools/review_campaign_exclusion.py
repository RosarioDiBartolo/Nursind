"""Conservative reviewed-page operational exclusion; no I/O or production mutations.

This isolated module is deliberately outside the replay fingerprint scope.
History adapters must supply a complete attested inventory before any new operational action.
"""
from collections import Counter, defaultdict
from dataclasses import dataclass, field
import re

_SHA = re.compile(r"[0-9a-f]{64}", re.I)
_PAGE = re.compile(r"#p([1-9][0-9]*)$")

OPERATIONAL_ACTIONS = frozenset({
    'new_review', 'review_export', 'review_dispatch', 'delivery_review_queue',
    'coverage_obligation_execution', 'local_ocr_recovery', 'manual_recovery',
    'guarded_import', 'corrective_parse', 'replay_admission', 'gap_closure',
    'page_reprocess', 'classification_recovery', 'source_update',
})
EVIDENCE_CLASSES = frozenset({
    'REVIEW_EXPOSURE', 'CANONICAL_REVIEW_SOURCE', 'HISTORICAL_REVIEW_SOURCE',
    'UNKNOWN_DISPATCH', 'UNCLASSIFIED_REVIEW_EVIDENCE',
})


def physical_identity(row):
    digest = row.get('source_digest')
    number = row.get('original_page', row.get('page_no'))
    ref = row.get('page_ref', row.get('ref', ''))
    match = _PAGE.search(str(ref))
    if number is None and match:
        number = int(match.group(1))
    if type(number) is not int or number < 1:
        return None
    if match and number != int(match.group(1)):
        return None
    if not isinstance(digest, str) or not _SHA.fullmatch(digest):
        return None
    return digest.lower(), number


def canonical_identity(row):
    lot, ref = row.get('lot'), row.get('page_ref', row.get('ref'))
    return (lot, ref) if isinstance(lot, str) and lot and isinstance(ref, str) and ref else None


@dataclass
class ReviewHistory:
    """Monotonic union of physical pages, canonical refs, and exposure receipts.

    No status (partial, stale, revoked, failed validation) releases a page whose
    review was performed. Unknown delivery cannot be assumed unsent. An old
    source without attested physical identity blocks readiness of the inventory.
    """
    physical: dict = field(default_factory=lambda: defaultdict(set))
    canonical: dict = field(default_factory=lambda: defaultdict(set))
    unresolved: set = field(default_factory=set)
    complete: bool = False
    evidence_classes: dict = field(default_factory=lambda: defaultdict(set))

    def record(self, row, receipt_id, *, evidence_class='REVIEW_EXPOSURE'):
        if not isinstance(receipt_id, str) or not receipt_id:
            raise ValueError('Review evidence requires a stable receipt ID')
        if evidence_class not in EVIDENCE_CLASSES:
            raise ValueError('Unknown review evidence class')
        self.evidence_classes[receipt_id].add(evidence_class)
        canonical = canonical_identity(row)
        physical = physical_identity(row)
        if canonical:
            self.canonical[canonical].add(receipt_id)
        if physical:
            self.physical[physical].add(receipt_id)
        else:
            self.unresolved.add(receipt_id)

    def record_manifest(self, pages, receipt_id):
        """Record verified review/exposure manifest pages including alias assignments.

        The caller verifies the artifact checksum and exposure/sent outcome;
        mere package preparation is not proof of completed review. Known or
        ambiguous dispatch is nevertheless held until independently reconciled.
        """
        for number, page in enumerate(pages):
            ident = f'{receipt_id}:{number}'
            self.record(page, ident)
            primary = physical_identity(page)
            for i, alias in enumerate(page.get('assignments', ())):
                alias_id = f'{ident}:alias:{i}'
                self.record(alias, alias_id)
                if primary != physical_identity(alias):
                    # Cross-document aliases corrupt the evidence inventory;
                    # cannot release either page on a malformed manifest.
                    self.unresolved.add(alias_id)

    def record_source(self, source, *, attested_identity=None):
        """Accept current and detached source rows, including inactive sources.

        Source payloads without a digest (old manual classifications) require an
        externally attested historical page binding, not today's digest guessed
        from the same reference. A stale digest is never rewritten to today's.
        """
        origin, kind = source.get('origin'), source.get('kind')
        if origin not in {'ai', 'manual', 'manual_integration'} and kind not in {'ai', 'review', 'manual'}:
            return
        sid = source.get('id')
        if not sid:
            raise ValueError('Review source has no identity')
        payload = source.get('payload') or {}
        if not isinstance(payload, dict):
            raise ValueError('Decode review source payload before indexing')
        evidence_class = ('CANONICAL_REVIEW_SOURCE' if source.get('active') == 1
                          else 'HISTORICAL_REVIEW_SOURCE' if source.get('active') == 0
                          else 'UNCLASSIFIED_REVIEW_EVIDENCE')
        pages = payload.get('pages')
        base = {'lot': source.get('lot'), 'page_ref': source.get('ref')}
        if isinstance(pages, list) and pages:
            for i, page in enumerate(pages):
                # Preserve the source's canonical ref as well as payload aliases.
                self.record({**base, **page}, f'{sid}:{i}', evidence_class=evidence_class)
                if canonical_identity(base):
                    self.canonical[canonical_identity(base)].add(f'{sid}:{i}')
            return
        # Manual payloads may carry a direct historical identity or an explicit
        # evidence binding. Never fabricate one from an active projection flag.
        evidence = payload.get('evidence')
        identity = {**base, **(evidence if isinstance(evidence, dict) else {}), **payload}
        if not physical_identity(identity) and attested_identity is not None:
            identity = {**identity, **attested_identity}
        self.record(identity, sid, evidence_class=evidence_class)

    def admit(self, assignments, *, operation):
        """Strict operational boundary. No operation can override prior review.

        The caller must revalidate the sealed inventory and revision under the
        appropriate mutation/send lease before executing eligible assignments.
        Existing accepted observations are preserved, not re-admitted here.
        """
        if operation not in OPERATIONAL_ACTIONS:
            raise ValueError('Unknown operational admission action')
        if not self.complete or self.unresolved:
            raise ValueError('Historical review inventory not fully attested; operation blocked')
        return dict(self._classify(assignments), operation=operation)

    def require_admitted(self, assignments, *, operation):
        """All-or-none recheck for a prepared transaction or outbound packet."""
        result = self.admit(assignments, operation=operation)
        if result['blocked']:
            raise ValueError('Prepared operation contains protected or unattested pages; rebuild selection')
        return result

    def exclude(self, assignments):
        """Compatibility entry point for new review campaign selection."""
        return self.admit(assignments, operation='new_review')

    def diagnostic_census(self, assignments):
        """Retain every diagnostic page, including covered/reviewed symptoms.

        This envelope is read-only and cannot serve as an operational queue.
        Do not use presence of a diagnostic symptom as admission authority.
        """
        result = self._classify(assignments)
        rows = [dict(assignment=x['assignment'], review_status=x['reason'],
                     receipts=x['receipts'], operational_action='HOLD') for x in result['blocked']]
        rows.extend(dict(assignment=row, review_status=('NO_PRIOR_REVIEW' if result['inventory_complete']
                         else 'HISTORY_NOT_ATTESTED'), receipts=[], operational_action='HOLD')
                    for row in result['assignments'])
        return dict(publication='DIAGNOSTIC_ONLY', rows=rows,
                    counts=dict(Counter(row['review_status'] for row in rows)),
                    inventory_complete=result['inventory_complete'],
                    unresolved_receipts=result['unresolved_receipts'])

    def diagnose(self, assignments):
        result = self._classify(assignments)
        return {'counts': result['counts'], 'provisionally_eligible': len(result['assignments']),
                'inventory_complete': result['inventory_complete'],
                'unresolved_receipts': result['unresolved_receipts']}

    def _classify(self, assignments):
        kept, blocked = [], []
        for row in assignments:
            canonical = canonical_identity(row)
            physical = physical_identity(row)
            if not canonical or not physical:
                reason = 'UNVERIFIED_IDENTITY'
                receipts = set()
            else:
                receipts = self.canonical.get(canonical, set()) | self.physical.get(physical, set())
                if receipts:
                    reason = 'PRIOR_REVIEW'
                else:
                    reason = None
            if reason:
                blocked.append({'assignment': row, 'reason': reason, 'receipts': sorted(receipts)})
            else:
                kept.append(row)
        return {'assignments': kept, 'blocked': blocked,
                'counts': dict(Counter(x['reason'] for x in blocked)),
                'inventory_complete': self.complete and not self.unresolved,
                'unresolved_receipts': len(self.unresolved)}
