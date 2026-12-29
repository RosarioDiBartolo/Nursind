"""Read-only bounded reviewed-page history adapter (outside producer fingerprints).

Physical history is monotonic. No current-ref/filename substitution for detached
sources. The adapter does not authorize or modify any operational page.
"""
from collections import Counter
from contextlib import closing
from dataclasses import dataclass, field
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import zlib

from core.pipeline.fingerprints import fingerprint
from core.tools.review_campaign_exclusion import ReviewHistory, physical_identity

TABLES = ('sources', 'detached_sources')
CATALOG_CHANNELS = frozenset({'distributed_review', 'api_review', 'legacy_manual_review',
                              'diagnostic_exposures', 'unknown_dispatch'})
MAX_CHUNK = 64


def _sha(data):
    return sha256(data).hexdigest()


def _read(path, max_bytes=16_000_000):
    if path.stat().st_size > max_bytes:
        raise ValueError('artifact_size_budget')
    raw = path.read_bytes()
    return json.loads(raw.decode('utf-8-sig')), _sha(raw)


def _safe_under(root, relative):
    root = Path(root).resolve()
    path = (root / relative).resolve()
    if not path.is_relative_to(root):
        raise ValueError('artifact_outside_scope')
    return path


def _source_id(source):
    return fingerprint([source['lot'], source['ref'], source['kind'], source['payload']])


def historical_binding(runs, detached):
    """Verify historical detached identity against the sealed original generation.

    Return only identity/provenance, never a reconstructed source. Current page
    metadata is not consulted. The receipt and document bytes must both exist.
    """
    source = json.loads(detached['payload']) if isinstance(detached['payload'], str) else detached['payload']
    generation = detached['generation']
    if (source['id'] != detached['id'] or _source_id(source) != source['id']
            or source['lot'] != detached['lot']):
        raise ValueError('historical_source_id_mismatch')
    if len(generation) != 64 or any(c not in '0123456789abcdef' for c in generation):
        raise ValueError('historical_generation_id_invalid')
    ref = source['ref']
    doc, sep, index = ref.rpartition('#p')
    if not sep or not index.isdigit() or int(index) < 1:
        raise ValueError('historical_page_ref_invalid')
    original_page = int(index)
    root = _safe_under(runs, Path(source['lot']) / 'parsed' / 'generations' / generation)
    receipt, receipt_sha = _read(root / '.complete.json')
    if receipt.get('generation') != generation or not isinstance(receipt.get('files'), dict):
        raise ValueError('historical_generation_receipt_mismatch')
    rel = 'docs/' + fingerprint(doc) + '.json'
    # Large multipage Parsed files have a sealed byte digest. Never spend the
    # larger decoding budget on an unverified document or a generic receipt.
    path = _safe_under(root, rel)
    if path.stat().st_size > 96_000_000:
        raise ValueError('artifact_size_budget')
    with path.open('rb') as stream:
        raw = stream.read(96_000_001)
    if len(raw) > 96_000_000:
        raise ValueError('artifact_size_budget')
    document_sha = _sha(raw)
    if receipt['files'].get(rel) != document_sha:
        raise ValueError('historical_document_seal_mismatch')
    old = json.loads(raw)
    if old.get('document_id') != doc:
        raise ValueError('historical_document_seal_mismatch')
    pages = [p for p in old.get('pages', []) if p.get('page_ref') == ref]
    if len(pages) != 1:
        raise ValueError('historical_page_not_unique')
    record = pages[0].get('page_record', {})
    if record.get('source_mismatch') or record.get('page_no') != original_page:
        # Legacy page_no may be a decimal string, but never silently guess.
        if record.get('source_mismatch') or str(record.get('page_no')) != str(original_page):
            raise ValueError('historical_page_source_mismatch')
    identity = {'source_digest': record.get('source_digest'), 'original_page': original_page,
                'lot': source['lot'], 'page_ref': ref}
    if physical_identity(identity) is None:
        raise ValueError('historical_physical_identity_missing')
    return identity, {'binding': 'IMMUTABLE_PARSED_GENERATION', 'generation': generation,
                      'receipt_sha256': receipt_sha, 'document_sha256': document_sha,
                      'source_id': source['id'], 'source_payload_sha256': fingerprint(source['payload'])}


def _connect(workspace):
    db = sqlite3.connect(Path(workspace).resolve().as_uri() + '?mode=ro', uri=True, timeout=1)
    db.row_factory = sqlite3.Row
    db.execute('PRAGMA query_only=ON')
    return db


def _revision(db):
    row = db.execute("SELECT value FROM metadata WHERE key='revision'").fetchone()
    if row is None:
        raise ValueError('workspace_revision_missing')
    return int(row[0])


def workspace_chunk(workspace, table, *, cursor=0, limit=MAX_CHUNK, expected=None):
    """Short transaction and keyset cursor; copy only one bounded source slice."""
    if table not in TABLES or not 1 <= limit <= MAX_CHUNK or cursor < 0:
        raise ValueError('invalid_history_chunk')
    with closing(_connect(workspace)) as db:
        db.execute('BEGIN')
        revision = _revision(db)
        if expected is not None and revision != expected:
            raise ValueError('workspace_revision_changed_restart_history')
        rows = [dict(row) for row in db.execute(
            f'SELECT rowid AS history_cursor,* FROM {table} WHERE rowid>? ORDER BY rowid LIMIT ?',
            (cursor, limit))]
        # Only source-row/receipt bytes needed later; historical files are read
        # outside this transaction to avoid blocking any writer.
        db.commit()
    return revision, rows, (rows[-1]['history_cursor'] if rows else cursor), len(rows) < limit


def current_classification_binding(workspace, source, expected):
    """Prove current-bound manual classification by recomputing its evidence hash.

    Classification evidence_identity includes the exact source digest + Parsed
    revision + entities + gaps. An equal hash is direct physical binding, not
    merely a current ref/filename. Other digestless legacy sources remain HOLD.
    """
    from core.semantic.page_classification import SCHEMA, evidence_identity

    if source['payload'].get('schema') != SCHEMA:
        raise ValueError('current_source_evidence_not_supported')
    with closing(_connect(workspace)) as db:
        db.execute('BEGIN')
        if _revision(db) != expected:
            raise ValueError('workspace_revision_changed_restart_history')
        sql = 'SELECT payload FROM detail_projection WHERE lot=? AND ref=?'
        row = db.execute(sql, (source['lot'], source['ref'])).fetchone()
        if row is None:
            raise ValueError('current_source_projection_missing')
        blob = bytes(row[0])
        db.commit()
    if len(blob) > 16_000_000:
        raise ValueError('current_projection_size_budget')
    page = json.loads(zlib.decompress(blob))['page']
    record = page['page_record']
    context = page['integration_context']
    if (page['page_ref'] != source['ref'] or record.get('source_mismatch')
            or record.get('source_digest') != context['page'].get('source_digest')
            or evidence_identity(page) != source['payload'].get('evidence')):
        raise ValueError('current_classification_evidence_mismatch')
    identity = {'source_digest': record.get('source_digest'), 'original_page': int(record['page_no']),
                'lot': source['lot'], 'page_ref': source['ref']}
    if physical_identity(identity) is None:
        raise ValueError('current_classification_physical_identity_missing')
    return identity, {'binding': 'EXACT_CLASSIFICATION_EVIDENCE_HASH', 'workspace_revision': expected,
                      'projection_sha256': _sha(blob), 'source_id': source['id'],
                      'source_payload_sha256': fingerprint(source['payload']),
                      'evidence_sha256': source['payload']['evidence']}

def _manifest_page(record):
    ref = record.get('page_ref', record.get('ref'))
    lot = record.get('lot')
    # A canonical namespace can be decoded from the full stable reference; this
    # is not an identity/digest inferred from a PDF filename.
    if not lot and isinstance(ref, str) and ref.startswith('runs/') and '/documents/docs/' in ref:
        lot = ref.removeprefix('runs/').partition('/documents/docs/')[0]
    item = {**record, 'lot': lot, 'page_ref': ref}
    # Historical sealed M5 gold uses a decimal-string page_no. Normalize only
    # the explicit integral field after artifact checksum verification; never
    # derive the page from row order or a PDF filename.
    number = item.get('original_page', item.get('page_no'))
    if isinstance(number, str) and number.isascii() and number.isdigit() and int(number) > 0:
        item['original_page'] = int(number)
    return item


@dataclass
class ReviewInventory:
    revision: int | None = None
    history: ReviewHistory = field(default_factory=ReviewHistory)
    cursor: dict = field(default_factory=lambda: dict.fromkeys(TABLES, 0))
    finished: set = field(default_factory=set)
    counts: Counter = field(default_factory=Counter)
    provenance: dict = field(default_factory=dict)
    unresolved: dict = field(default_factory=dict)
    verified_artifacts: set = field(default_factory=set)

    def scan_chunk(self, workspace, runs, table, *, limit=MAX_CHUNK):
        if table in self.finished:
            return self.summary()
        revision, rows, cursor, finished = workspace_chunk(
            workspace, table, cursor=self.cursor[table], limit=limit, expected=self.revision)
        self.revision = revision
        for row in rows:
            self._source(workspace, runs, table, row)
        self.cursor[table] = cursor
        if finished:
            self.finished.add(table)
        return self.summary()

    def _source(self, workspace, runs, table, row):
        detached = table == 'detached_sources'
        source = json.loads(row['payload']) if detached else {**row, 'payload': json.loads(row['payload'])}
        key = f'{table}:{row["id"]}' + (f':{row["generation"]}' if detached else '')
        self.counts[table] += 1
        binding = None
        proof = {'binding': 'SOURCE_PAYLOAD', 'source_id': source.get('id'),
                 'source_payload_sha256': fingerprint(source.get('payload'))}
        # Preserve source ID independent from receipt occurrence; detached
        # histories may have the same ID in multiple historical generations.
        source_id = source.get('id')
        if not source_id or _source_id(source) != source_id:
            self.history.record({'lot': source.get('lot'), 'ref': source.get('ref')}, key,
                                evidence_class='UNCLASSIFIED_REVIEW_EVIDENCE')
            self.unresolved[key] = 'source_id_mismatch'
            return
        payload = source['payload']
        evidence = payload.get('evidence')
        direct = {**source, **(evidence if isinstance(evidence, dict) else {}), **payload}
        has_binding = bool(physical_identity(direct) or (payload.get('pages') and all(
            physical_identity({**source, **page}) for page in payload['pages'])))
        if detached and not has_binding:
            try:
                binding, proof = historical_binding(runs, row)
                self.counts['historical_bindings_verified'] += 1
            except (ValueError, KeyError, TypeError, OSError) as exc:
                self.unresolved[key] = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
        if not detached and not has_binding and payload.get('schema') == 'nursind.page-classification.v1':
            try:
                binding, proof = current_classification_binding(workspace, source, self.revision)
                self.counts['current_classification_bindings_verified'] += 1
            except (ValueError, KeyError, TypeError, OSError, sqlite3.Error) as exc:
                if str(exc) == 'workspace_revision_changed_restart_history':
                    raise
                self.unresolved[key] = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
        # Other current manual payloads without a digest require independently
        # attested binding. Do not copy current page SHA based only on its ref.
        if not has_binding and binding is None:
            self.unresolved.setdefault(key, 'historical_or_current_binding_missing')
        # The underlying guard deliberately keeps unknown provenance protected.
        if (source.get('origin') not in {'ai', 'manual', 'manual_integration'}
                and source.get('kind') not in {'ai', 'review', 'manual'}):
            self.history.record({**direct, **(binding or {})}, key,
                                evidence_class='UNCLASSIFIED_REVIEW_EVIDENCE')
        else:
            self.history.record_source({**source, 'id': key, 'active': 0 if detached else source.get('active')},
                                       attested_identity=binding)
        self.provenance[key] = proof

    def ingest_exposure(self, path, expected_sha, *, receipt_id):
        """Read only a caller-selected, verified exposure/response artifact."""
        raw, digest = _read(Path(path))
        if expected_sha != digest:
            raise ValueError('exposure_artifact_digest_mismatch')
        if digest in self.verified_artifacts:
            return
        rows = raw.get('records', raw.get('pages'))
        if not isinstance(rows, list):
            raise ValueError('exposure_artifact_schema_unknown')
        for number, row in enumerate(rows):
            item = _manifest_page(row)
            item['assignments'] = [_manifest_page(x) for x in row.get('assignments', [])]
            self.history.record_manifest([item], f'{receipt_id}:{digest}:{number}')
        self.verified_artifacts.add(digest)
        self.counts['exposures'] += len(rows)
        self.provenance[f'exposure:{receipt_id}'] = {'artifact_sha256': digest, 'records': len(rows)}

    def seal(self, workspace, *, attested_catalog, catalog_sha):
        """Only a separate fully attested catalog can certify external history.

        This adapter cannot infer whether unlisted receipts exist. The supplied
        catalog must explicitly certify all channels and bind exact artifacts,
        after independently verifying the scope, not be synthesized from a
        bounded probe. No catalog exists merely because SQLite was exhausted.
        """
        if fingerprint(attested_catalog) != catalog_sha or set(attested_catalog.get('channels', ())) != CATALOG_CHANNELS:
            raise ValueError('review_catalog_attestation_missing')
        if (attested_catalog.get('status') != 'ATTESTED_COMPLETE'
                or attested_catalog.get('workspace_revision') != self.revision
                or set(attested_catalog.get('artifact_sha256', ())) != self.verified_artifacts):
            raise ValueError('review_catalog_not_complete')
        with closing(_connect(workspace)) as db:
            if _revision(db) != self.revision:
                raise ValueError('workspace_revision_changed_restart_history')
        if set(TABLES) != self.finished or self.unresolved or self.history.unresolved:
            raise ValueError('review_inventory_not_complete')
        self.history.complete = True
        return self.history

    def checkpoint(self):
        """Return a portable bounded-work checkpoint; caller writes diagnostics only."""
        payload = {'revision': self.revision, 'cursor': self.cursor, 'finished': sorted(self.finished),
                   'counts': dict(self.counts), 'provenance': self.provenance,
                   'unresolved': self.unresolved, 'verified_artifacts': sorted(self.verified_artifacts),
                   'physical': [[list(key), sorted(value)] for key, value in self.history.physical.items()],
                   'canonical': [[list(key), sorted(value)] for key, value in self.history.canonical.items()],
                   'history_unresolved': sorted(self.history.unresolved),
                   'evidence_classes': {key: sorted(value) for key, value in self.history.evidence_classes.items()}}
        return {'payload': payload, 'sha256': fingerprint(payload)}

    @classmethod
    def resume(cls, checkpoint):
        payload = checkpoint['payload']
        if fingerprint(payload) != checkpoint['sha256']:
            raise ValueError('review_inventory_checkpoint_digest_mismatch')
        result = cls(revision=payload['revision'], cursor=dict(payload['cursor']),
                     finished=set(payload['finished']), counts=Counter(payload['counts']),
                     provenance=dict(payload['provenance']), unresolved=dict(payload['unresolved']),
                     verified_artifacts=set(payload['verified_artifacts']))
        result.history.physical.update({tuple(key): set(value) for key, value in payload['physical']})
        result.history.canonical.update({tuple(key): set(value) for key, value in payload['canonical']})
        result.history.unresolved.update(payload['history_unresolved'])
        result.history.evidence_classes.update({key: set(value) for key, value in payload['evidence_classes'].items()})
        # Never persist a reusable release token. Completion is reattested after
        # resume and the workspace revision is rechecked at the next read/seal.
        return result

    def summary(self):
        return {'workspace_revision': self.revision, 'cursor': dict(self.cursor),
                'finished_tables': sorted(self.finished), 'counts': dict(self.counts),
                'reviewed_physical_pages': len(self.history.physical),
                'reviewed_canonical_refs': len(self.history.canonical),
                'unresolved_reasons': dict(Counter(self.unresolved.values())),
                'unresolved_receipts': len(self.history.unresolved),
                'receipt_artifacts': len(self.verified_artifacts),
                'operational_eligible': 0 if not self.history.complete else None,
                'inventory_complete': self.history.complete}
