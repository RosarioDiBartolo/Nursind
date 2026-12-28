"""Exact census bindings and conservative current/alias review protection."""
from collections import defaultdict
from contextlib import closing
import gzip
import json
from pathlib import Path

from core.pipeline.fingerprints import fingerprint, file_digest
from core.workspace.global_parser_replay import ro
from core.workspace.page_state_storage import source_history, archive_history, history_context


def inventory(journal, census):
    with closing(ro(Path(journal))) as db:
        identity = json.loads(db.execute("select value from meta where key='identity'").fetchone()[0])
        audit = json.loads(db.execute("select value from meta where key='source_scope_audit'").fetchone()[0])
        if identity['census'] != file_digest(census) or audit['identity'] != identity:
            raise ValueError('weekday_source_census_binding_changed')
        rows = [dict(r) for r in db.execute('select * from source_scope order by lot,ref')]
        if len(rows) != db.execute('select count(*) from pages').fetchone()[0]:
            raise ValueError('weekday_source_scope_incomplete')
    return rows, identity


class Protection:
    def __init__(self, db):
        self.db, self.history, self.archive = db, {}, {}
        self.documents = defaultdict(list)
        for row in db.execute("select lot,id,json_extract(payload,'$.source_digest') sha from documents"):
            self.documents[row['sha']].append((row['lot'],row['id']))

    def assess(self, digest, number, lot, ref):
        aliases, reasons, source_ids = [], [], []
        for alias_lot, doc in self.documents[digest]:
            found = self.db.execute('select ref from pages where lot=? and doc=? and number=?',
                                    (alias_lot,doc,number)).fetchall()
            for record in found:
                alias_ref = record['ref']; aliases.append([alias_lot,alias_ref])
                if alias_lot not in self.history:
                    self.history[alias_lot] = source_history(self.db,alias_lot)
                    self.archive[alias_lot] = archive_history(self.db,alias_lot)
                raw = self.db.execute("select payload from explorer_projection where lot=? and ref=? and stage='effective'",
                                      (alias_lot,alias_ref)).fetchone()
                row = json.loads(raw[0]) if raw else {}
                if not row or row.get('source_sha256') != digest or row.get('page') != number:
                    reasons.append('current_physical_binding_unverified'); continue
                context = history_context(self.history[alias_lot], self.archive[alias_lot], row)
                if (context['history_protected'] or context['history_scope'] == 'reviewed'
                        or row.get('review_history_present') or row.get('diagnostic_only')):
                    reasons.append('ai_manual_review_protected')
                elif context['history_scope'] != 'scoped_nonintersection':
                    reasons.append('history_'+context['history_scope'])
                sources = list(self.db.execute('select id from sources where lot=? and ref=?',(alias_lot,alias_ref)))
                source_ids.extend(r[0] for r in sources)
                if sources:
                    reasons.append('existing_sources_preserved')
        if [lot,ref] not in aliases:
            reasons.append('current_source_page_unmapped')
        return dict(aliases=aliases, holds=sorted(set(reasons)), sources=sorted(source_ids),
                    disposition='HOLD' if reasons else 'PROPOSAL_ONLY_SCOPED_NONINTERSECTION',
                    operational_admission=False)


def medium_reading(archive, manifest, sha, number):
    path = Path(archive)/'pages'/sha/f'{number:05d}.json.gz'
    if not path.exists():
        return None
    receipt = json.loads(gzip.decompress(path.read_bytes()))
    value = dict(receipt); seal = value.pop('receipt_sha256')
    if (fingerprint(value) != seal or value['pdf_sha256'] != sha or value['physical_page'] != number
            or value['input_manifest_row_sha256'] != fingerprint(manifest[(sha,number)])
            or value['producer_sha256'] != fingerprint(value['producer'])):
        raise ValueError('weekday_medium_receipt_binding_invalid')
    layout, = value['layout']['pages']
    if layout['page_no'] != number:
        raise ValueError('weekday_medium_page_invalid')
    return layout, dict(receipt=seal, file_digest=file_digest(path))
