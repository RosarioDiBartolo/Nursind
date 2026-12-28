"""Resolve diagnostic event IDs to exact existing Explorer page routes."""
from pathlib import PurePosixPath


def with_page_links(db,lot,expectations,proposal_events=None):
    refs=sorted({ref for group in expectations.get('pairing',[]) for ref in group['refs']})
    if not refs:
        return expectations
    marks=','.join('?' for _ in refs)
    pages={row[0]:dict(lot=lot,ref=row[0],doc=PurePosixPath(row[1].replace('\\','/')).name,page=row[2])
           for row in db.execute(f'select ref,doc,number from pages where lot=? and ref in ({marks})',(lot,*refs))}
    events={row[0]:row[1] for row in db.execute(f'select entity_id,ref from ready_projection where lot=? and ref in ({marks})',(lot,*refs))}
    events.update({key:ref for key,ref in (proposal_events or {}).items() if ref in pages})
    def links(ids):
        return [pages[ref] for ref in sorted({events[key] for key in ids if events.get(key) in pages})]
    groups=[]
    for group in expectations.get('pairing',[]):
        groups.append(dict(group,events=[dict(e,page_links=links(e['ids'])) for e in group['events']],
                           pairs=[dict(p,entry_pages=links(p['entry_ids']),exit_pages=links(p['exit_ids'])) for p in group['pairs']]))
    return dict(expectations,pairing=groups)
