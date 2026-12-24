"""Bounded ephemeral search scopes; imported page identities are never executed SQL."""
from collections import OrderedDict
from threading import RLock
from time import monotonic
from uuid import uuid4

FIELDS=('lot','page_ref','layout_revision','source_digest','parser_fingerprint')
MAX_REFS=50000; MAX_SESSIONS=8; TTL=3600


class SearchCollections:
    def __init__(self):self._sessions=OrderedDict();self._lock=RLock()

    def _prune(self):
        now=monotonic()
        for key in list(self._sessions):
            if now-self._sessions[key]['touched']>TTL:del self._sessions[key]

    def start(self,payload,allowed_lots):
        total=payload.get('total');revision=payload.get('workspace_revision');block=payload.get('block');title=payload.get('title')
        if type(total) is not int or not 1<=total<=MAX_REFS or type(revision) is not int or revision<0 or not isinstance(title,str) or not 1<=len(title)<=300 or not allowed_lots:
            raise ValueError('Invalid search scope')
        with self._lock:
            self._prune()
            while len(self._sessions)>=MAX_SESSIONS or sum(s['total'] for s in self._sessions.values())+total>100000:self._sessions.popitem(last=False)
            ident=uuid4().hex;self._sessions[ident]=dict(block=block,title=title,source_revision=revision,total=total,allowed_lots=set(allowed_lots),rows={},ready=False,touched=monotonic())
            return dict(id=ident,total=total)

    def _get(self,ident):
        self._prune();item=self._sessions.get(ident)
        if item is None:raise ValueError('Search collection expired; reimport JSON')
        item['touched']=monotonic();self._sessions.move_to_end(ident);return item

    def append(self,ident,rows):
        if not isinstance(rows,list) or not 1<=len(rows)<=500:raise ValueError('Invalid imported batch')
        with self._lock:
            item=self._get(ident)
            if item['ready']:raise ValueError('Search scope already sealed')
            pending={}
            for row in rows:
                if not isinstance(row,dict) or not all(isinstance(row.get(k),str) and 1<=len(row[k])<=1024 for k in FIELDS) or row['lot'] not in item['allowed_lots']:
                    raise ValueError('Invalid search page identity')
                values=tuple(row[k] for k in FIELDS);key=values[:2]
                previous=pending.get(key,item['rows'].get(key))
                if previous is not None and previous!=values:raise ValueError('Conflicting imported identity')
                pending[key]=values
            if len(set(item['rows'])|set(pending))>item['total']:raise ValueError('Search scope exceeds declared size')
            item['rows'].update(pending)
            return dict(id=ident,received=len(item['rows']))

    def finish(self,ident):
        with self._lock:
            item=self._get(ident)
            if len(item['rows'])!=item['total']:raise ValueError('Search import incomplete')
            item['ready']=True
            return dict(id=ident,total=item['total'],block=item['block'])

    def read(self,ident,block):
        with self._lock:
            item=self._get(ident)
            if not item['ready'] or item['block']!=block:raise ValueError('Search collection scope mismatch')
            return dict(id=ident,title=item['title'],source_revision=item['source_revision'],rows=tuple(item['rows'].values()),verified=item.get('verified'))

    def cache_verified(self,ident,revision,valid,stale,missing):
        with self._lock:
            item=self._get(ident);item['verified']=dict(revision=revision,valid=tuple(valid),stale=stale,missing=missing)


def verify_search(db,scope,revision):
    cached=scope.get('verified')
    if cached and cached['revision']==revision:return cached
    db.execute('CREATE TEMP TABLE imported_identity(lot,page_ref,layout_revision,source_digest,parser_fingerprint,PRIMARY KEY(lot,page_ref))')
    db.executemany('INSERT INTO imported_identity VALUES(?,?,?,?,?)',scope['rows'])
    valid=[];stale=missing=0
    rows=db.execute("""SELECT m.lot,m.page_ref,p.ref AS found,
        m.layout_revision=json_extract(p.payload,'$.geometry.layout_revision') AND
        m.source_digest=coalesce(nullif(json_extract(p.payload,'$.page_record.source_digest'),''),nullif(json_extract(p.payload,'$.source_digest'),''),json_extract(d.payload,'$.source_digest')) AND
        m.parser_fingerprint=json_extract(l.manifest,'$.parser.parser_fingerprint') AND coalesce(json_extract(p.payload,'$.page_record.source_mismatch'),0)=0 AS valid
        FROM imported_identity m LEFT JOIN pages p ON p.lot=m.lot AND p.ref=m.page_ref
        LEFT JOIN documents d ON d.lot=p.lot AND d.id=p.doc LEFT JOIN lots l ON l.id=p.lot""")
    for lot,ref,found,match in rows:
        if found is None:missing+=1
        elif match:valid.append((lot,ref))
        else:stale+=1
    return dict(revision=revision,valid=tuple(valid),stale=stale,missing=missing)
