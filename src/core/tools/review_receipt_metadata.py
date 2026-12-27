"""Bounded metadata-only batch receipt classifier; does not read review/PDF bodies."""
from collections import Counter
from contextlib import closing
from pathlib import Path
import sqlite3

from core.pipeline.fingerprints import fingerprint
from core.tools.review_history_inventory import _read, _manifest_page
from core.tools.review_campaign_exclusion import physical_identity


def _queue_state(folder, batch_id):
    path = folder.parent.parent / 'queue.sqlite'
    if not path.is_file():
        return None
    # Exact PK lookup; no queue scan, no browser action, no writes.
    with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro', uri=True, timeout=1)) as db:
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA query_only=ON')
        row=db.execute('SELECT state,chat_url IS NOT NULL AS has_chat,submitted_at IS NOT NULL AS submitted,attempts,retry_count FROM batches WHERE batch_id=?',(batch_id,)).fetchone()
        return dict(row) if row else None


def classify_batch(folder):
    """Classify a generated package using only bounded manifest/receipt metadata.

    No response payload or PDF/ZIP bytes are read. A generated-only directory
    is not affirmative visual review. Absence of dispatch records does not
    prove that a manually sent package was unsent. Unknown dispatch is a
    conservative exact-page HOLD, not a fully adjudicated review result.
    """
    folder=Path(folder)
    meta,meta_sha=_read(folder/'batch.json',max_bytes=1_000_000)
    manifest,manifest_sha=_read(folder/'manifest.json',max_bytes=4_000_000)
    pages=manifest['pages']
    identity=fingerprint([str(manifest['run']),meta['lot'],folder.name,
                          [(p['page_ref'],p['revision']) for p in pages]])
    if (identity!=meta['batch_id'] or meta['name']!=folder.name or meta['pages']!=len(pages)
            or len({(p['page_ref'],p['revision']) for p in pages})!=len(pages)):
        raise ValueError('batch_manifest_identity_mismatch')
    rows=[_manifest_page(p) for p in pages]
    response=meta.get('response',meta.get('csv'))
    if not response or Path(response).name!=response:
        raise ValueError('batch_response_path_invalid')
    response_present=(folder/response).is_file()
    attempts=[]
    # Any attempt means a response was processed. Do not compare/dump receipt
    # bodies or assume the row list is a completed page review.
    for path in sorted(folder.glob('attempts/*/attempt.json'))[:16]:
        value,_=_read(path,max_bytes=1_000_000)
        if value.get('batch_id')!=identity:
            raise ValueError('batch_attempt_identity_mismatch')
        attempts.append(value)
    queue=_queue_state(folder,identity)
    if attempts:
        status='RESPONSE_ATTEMPT_METADATA'
    elif response_present:
        status='RESPONSE_FILE_UNATTESTED'
    elif queue and (queue['has_chat'] or queue['submitted']):
        status='KNOWN_DISPATCH'
    elif queue and (queue['state'] not in {'PENDING'} or queue['attempts'] or queue['retry_count']):
        status='UNKNOWN_DISPATCH'
    elif queue:
        status='PREPARED_QUEUE_NO_AUTOMATED_ATTEMPT'
    else:
        status='PREPARED_NO_DISPATCH_EVIDENCE'
    # Explicit fulfilled pairs only. Legacy accepted proposal counts are not
    # reviewed-page counts. Unattributed response/dispatch still blocks the
    # exact package identities conservatively until reviewed-page proof exists.
    fulfilled={tuple(pair) for a in attempts for pair in a.get('result',{}).get('fulfilled',[])
               if isinstance(pair,(list,tuple)) and len(pair)==2 and not a.get('result',{}).get('blocked')}
    reviewed=[]; hold=[]; unresolved=0
    for p in rows:
        phys=physical_identity(p)
        if phys is None:
            unresolved+=1
        item={k:p.get(k) for k in ('lot','page_ref','source_digest','original_page','page_no','revision') if p.get(k) is not None}
        if (p['page_ref'],p['revision']) in fulfilled:
            reviewed.append(item)
        elif status in {'RESPONSE_ATTEMPT_METADATA','RESPONSE_FILE_UNATTESTED','KNOWN_DISPATCH','UNKNOWN_DISPATCH'}:
            hold.append(item)
    return dict(batch_id=identity, status=status, pages=len(rows), metadata_sha256=meta_sha,
                manifest_sha256=manifest_sha, fulfilled=reviewed, hold=hold,
                unresolved_physical=unresolved, attempts_metadata=len(attempts),
                complete=False, publication='DIAGNOSTIC_ONLY')


def batch_slice(plan, *, checkpoint=None, max_batches=8):
    """Resume deterministic bounded receipt classification by plan digest.

    Do not merge this diagnostic into a release catalog: generated/unknown and
    page-level receipt binding require a separate historical attestation pass.
    """
    if not 1<=max_batches<=64:
        raise ValueError('invalid_batch_metadata_limit')
    plan_id=fingerprint(plan)
    entries=sorted({x['path'] for x in plan['pending_sources'] if x['channel']=='distributed_review'})
    if checkpoint:
        if checkpoint['plan_sha']!=plan_id:
            raise ValueError('batch_receipt_plan_changed')
        cursor=checkpoint['cursor']; results=dict(checkpoint['results']); failures=dict(checkpoint['failures'])
    else:
        cursor=0;results={};failures={}
    for path in entries[cursor:cursor+max_batches]:
        try:
            value=classify_batch(path)
            if value['batch_id'] not in results:
                results[value['batch_id']]=value
            elif results[value['batch_id']]['manifest_sha256']!=value['manifest_sha256']:
                failures[path]='duplicate_batch_id_conflicting_manifest'
        except (ValueError, KeyError, TypeError, OSError, sqlite3.Error) as exc:
            failures[path]=type(exc).__name__
        cursor+=1
    reviewed={physical_identity(x) for v in results.values() for x in v['fulfilled']};reviewed.discard(None)
    hold={physical_identity(x) for v in results.values() for x in v['hold']};hold.discard(None)
    hold-=reviewed
    counts=Counter(x['status'] for x in results.values())
    return dict(plan_sha=plan_id,cursor=cursor,total=len(entries),results=results,failures=failures,
                counts=dict(counts),unique_fulfilled_metadata_physical=len(reviewed),unique_dispatch_hold_physical=len(hold),
                remaining_unclassified=len(entries)-cursor,publication='DIAGNOSTIC_ONLY',inventory_complete=False)



def main(argv=None):
    """Bounded local metadata checkpoint CLI, never sends batches."""
    import argparse
    import json
    import logging
    from hashlib import sha256
    from core.drive.fs_utils import atomic_output
    from core.drive.logging_utils import setup_logging
    from core.pipeline.progress import progress_operation

    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--receipt-plan',type=Path,required=True)
    parser.add_argument('--receipt-plan-sha256',required=True)
    parser.add_argument('--out',type=Path,required=True)
    parser.add_argument('--resume',action='store_true')
    parser.add_argument('--seed-checkpoint',type=Path)
    parser.add_argument('--max-batches',type=int,default=8)
    parser.add_argument('--checkpoint-every',type=int,default=1,
                        help='Bound uncommitted reads; 1 preserves per-batch checkpoints, N>1 uses slices of at most N-1')
    parser.add_argument('--json',action='store_true')
    parser.add_argument('--verbose',action='store_true')
    args=parser.parse_args(argv)
    if (not 1<=args.max_batches<=64 or not 1<=args.checkpoint_every<=64
            or (args.resume and args.seed_checkpoint)):
        parser.error('Invalid metadata scan scope')
    raw=args.receipt_plan.read_bytes()
    if sha256(raw).hexdigest()!=args.receipt_plan_sha256:
        parser.error('Receipt plan SHA mismatch')
    plan=json.loads(raw.decode('utf-8-sig'))
    if args.resume:
        checkpoint=json.loads(args.out.read_text(encoding='utf-8'))
    else:
        if args.out.exists():parser.error('Checkpoint exists: use --resume or new output')
        checkpoint=json.loads(args.seed_checkpoint.read_text(encoding='utf-8')) if args.seed_checkpoint else None
    setup_logging(args.verbose);logger=logging.getLogger(__name__)
    with progress_operation('Review batch metadata | diagnostic only',total=args.max_batches) as progress:
        result=checkpoint
        processed=0
        # Keep a strict replay bound even if interruption occurs during the
        # atomic write itself. With N>1, at most N-1 read-only batches can be
        # uncommitted; 1 preserves the original one-batch behavior.
        slice_limit=max(1,args.checkpoint_every-1)
        while processed<args.max_batches:
            if result and result['remaining_unclassified']==0:break
            before=result['cursor'] if result else 0
            size=min(slice_limit,args.max_batches-processed)
            progress.set_activity(f'read up to {size} manifest/attempt metadata, no payload')
            result=batch_slice(plan,checkpoint=result,max_batches=size)
            actual=result['cursor']-before
            with atomic_output(args.out,mode='w',encoding='utf-8') as stream:
                json.dump(result,stream,ensure_ascii=False,indent=2)
            processed+=actual
            progress.advance(actual)
            if not actual:break
        if result is None:
            parser.error('No result')
        progress.finish(details=f'processed={result["cursor"]} | total={result["total"]} | failures={len(result["failures"])} | remaining={result["remaining_unclassified"]} | output={args.out}')
    summary={k:v for k,v in result.items() if k not in ('results','failures')}
    summary['failures']=len(result['failures'])
    if args.json:print(json.dumps(summary))
    else:print(f'Batch metadata | processed={summary["cursor"]}/{summary["total"]} | remaining={summary["remaining_unclassified"]} | release=BLOCKED | {args.out}')
    return 0


if __name__=='__main__':
    raise SystemExit(main())
