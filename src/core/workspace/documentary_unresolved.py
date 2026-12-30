"""Only withdraw coverage for approved, bound evidence. Never select a clock."""
import re
from core.pipeline.fingerprints import fingerprint

def _box(b):
    return (isinstance(b,list) and len(b)==4 and all(type(v) in (float,int) for v in b)
            and 0<=b[0]<b[2]<=1 and 0<=b[1]<b[3]<=1)

def _same_position(a,b):
    return (_box(a) and _box(b) and all(
        min(a[i+2],b[i+2])-max(a[i],b[i])>=0.6*max(a[i+2]-a[i],b[i+2]-b[i]) for i in (0,1)))

def _conflict(page,ready,proof):
    ids=proof.get('ids')
    if not isinstance(ids,list) or len(ids)!=2 or not all(isinstance(i,str) and i in ready for i in ids):
        return False
    first,second=(ready[i] for i in ids)
    if (first[0]!=second[0] or first[2]!='U' or second[2]!='U' or first[1]==second[1]
            or [list(first),list(second)]!=proof.get('observed')
            or sum(v[0]==first[0] and v[2]=='U' for v in ready.values())!=2):
        return False
    entities={e['id']:e for e in page['entities']}
    a,b=(entities[i] for i in ids)
    if (a['provenance']['origin']!='parser' or b['provenance']['origin']!='ai_integration'
            or a.get('attribute_provenance') or a.get('excluded') or b.get('excluded')):
        return False
    obs=(page.get('ai_review') or {}).get('observations',[])
    periods=[o.get('value') for o in obs if o.get('type')=='period']
    matches=[o for o in obs if o.get('type')=='event' and o.get('day')==int(first[0][-2:])
             and o.get('direction')=='U']
    if (periods!=[first[0][:7]] or len(matches)!=1 or matches[0].get('time')!=second[1]
            or matches[0].get('date') not in (None,first[0]) or proof.get('printed_count')!=1):
        return False
    boxes=a['anchor'].get('boxes',[])
    return (proof.get('parser_boxes')==boxes and proof.get('ai_box')==matches[0].get('bbox')
            and any(_same_position(box,matches[0].get('bbox')) for box in boxes))

def _fragment(page,ready,proof):
    row=page['integration_context'].get('row_dates',{}).get(proof.get('line_id'),{})
    date=proof.get('date')
    if (not isinstance(date,str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}',date)
            or row.get('date')!=date or fingerprint(row)!=proof.get('row_sha')
            or not ready or any(v[0][:7]!=date[:7] for v in ready.values())):
        return False
    parts=proof.get('parts')
    if not isinstance(parts,list) or len(parts) not in (1,2):
        return False
    for i,part in enumerate(parts):
        if (not isinstance(part,dict) or part.get('column')!=['Usc-1','Ent-2'][i]
                or not _box(part.get('box')) or not isinstance(part.get('text'),str)
                or not re.fullmatch('[0-5][0-9]A?',part['text'])):
            return False
    return len(parts)==1 or parts[0]['box'][2]<parts[1]['box'][0]

def unresolved_reason(receipt,page,ready):
    issue=receipt.get('issue')
    if not isinstance(issue,dict):
        return None
    proof=issue.get('proof')
    if (not isinstance(proof,dict) or proof.get('pdf')!=receipt['source_digest']
            or proof.get('page')!=receipt['page_no'] or proof.get('reason')!=issue.get('reason')
            or not isinstance(proof.get('crop_sha'),str) or not re.fullmatch('[0-9a-f]{64}',proof['crop_sha'])
            or fingerprint(proof)!=issue.get('evidence_sha256')):
        return None
    reason=issue.get('reason')
    if reason=='single_printed_exit_conflict' and _conflict(page,ready,proof):
        return reason
    if reason=='incomplete_printed_clock' and isinstance(proof.get('line_id'),str) and _fragment(page,ready,proof):
        return reason
    return None
