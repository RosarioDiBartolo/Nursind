"""Shadow independent expected-punch-region candidate generator.

No clock parsing needed to create suspicion. Never creates an event.
Input: frozen spatial layout, parser evidence, exact committed event anchors.
"""
from collections import defaultdict, Counter
import re, statistics
ABSENCE = re.compile(r'^(?:ferie|riposo|malattia|assenza|congedo|festivo|permesso|maternita|maternità|recupero|sciopero|rip|feri|mala|cop|fes|ass|cong\.?|fest\.?|agg\.?|gg:.*)$', re.I)
GRID = re.compile(r'^[|_.\-–—/\\]+$')
DIRECTIONS={'ent':'E','entrata':'E','ingresso':'E','usc':'U','uscita':'U'}
SOFT_HEADERS={'use':'U'} # OCR label variant, must have independently parsed same-direction peer.
CLOCK_CORE=re.compile(r'(?<!\d)([0-2]?\d)[:;.,]([0-5]\d)(?!\d)')
def bbox(w):
 try:
  r=[float(w[k]) for k in ('x0','y0','x1','y1')]
  return r if r[0]<r[2] and r[1]<r[3] else None
 except (KeyError,ValueError,TypeError):return None
def union(a):return [min(b[0]for b in a),min(b[1]for b in a),max(b[2]for b in a),max(b[3]for b in a)]
def center(b):return (b[0]+b[2])/2
def area(b):return max(0,b[2]-b[0])*max(0,b[3]-b[1])
def intersect(a,b):return area([max(a[0],b[0]),max(a[1],b[1]),min(a[2],b[2]),min(a[3],b[3])])
def same_line(a,b):
 return min(a[3],b[3])-max(a[1],b[1])>=.55*min(a[3]-a[1],b[3]-b[1])
def close(a,b):
 return same_line(a,b) and -.2*min(a[3]-a[1],b[3]-b[1])<=b[0]-a[2]<=.85*min(a[3]-a[1],b[3]-b[1])
def word_header(t):
 # ENTRATA, USCITA, Ent 1 etc; labels are not punches.
 return re.sub(r'[^a-z]','',t.lower())
def lane_columns(layout, evidence, rows, peers):
 candidates=[]
 # Canonical observed header locations preferred, but strict fallback independently recognizes raw header labels.
 cs=[dict(x=c['center'],direction=c['direction'],kind='observed_header',header_line=c.get('line_id'),header_box=c.get('bbox'))for c in evidence.get('columns',[])if c.get('geometry')=='observed' and c.get('direction') in ('E','U') and isinstance(c.get('center'),(float,int))]
 by_line=defaultdict(list)
 for c in cs:by_line[c['header_line']].append(c)
 # Keep strongest single printed header line; don't combine different tables.
 for choices in by_line.values():
  if len(choices)>=2 and len({c['direction']for c in choices})==2:candidates.append((2,len(choices),choices))
 words_by={w['word_index']:w for w in layout.get('words',[])}
 first_row=min((r['bbox'][1]for r in rows.values()if r.get('bbox')),default=1e9)
 for l in layout.get('lines',[]):
  if l.get('y1',1e9)>first_row+2:continue
  ws=sorted([words_by[i]for i in l.get('word_indices',[])if i in words_by and bbox(words_by[i])],key=lambda w:w['x0'])
  labels=[]
  for w in ws:
   s=word_header(w['text']);di=DIRECTIONS.get(s) or SOFT_HEADERS.get(s)
   if di:labels.append(dict(x=center(bbox(w)),direction=di,kind='raw_header' if s in DIRECTIONS else 'ocr_header_requires_peer',header_line=l['line_id'],header_box=bbox(w),label=w['text']))
  if len(labels)>=2 and len({c['direction']for c in labels})==2 and sum(c['kind']=='raw_header'for c in labels)>=2:
   candidates.append((1,len(labels),labels))
 if candidates:
  _,_,cols=max(candidates,key=lambda x:(x[0],x[1]));cols=sorted(cols,key=lambda c:c['x'])
  if any(b['x']-a['x']<4 for a,b in zip(cols,cols[1:])):return []
  for j,c in enumerate(cols):
   x=c['x'];left=(cols[j-1]['x']+x)/2 if j else x-(cols[1]['x']-x)/2
   right=(cols[j+1]['x']+x)/2 if j+1<len(cols) else x+(x-cols[j-1]['x'])/2
   # Only peers on other exact daily rows and with explicit direction corroborate.
   pp=[a for a in peers if a.get('direction')==c['direction'] and left<=center(a['bbox'])<=right]
   count=len({a['line_id']for a in pp})
   if c['kind']=='ocr_header_requires_peer' and not count:continue
   if count==0:
    # Header with zero occupancy is not enough for arbitrary non-empty token: allow only
    # a confirmed nearby row punch as supporting evidence at detection time.
    c['peer_required']=True
   c.update(left=left,right=right,peer_lines=sorted({a['line_id']for a in pp}),peer_width=statistics.median(a['bbox'][2]-a['bbox'][0]for a in pp) if pp else None,peer_height=statistics.median(a['bbox'][3]-a['bbox'][1]for a in pp) if pp else None,support='header_plus_peer' if count else 'header_only')
   yield c
  return
 # No header: estimate a narrow physical band using independently parsed explicit punches
 # on at least 3 distinct daily rows with consistent direction. Never alternate.
 explicit=[a for a in peers if a.get('source_origin')=='layout_explicit' and a.get('direction') in ('E','U')]
 groups=[]
 for a in sorted(explicit,key=lambda a:center(a['bbox'])):
  b=a['bbox'];c=center(b);target=next((g for g in groups if abs(c-statistics.median(center(z['bbox'])for z in g))<=max(2,.35*min(b[2]-b[0],statistics.median(z['bbox'][2]-z['bbox'][0]for z in g)))),None)
  if target is None:groups.append([a])
  else:target.append(a)
 for g in groups:
  if len({x['line_id']for x in g})<3:continue
  c=statistics.median(center(z['bbox'])for z in g);w=statistics.median(z['bbox'][2]-z['bbox'][0]for z in g)
  yield dict(x=c,left=c-.65*w,right=c+.65*w,direction=None,kind='repeated_explicit_lane',peer_width=w,peer_height=statistics.median(z['bbox'][3]-z['bbox'][1]for z in g),peer_lines=sorted({x['line_id']for x in g}),support='repeated_explicit_lane')
def lane_is_terminal_safe(raw):return bool(re.fullmatch(r'-\d{1,3}',raw))
def detect(layout,evidence,*,occupied_words=(),occupied_regions=(),exclude_exact=()):
 rows={r['line_id']:r for r in evidence.get('row_date_evidence',[]) if r.get('date') and not r.get('weekday_mismatch') and r.get('bbox')}
 if not rows:return []
 # Existing parser uncertainty/gaps already own those physical regions. Only newly missing coverage.
 trace=evidence.get('parser_trace') or []
 peers=[dict(a,direction=a.get('resolved_direction') or a.get('direction'))for a in evidence.get('punches',[]) if a.get('bbox') and a.get('line_id') in rows and a.get('status')=='matched' and (a.get('resolved_direction') or a.get('direction')) in ('E','U')]
 if trace:
  peers=[dict(a,status='matched')for a in trace if a.get('bbox') and a.get('line_id') in rows and a.get('direction') in ('E','U')]
 lanes=list(lane_columns(layout,evidence,rows,peers))
 if not lanes:return []
 wards=set(occupied_words);regions=defaultdict(list)
 for l,b in occupied_regions:regions[l].append(b)
 for a in evidence.get('punches',[]):
  if a.get('status')!='matched':continue
  if a.get('line_id') and a.get('bbox'):
   regions[a['line_id']].append(a['bbox'])
  if a.get('page_word_index') is not None:wards.add(a['page_word_index'])
  wards.update(a.get('word_indices',[]))
 for r in rows.values():wards.update(r.get('word_indices',[]))
 byline=defaultdict(list)
 for w in layout.get('words',[]):
  if w.get('line_id') in rows and bbox(w):byline[w['line_id']].append(w)
 out=[]
 terminal_counts=Counter(str(w.get('text','')).strip() for w in layout.get('words',[]) if re.fullmatch(r'-\d{1,3}',str(w.get('text','')).strip()))
 for lid,r in rows.items():
  ws=sorted(byline[lid],key=lambda w:w['x0']); local_peers=[a for a in peers if a['line_id']==lid]
  # token-level printed absence/causal term: veto isolated absence within same cell;
  # if all punches absent and daily row says absence, skip entirely.
  row_text=' '.join(str(w.get('text','')) for w in ws)
  absence_phrase=bool(re.search(r'\b(?:PERMESS[OI]|PERM\s+RET|AGG\s*\.\s*FAC\s*\.)|\bL\s*\.\s*104\b',row_text,re.I))
  if not local_peers and absence_phrase:continue
  if not local_peers and any(ABSENCE.fullmatch(str(w.get('text','')).strip()) and any(a['left']<=center(bbox(w))<=a['right'] for a in lanes) for w in ws):continue
  unknown=[]
  for w in ws:
   b=bbox(w);raw=str(w.get('text','')).strip()
   if not raw or w['word_index'] in wards or any(intersect(b,p)>=.20*area(b) for p in regions[lid]):continue
   if ABSENCE.fullmatch(raw) or GRID.fullmatch(raw) or re.fullmatch(r'\d{1,3}%|\(\d{1,4}\)',raw) or (terminal_counts[raw]>=3 and lane_is_terminal_safe(raw)):continue
   if re.fullmatch(r'\[\d{3,5}\]',raw) and any(close(p,b) for p in regions[lid]):continue
   # Known punch qualifiers attached to an already owned punch are not additional events.
   if len(raw)<=2 and raw.lower() in {'o','l','t','c','s','*','o*','l*','c*','s*'} and any(close(p,b) for p in regions[lid]):continue
   # Date lane and far-right accounting columns excluded by lane proof, no time regex needed.
   cover=[c for c in lanes if c['left']<=center(b)<=c['right'] and c['left']<=b[0]+.15*(b[2]-b[0]) and b[2]-.15*(b[2]-b[0])<=c['right']]
   if len(cover)!=1:continue
   lane=cover[0]
   if lane.get('peer_required') and not local_peers:continue
   # Single skinny unrecognized marks are not sufficient evidence of a punch.
   # Multi-symbol/alpha content survives independently of OCR confidence.
   if len(raw)==1 and (b[2]-b[0])<.25*(b[3]-b[1]):continue
   unknown.append((w,lane))
  groups=[]
  for a in unknown:
   if groups and groups[-1][-1][1] is a[1] and close(bbox(groups[-1][-1][0]),bbox(a[0])):groups[-1].append(a)
   else:groups.append([a])
  for group in groups:
   words=[w for w,_ in group];lane=group[0][1];indices=sorted(w['word_index']for w in words);b=union([bbox(w)for w in words]);raw=' '.join(str(w['text'])for w in words)
   if (lid,tuple(indices)) in exclude_exact:continue
   # Compare physical ink span to independently parsed clock cells, not text confidence.
   pw=lane.get('peer_width') or statistics.median([a['bbox'][2]-a['bbox'][0] for a in local_peers]) if local_peers else lane.get('peer_width')
   ph=lane.get('peer_height') or statistics.median([a['bbox'][3]-a['bbox'][1] for a in local_peers]) if local_peers else lane.get('peer_height')
   if not pw or not ph or b[2]-b[0]<.35*pw or b[3]-b[1]<.50*ph or b[3]-b[1]>2.0*ph:continue
   if len(raw.strip())<=2 and b[2]-b[0]<.65*pw:continue
   # lexical reading is supplemental only; preserve raw. Don't invent if corrupted.
   options=[]
   for m in CLOCK_CORE.finditer(raw):
    h,mi=int(m[1]),int(m[2])
    if h<24 or h==24 and mi==0:options.append(f'{h:02d}:{mi:02d}')
   correlated=[a for a in evidence.get('uncertain',[]) if a.get('line_id')==lid and (set(indices).intersection(a.get('word_indices',[])) or a.get('page_word_index') in indices or a.get('bbox') and intersect(b,a['bbox'])>=.5*min(area(b),area(a['bbox'])))]
   # Prefix is supplemental; never infer a direction from ordinal position.
   explicit_prefix=re.match(r'^([EU])(?=\s*\d)',raw,re.I)
   prefix_direction=explicit_prefix[1].upper() if explicit_prefix else None
   direction=lane['direction'] if lane['kind'] in {'observed_header','raw_header','ocr_header_requires_peer'} else None
   # A wide inferred lane can contain a neighbouring physical slot. Require
   # proximity to its centre and independently observed raw E/U header label.
   if direction and abs(center(b)-lane['x'])>.65*pw:direction=None
   if direction and lane['kind']=='observed_header':
    labels=[w for w in layout.get('words',[]) if w.get('line_id')==lane.get('header_line') and bbox(w) and lane.get('header_box') and intersect(bbox(w),lane['header_box'])>.2*area(bbox(w))]
    if labels and not any(DIRECTIONS.get(word_header(str(w.get('text',''))))==direction for w in labels):direction=None
   if prefix_direction and direction and prefix_direction!=direction:direction=None
   elif prefix_direction:direction=prefix_direction
   out.append(dict(kind='suspected_unrecognized_punch',reason='suspected_unrecognized_punch',status='unresolved',line_id=lid,line_no=r.get('line_no'),date=r['date'],bbox=b,text=raw,word_indices=indices,page_word_index=indices[0],confidence=min((w.get('confidence',100)for w in words if isinstance(w.get('confidence'),(float,int))),default=None),possible_clock_cores=options,possible_direction=direction,evidence=dict(lane=lane,nearby_same_row_punches=[p.get('bbox')for p in local_peers],rule='verified_dated_daily_row_and_expected_punch_lane',ocr_confidence_independent=True,correlated_uncertainty=[dict(reason=a.get('reason'),word_indices=a.get('word_indices',[]),page_word_index=a.get('page_word_index'))for a in correlated]),source_origin='expected_punch_region'))
 return out
