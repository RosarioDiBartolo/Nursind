import React, {useEffect, useRef, useState} from 'react';
import {createRoot} from 'react-dom/client';
import * as pdfjs from 'pdfjs-dist';
import worker from 'pdfjs-dist/build/pdf.worker.min.mjs?url';
import './style.css';
pdfjs.GlobalWorkerOptions.workerSrc = worker;
const layers = {words:['Parole','#64748b'], lines:['Righe','#2563eb'],
  tables:['Tabelle acquisite','#9333ea'], cells:['Celle acquisite','#0891b2'],
  inferred_tables:['Tabelle stimate','#7c3aed'], inferred_cells:['Celle stimate','#0d9488'],
  events:['Eventi CSV','#16a34a'], trace:['Trace parser','#0284c7'],
  labels:['Label e righe candidate','#db2777'], columns:['Intestazioni colonne','#ea580c'], candidates:['Evidenze irrisolte','#dc2626']};
const url = (endpoint, params={}) => '/api/'+endpoint+'?'+new URLSearchParams(params);
async function get(endpoint, params) {
  const response = await fetch(url(endpoint, params));
  if (!response.ok) throw Error(endpoint+': '+response.status);
  return response.json();
}
const state = row => row.quality_state || row.decision || 'NOT_PROCESSED';
const review = row => row.review_required == null
  ? row.decision !== 'parsed' : String(row.review_required).toLowerCase() === 'true';
function App() {
  const [lots,setLots]=useState([]), [lot,setLot]=useState('');
  const [docs,setDocs]=useState([]), [doc,setDoc]=useState(''), [page,setPage]=useState(1);
  const [data,setData]=useState(null), [search,setSearch]=useState(''), [filter,setFilter]=useState('all');
  const [enabled,setEnabled]=useState({events:true,trace:true,candidates:true});
  const [labels,setLabels]=useState(true), [zoom,setZoom]=useState(100), [selected,setSelected]=useState(null);
  const [error,setError]=useState(''), [pdfError,setPdfError]=useState('');
  const [local,setLocal]=useState(null), [pdf,setPdf]=useState(null), [rendered,setRendered]=useState(false);
  const [size,setSize]=useState(null);
  const canvas=useRef(null);
  const current=docs.find(d=>d.id===doc);
  const pageNumbers=Object.keys(current?.pages||{}).map(Number).sort((a,b)=>a-b);
  useEffect(()=>{get('lots').then(v=>{setLots(v);setLot(v[0]||'')}).catch(e=>setError(e.message))},[]);
  useEffect(()=>{
    setDocs([]);setDoc('');setData(null);setLocal(null);
    if(!lot)return;
    let active=true;
    get('documents',{lot}).then(v=>{if(active){setDocs(v);setDoc(v[0]?.id||'');setPage(Number(Object.keys(v[0]?.pages||{})[0]||1))}}).catch(e=>active&&setError(e.message));
    return ()=>{active=false};
  },[lot]);
  useEffect(()=>{
    setData(null);setSelected(null);setError('');
    if(!lot||!doc)return;
    let active=true;
    get('page',{lot,doc,page}).then(v=>active&&setData(v)).catch(e=>active&&setError(e.message));
    return ()=>{active=false};
  },[lot,doc,page]);
  const pdfAvailable=data?.pdf;
  useEffect(()=>{
    setPdf(null);setPdfError('');
    if(!doc||(!local&&!pdfAvailable))return;
    let active=true;
    const task=pdfjs.getDocument(local?{data:local.slice(0)}:url('pdf',{lot,doc}));
    task.promise.then(v=>active&&setPdf(v)).catch(e=>active&&setPdfError(e.message));
    return ()=>{active=false;task.destroy().catch(()=>{})};
  },[lot,doc,local,pdfAvailable]);
  useEffect(()=>{
    setRendered(false);setSize(null);
    if(!pdf||!data||!canvas.current)return;
    let active=true, task;
    pdf.getPage(page).then(pg=>{
      if(!active)return;
      const viewport=pg.getViewport({scale:1.6});
      const c=canvas.current;
      c.width=viewport.width;c.height=viewport.height;
      setSize({width:viewport.width,height:viewport.height});
      task=pg.render({canvasContext:c.getContext('2d'),viewport});
      return task.promise.then(()=>active&&setRendered(true));
    }).catch(e=>{if(active&&e.name!=='RenderingCancelledException')setPdfError(e.message)});
    return ()=>{active=false;task?.cancel()};
  },[pdf,page,data]);
  const shown=docs.filter(d=>(d.name+' '+(d.employee||'')).toLowerCase().includes(search.toLowerCase())
    &&(filter==='all'||Object.values(d.pages).some(p=>filter==='review'?review(p):state(p)===filter)));
  const overlays=data?.overlays||[], w=data?.width, h=data?.height, stats=data?.diagnostic||{};
  const aligned=!size||Math.abs(size.width/size.height-w/h)<.015;
  const overlayAllowed=w&&h&&(!pdf||(rendered&&aligned));
  const selectDoc=d=>{setDoc(d.id);setPage(Number(Object.keys(d.pages)[0]||1));setLocal(null);setSelected(null)};
  const move=delta=>setPage(pageNumbers[Math.max(0,Math.min(pageNumbers.length-1,pageNumbers.indexOf(page)+delta))]||page);
  return <><header><strong>NURSIND / Page Inspector</strong><span>Diagnostica locale · sola lettura</span></header>
    <main><aside>
      <label>Blocco / lotto</label><select value={lot} onChange={e=>setLot(e.target.value)}>{lots.map(v=><option key={v}>{v}</option>)}</select>
      <label>Documenti · {shown.length}</label><input placeholder="File o dipendente" value={search} onChange={e=>setSearch(e.target.value)}/>
      <select value={filter} onChange={e=>setFilter(e.target.value)}>
        <option value="all">Tutti</option><option value="review">Da revisionare</option>
        {['COMPLETE','PARTIAL','UNRECOGNIZED','NON_ATTENDANCE','EMPTY_VALID','AMBIGUOUS','EXTRACTION_ERROR','PARSER_ERROR','NOT_PROCESSED'].map(v=><option key={v}>{v}</option>)}
      </select>
      <div className="documents">{shown.map(d=><button key={d.id} className={d.id===doc?'active':''} onClick={()=>selectDoc(d)}><b>{d.name}</b><small>{d.employee} · {Object.keys(d.pages).length} p.</small></button>)}</div>
      <label>Pagina</label><select value={page} onChange={e=>setPage(+e.target.value)}>{pageNumbers.map(n=><option key={n} value={n}>{n} · {state(current.pages[n])}</option>)}</select>
      <div className="pages">{pageNumbers.map(n=><button key={n} title={state(current.pages[n])} className={n===page?'active':review(current.pages[n])?'warn':''} onClick={()=>setPage(n)}>{n}</button>)}</div>
    </aside><section>
      <div className="toolbar"><b>{current?.name||'Nessun documento'}</b><button onClick={()=>move(-1)}>‹</button><button onClick={()=>move(1)}>›</button><label>Zoom {zoom}%</label><input type="range" min="50" max="200" value={zoom} onChange={e=>setZoom(+e.target.value)}/></div>
      {error&&<p className="notice">{error}</p>}{pdfError&&<p className="notice">PDF: {pdfError}</p>}
      {data&&!pdfAvailable&&!local&&<p className="notice">PDF originale non disponibile: layout ricostruito. Seleziona il PDF esatto per la sovrapposizione. <input type="file" accept="application/pdf" onChange={async e=>{const f=e.target.files[0];if(f)setLocal(await f.arrayBuffer())}}/>{data.source_link&&<a href={data.source_link} target="_blank" rel="noreferrer">Apri fonte</a>}</p>}
      {pdf&&rendered&&!aligned&&<p className="notice">Dimensioni incompatibili: overlay disattivati.</p>}
      {data&&(!w||!h)&&<p className="notice">Coordinate della pagina non disponibili.</p>}
      <div className="viewport">{data&&<div className="paper" style={{width:(zoom*6.2)+'px',aspectRatio:pdf&&size?size.width+'/'+size.height:w&&h?w+'/'+h:'0.707'}}>
        <canvas ref={canvas} style={{display:pdf?'block':'none'}}/>
        {overlayAllowed&&<svg viewBox={'0 0 '+w+' '+h} preserveAspectRatio="none">
          {!pdf&&overlays.filter(o=>o.kind==='words').map(o=><text key={o.id} x={o.bbox[0]} y={o.bbox[3]} fontSize={Math.max(3,o.bbox[3]-o.bbox[1])*.8} fill="#222">{o.label}</text>)}
          {overlays.filter(o=>enabled[o.kind]).map(o=><g key={o.id} onClick={()=>setSelected(o)}>
            <rect x={o.bbox[0]} y={o.bbox[1]} width={o.bbox[2]-o.bbox[0]} height={o.bbox[3]-o.bbox[1]} fill={layers[o.kind][1]} fillOpacity={selected?.id===o.id?'.3':'.09'} stroke={layers[o.kind][1]} strokeWidth={selected?.id===o.id?2:.65}/>
            {labels&&!['words','lines'].includes(o.kind)&&<text x={o.bbox[0]} y={o.bbox[1]-1} fontSize="6" fill={layers[o.kind][1]}>{o.label}</text>}<title>{o.label}</title>
          </g>)}
        </svg>}
      </div>}</div>
    </section><aside className="right">
      <label>Livelli</label>{Object.entries(layers).map(([k,[name,color]])=>{
        const unavailable=data&&(['tables','cells'].includes(k)?!data.tables_available:['inferred_tables','inferred_cells'].includes(k)?!data.inferred_tables_available:['trace','labels','columns','candidates'].includes(k)?!data.trace_available:false);
        return <div className="layer" key={k}><input type="checkbox" checked={!!enabled[k]} disabled={!!unavailable} onChange={e=>setEnabled({...enabled,[k]:e.target.checked})}/><i style={{background:color}}/>{name}<small>{unavailable?'n/d':overlays.filter(o=>o.kind===k).length}</small></div>
      })}<div className="layer"><input type="checkbox" checked={labels} onChange={e=>setLabels(e.target.checked)}/>Mostra etichette</div>
      <hr/><label>Diagnostica</label><b>{state(stats)}</b><small>{stats.parser_id} · {stats.quality_reasons||stats.decision_reason}</small>
      <div className="metrics">{[['Eventi',data?.events.length],['Non localizzati',data?.unlocated.length],['Candidati mancanti',stats.unmatched_punches],['Copertura timbrature',stats.punch_coverage]].map(([k,v])=><div key={k}><small>{k}</small><strong>{v==null||v===''?'—':v}</strong></div>)}</div>
      <hr/><label>Eventi estratti</label><div className="eventlist">{data?.events.map((e,i)=><button key={i} onClick={()=>setSelected(overlays.find(o=>o.kind==='events'&&o.detail.event_id===e.event_id)||{label:e.event_raw,origin:'coordinate non disponibili',detail:e})}>{e.event_kind} {e.event_time_hhmm}<small>{e.event_ts}</small></button>)}</div>
      <hr/><label>Elemento selezionato</label>{selected?<><b>{selected.label}</b><small>{selected.origin}</small><pre>{JSON.stringify(selected.detail,null,2)}</pre></>:<small>Seleziona un box o una timbratura.</small>}
    </aside></main></>;
}
createRoot(document.getElementById('root')).render(<App/>);
