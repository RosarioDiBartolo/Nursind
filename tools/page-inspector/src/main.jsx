import React, {useEffect, useRef, useState} from 'react';
import {createRoot} from 'react-dom/client';
import * as pdfjs from 'pdfjs-dist';
import worker from 'pdfjs-dist/build/pdf.worker.min.mjs?url';
import './style.css';
pdfjs.GlobalWorkerOptions.workerSrc = worker;
const layers = {words:['Parole','#64748b'], lines:['Righe','#2563eb'],
  tables:['Tabelle acquisite','#9333ea'], cells:['Celle acquisite','#0891b2'],
  inferred_tables:['Tabelle stimate','#7c3aed'], inferred_cells:['Celle stimate','#0d9488'],
  page_date:['Data pagina','#9333ea'], row_dates:['Date giornaliere','#0891b2'],
  events:['Eventi CSV','#16a34a'], trace:['Trace parser','#0284c7'],
  labels:['Label e righe candidate','#db2777'], columns:['Intestazioni colonne','#ea580c'], candidates:['Evidenze irrisolte','#dc2626'],
  ambiguities:['Ambiguità orarie','#f59e0b'], unmatched_rows:['Righe non riconosciute','#c2410c'], unsupported_events:['Eventi non validati','#a21caf']};
const url = (endpoint, params={}) => '/api/'+endpoint+'?'+new URLSearchParams(params);
async function get(endpoint, params) {
  const response = await fetch(url(endpoint, params), {cache:'no-store'});
  if (!response.ok) {
    const error=Error(endpoint+': '+response.status);
    error.status=response.status;
    throw error;
  }
  return response.json();
}
const state = row => row.quality_state || row.decision || 'NOT_PROCESSED';
const review = row => row.review_required == null
  ? row.decision !== 'parsed' : String(row.review_required).toLowerCase() === 'true';
// Overlay IDs are only local to a page. Scope selections to their source.
const selectionKey = (lot, doc, page, overlay) => JSON.stringify([lot,doc,page,overlay.kind,overlay.id]);
const reasonLabels = {unmatched_daily_rows:'Righe giornaliere non riconosciute', unsupported_output_event:'Evento senza riscontro indipendente (non necessariamente errato)', no_independent_punch_candidates:'Nessuna timbratura candidata rilevata dal validatore', missing_event_timestamp:'Data/ora evento mancante', unmatched_punch_candidates:'Timbrature candidate non riconciliate', uncertain_clock_signals:'Segnali orari incerti', insufficient_validation_evidence:'Evidenza insufficiente per confermare la pagina', conflicting_source_event:'Evidenze in conflitto', parser_disagreement:'Disaccordo tra motori'};
const reasonLabel = reason => reasonLabels[reason] || ({incompatible_source_anchor:'Segnale testuale senza ancoraggio compatibile alle parole',unrecognized_punch_lexeme:'Token orario non riconosciuto'})[reason] || reason;
const reasonsOf = row => (row.quality_reasons||'').split(';').map(s=>s.trim()).filter(Boolean);
const percent = value => value == null || value === '' || !Number.isFinite(Number(value)) ? '—' : (Number(value)*100).toFixed(1)+'%';
const versionLabel = s => ({mixed:'Versioni miste',current:'Aggiornato (codice)',obsolete:'Obsoleto',incomplete:'Incompleto',legacy:'Legacy',not_processed:'Non elaborato',publishing:'Pubblicazione in corso'})[s] || 'Non disponibile';
function referenceFor(lot, doc, page, overlay, diagnostic, allOverlays=[]) {
  const d=overlay.detail||{};
  const lineId=d.source_line_id ?? d.line_id ?? null;
  const line=allOverlays.find(o=>o.kind==='lines'&&o.detail.line_id===lineId);
  const words=allOverlays.filter(o=>o.kind==='words'&&lineId&&o.detail.line_id===lineId);
  const box=line?.bbox||overlay.bbox;
  const alignedLeft=box?allOverlays.filter(o=>{
    if(o.kind!=='lines'||o.detail.line_id===lineId||!o.bbox||o.bbox[2]>box[0])return false;
    const b=o.bbox;
    const overlap=Math.min(box[3],b[3])-Math.max(box[1],b[1]);
    return overlap>=.6*Math.min(box[3]-box[1],b[3]-b[1]);
  }).map(o=>({line_id:o.detail.line_id,text:o.label,bbox:o.bbox})):[];
  return {
    lot,
    document_json: diagnostic.source_doc_json || lot+'/documents/docs/'+doc,
    document_id: doc,
    page_no: page,
    page_ref: diagnostic.page_ref || null,
    layer: overlay.kind,
    overlay_id: overlay.id,
    label: overlay.label,
    origin: overlay.origin,
    line_id: lineId,
    word_index: d.word_index ?? null,
    page_word_index: d.page_word_index ?? null,
    char_start: d.char_start ?? null,
    char_end: d.char_end ?? null,
    event_id: d.event_id ?? null,
    source_event_ref: d.source_event_ref ?? null,
    bbox: overlay.bbox ?? null,
    parser_id: d.parser_id ?? diagnostic.parser_id ?? null,
    parser_version: diagnostic.parser_version ?? null,
    parser_fingerprint: diagnostic.parser_fingerprint ?? null,
    parser_run_id: diagnostic.parser_run_id ?? null,
    page_context: {
      year: diagnostic.page_year ?? null,
      month: diagnostic.page_month ?? null,
      year_month_source: diagnostic.year_month_source ?? null,
      decision: diagnostic.decision ?? null,
      quality_reasons: diagnostic.quality_reasons ?? null
    },
    line_context: lineId?{
      text: line?.label ?? null,
      bbox: line?.bbox ?? null,
      words: words.map(o=>({word_index:o.detail.word_index,text:o.label,bbox:o.bbox})),
      aligned_left_lines: alignedLeft
    }:null,
    detail: d
  };
}
async function copyText(text) {
  if (navigator.clipboard?.writeText) {
    try { await navigator.clipboard.writeText(text); return; } catch (_) {}
  }
  const input=document.createElement('textarea');
  input.value=text;
  input.style.position='fixed';input.style.opacity='0';
  document.body.appendChild(input);
  try {
    input.select();
    if(!document.execCommand('copy')) throw Error('Clipboard non disponibile');
  } finally { input.remove(); }
}
function App() {
  const [lots,setLots]=useState([]), [lot,setLot]=useState('');
  const [docs,setDocs]=useState([]), [requestedDoc,setDoc]=useState(''), [requestedPage,setPage]=useState(1);
  const [loaded,setData]=useState(null), [search,setSearch]=useState(''), [filter,setFilter]=useState('all');
  const [enabled,setEnabled]=useState({events:true,trace:false,candidates:true,ambiguities:true,page_date:true,row_dates:false,unmatched_rows:true,unsupported_events:true});
  const [labels,setLabels]=useState(false), [zoom,setZoom]=useState(100), [selected,setSelected]=useState(null);
  const [selection,setSelection]=useState([]), [copyStatus,setCopyStatus]=useState('');
  const [error,setError]=useState(''), [pdfError,setPdfError]=useState('');
  const [local,setLocal]=useState(null), [pdf,setPdf]=useState(null), [rendered,setRendered]=useState(false);
  const [size,setSize]=useState(null);
  const [refresh,setRefresh]=useState(0), [refreshStatus,setRefreshStatus]=useState('');
  const revision=useRef(null);
  const [versions,setVersions]=useState({});
  const canvas=useRef(null);
  const visiblePages=d=>Object.keys(d.pages||{}).map(Number).filter(n=>{
    const row=d.pages[n];
    return filter==='all'||(filter==='review'?review(row):filter.startsWith('reason:')?reasonsOf(row).includes(filter.slice(7)):state(row)===filter);
  }).sort((a,b)=>a-b);
  const shown=docs.filter(d=>(d.name+' '+(d.employee||'')).toLowerCase().includes(search.toLowerCase())
    &&visiblePages(d).length>0);
  const current=shown.find(d=>d.id===requestedDoc)||shown[0];
  const doc=current?.id||'';
  const pageNumbers=current?visiblePages(current):[];
  const page=pageNumbers.includes(requestedPage)?requestedPage:pageNumbers[0];
  const data=loaded?.lot===lot&&loaded?.doc===doc&&loaded?.page===page?loaded.value:null;
  useEffect(()=>{get('lots').then(v=>{setLots(v);setLot(v[0]||'');get('versions').then(setVersions).catch(()=>{})}).catch(e=>setError(e.message))},[]);
  useEffect(()=>{
    setDocs([]);setDoc('');setData(null);setLocal(null);
    revision.current=null;setRefreshStatus('');
  },[lot]);
  useEffect(()=>{
    if(!lot)return;
    let active=true;
    let timer;
    const poll=async()=>{
      try {
        const v=await get('revision',{lot});
        if(!active)return;
        if(v.parser_provenance)setVersions(previous=>({...previous,[lot]:v.parser_provenance}));
        const next=JSON.stringify(v.revision);
        if(revision.current!==next){
          revision.current=next;
          // The revision response includes fresh provenance for the selected lot.
          setRefresh(n=>n+1);
          // Overlay IDs refer to one generation; invalidate only this lot.
          setSelection(previous=>previous.filter(item=>item.reference.lot!==lot));
          setSelected(null);setCopyStatus('');
        }
        setRefreshStatus('');
      } catch(e) {
        if(active)setRefreshStatus(e.status===503?'Pubblicazione in corso…':'Controllo aggiornamenti non disponibile');
      } finally {
        if(active)timer=setTimeout(poll,3000);
      }
    };
    poll();
    return ()=>{active=false;clearTimeout(timer)};
  },[lot]);
  useEffect(()=>{
    if(!lot)return;
    let active=true;
    get('documents',{lot}).then(v=>{if(active){setDocs(v);setError('')}}).catch(e=>{
      if(active){
        if(e.status===503)revision.current=null;
        else setError(e.message);
      }
    });
    return ()=>{active=false};
  },[lot,refresh]);
  useEffect(()=>{
    setSelected(null);setError('');
    if(!lot||!doc)return;
    let active=true;
    get('page',{lot,doc,page}).then(v=>{
      if(active){setData({lot,doc,page,value:v});setError('')}
    }).catch(e=>{
      if(active){
        if(e.status===503)revision.current=null;
        else setError(e.message);
      }
    });
    return ()=>{active=false};
  },[lot,doc,page,refresh]);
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
  },[pdf,page,data?.width,data?.height,!!data]);
  const overlays=data?.overlays||[], w=data?.width, h=data?.height, stats=data?.diagnostic||{};
  const provenance=versions[lot]?.status==='publishing'?versions[lot]:data?.parser_provenance||versions[lot];
  const running=provenance?.current, extracted=provenance?.run;
  const comparable=!!(running?.code_fingerprint&&extracted?.code_fingerprint&&running?.parser_version&&extracted?.parser_version&&running?.calendar_year!=null&&extracted?.calendar_year!=null);
  const compatibility=provenance?.status==='publishing'?'publishing':provenance?.status==='mixed'?'mixed':!extracted?provenance?.status:!comparable?'legacy':running.code_fingerprint===extracted.code_fingerprint&&running.parser_version===extracted.parser_version&&running.calendar_year===extracted.calendar_year?'current':'obsolete';
  const shortVersion=p=>p?((p.parser_version||'—')+' · '+(p.code_fingerprint?.slice(0,12)||'—')):'—';
  const basicLayers=['events','candidates','ambiguities','unmatched_rows','unsupported_events','page_date','row_dates'];
  const renderLayer=([k,[name,color]])=>{
    const unavailable=data&&(['tables','cells'].includes(k)?!data.tables_available:['inferred_tables','inferred_cells'].includes(k)?!data.inferred_tables_available:k==='page_date'?!data.page_date?.anchors?.some(a=>a.bbox):k==='row_dates'?!data.row_date_evidence?.some(a=>a.bbox):['unmatched_rows','unsupported_events'].includes(k)?!data.validation_available:['trace','labels','columns','candidates','ambiguities'].includes(k)?!data.trace_available:false);
    return <div className="layer" key={k}><input type="checkbox" checked={!!enabled[k]} disabled={!!unavailable} onChange={e=>setEnabled(previous=>({...previous,[k]:e.target.checked}))}/><i style={{background:color}}/>{name}<small>{unavailable?'n/d':overlays.filter(o=>o.kind===k).length}</small></div>;
  };
  const aligned=!size||Math.abs(size.width/size.height-w/h)<.015;
  const overlayAllowed=w&&h&&(!pdf||(rendered&&aligned));
  const keyFor=o=>selectionKey(lot,doc,page,o);
  const isSelected=o=>selection.some(item=>item.key===keyFor(o));
  const toggleSelection=o=>{
    if(!data||!doc)return;
    const key=keyFor(o);
    setSelected(o);
    setCopyStatus('');
    setSelection(previous=>previous.some(item=>item.key===key)
      ?previous.filter(item=>item.key!==key)
      :[...previous,{key,reference:referenceFor(lot,doc,page,o,stats,overlays)}]);
  };
  const clearSelection=()=>{setSelection([]);setSelected(null);setCopyStatus('')};
  const copySelection=async()=>{
    if(!selection.length)return;
    try {
      await copyText(JSON.stringify({schema:'nursind.inspector.references.v1',elements:selection.map(item=>item.reference)},null,2));
      setCopyStatus('Copiati '+selection.length+' riferimenti.');
    } catch (e) {setCopyStatus('Copia non riuscita: '+e.message)}
  };
  const pageOverlay={kind:'page',id:'page',label:'Pagina '+page,origin:'whole page',
    detail:{quality_state:state(stats),quality_reasons:stats.quality_reasons??null,
      parser_id:stats.parser_id??null,source_link:data?.source_link??null}};
  const [pageCopyStatus,setPageCopyStatus]=useState(null);
  const copyPageReference=async()=>{
    if(!data||!doc||!page)return;
    const key=keyFor(pageOverlay);
    try {
      const reference=referenceFor(lot,doc,page,pageOverlay,stats,overlays);
      await copyText(JSON.stringify({schema:'nursind.inspector.references.v1',elements:[reference]},null,2));
      setPageCopyStatus({key,message:'Riferimento pagina copiato.'});
    } catch(e) {setPageCopyStatus({key,message:'Copia non riuscita: '+e.message})}
  };
  const selectDoc=d=>{setDoc(d.id);setPage(visiblePages(d)[0]);setLocal(null);setSelected(null)};
  const move=delta=>setPage(pageNumbers[Math.max(0,Math.min(pageNumbers.length-1,pageNumbers.indexOf(page)+delta))]||page);
  return <><header><strong>NURSIND / Page Inspector</strong><a href="/inspector.html">Apri Inspector 2</a><span className="header-version">Parser corrente: <b>{shortVersion(running)}</b></span></header>
    <main><aside>
      <label>Blocco / lotto</label><select value={lot} onChange={e=>setLot(e.target.value)}>{lots.map(v=><option key={v} value={v}>{v} · {versionLabel(versions[v]?.status)}</option>)}</select>
      {provenance&&<div className={'version-info '+(compatibility||'unknown')}>
        <b>{compatibility==='current'?'Eventi compatibili col parser':compatibility==='obsolete'?'Eventi obsoleti':versionLabel(compatibility)}</b>
        <small>Corrente: {shortVersion(running)}</small><small>Estratto: {shortVersion(extracted)}</small>
        <small>Run: {extracted?.status||'—'}{extracted?.finished_at?' · '+new Date(extracted.finished_at).toLocaleString('it-IT'):''}</small>
        {compatibility==='obsolete'&&<small>Rieseguire Extract Events per aggiornare gli eventi.</small>}
        <details><summary>Provenienza tecnica</summary><pre>{JSON.stringify(provenance,null,2)}</pre></details>
      </div>}
      <label>Documenti · {shown.length}</label><input placeholder="File o dipendente" value={search} onChange={e=>{setSearch(e.target.value);setLocal(null)}}/>
      <select value={filter} onChange={e=>{setFilter(e.target.value);setLocal(null)}}>
        <option value="all">Tutti</option><option value="review">Da revisionare</option>
        {['COMPLETE','PARTIAL','UNRECOGNIZED','NON_ATTENDANCE','EMPTY_VALID','AMBIGUOUS','EXTRACTION_ERROR','PARSER_ERROR','NOT_PROCESSED'].map(v=><option key={v}>{v}</option>)}
        <optgroup label="Motivi diagnostici">{[...new Set(docs.flatMap(d=>Object.values(d.pages||{}).flatMap(reasonsOf)))].sort().map(reason=><option key={reason} value={'reason:'+reason}>{reasonLabel(reason)}</option>)}</optgroup>
      </select>
      <div className="documents">{shown.map(d=><button key={d.id} className={d.id===doc?'active':''} onClick={()=>selectDoc(d)}><b>{d.name}</b><small>{d.employee} · {Object.keys(d.pages).length} p.</small></button>)}</div>
      <label>Pagina</label><select disabled={!pageNumbers.length} value={page??''} onChange={e=>setPage(+e.target.value)}>{pageNumbers.map(n=><option key={n} value={n}>{n} · {state(current.pages[n])}</option>)}</select>
      <div className="pages">{pageNumbers.map(n=><button key={n} title={state(current.pages[n])} className={n===page?'active':review(current.pages[n])?'warn':''} onClick={()=>setPage(n)}>{n}</button>)}</div>
    </aside><section>
      <div className="toolbar"><b>{current?.name||'Nessun documento'}</b><button title="Rileggi gli artefatti del lotto" onClick={()=>{revision.current=null;setRefresh(n=>n+1);setSelection(previous=>previous.filter(item=>item.reference.lot!==lot));setSelected(null);setCopyStatus('')}}>↻ Aggiorna</button>{refreshStatus&&<small role="status">{refreshStatus}</small>}<button disabled={!pageNumbers.length||page===pageNumbers[0]} onClick={()=>move(-1)}>‹</button><button disabled={!pageNumbers.length||page===pageNumbers[pageNumbers.length-1]} onClick={()=>move(1)}>›</button><button disabled={!data} onClick={copyPageReference} title="Copia il riferimento JSON dell’intera pagina">Copia riferimento pagina</button><button disabled={!data} className={isSelected(pageOverlay)?'active':''} onClick={()=>toggleSelection(pageOverlay)}>{isSelected(pageOverlay)?'Rimuovi pagina dalla selezione':'Aggiungi pagina alla selezione'}</button>{pageCopyStatus?.key===keyFor(pageOverlay)&&<small role="status">{pageCopyStatus.message}</small>}<label>Zoom {zoom}%</label><input type="range" min="50" max="200" value={zoom} onChange={e=>setZoom(+e.target.value)}/></div>
      {error&&<p className="notice">{error}</p>}{pdfError&&<p className="notice">PDF: {pdfError}</p>}
      {data&&!pdfAvailable&&!local&&<p className="notice">PDF originale non disponibile: layout ricostruito. Seleziona il PDF esatto per la sovrapposizione. <input type="file" accept="application/pdf" onChange={async e=>{const f=e.target.files[0];if(f)setLocal(await f.arrayBuffer())}}/>{data.source_link&&<a href={data.source_link} target="_blank" rel="noreferrer">Apri fonte</a>}</p>}
      {pdf&&rendered&&!aligned&&<p className="notice">Dimensioni incompatibili: overlay disattivati.</p>}
      {data&&(!w||!h)&&<p className="notice">Coordinate della pagina non disponibili.</p>}
      <div className="viewport">{data&&<div className="paper" style={{width:(zoom*6.2)+'px',aspectRatio:pdf&&size?size.width+'/'+size.height:w&&h?w+'/'+h:'0.707'}}>
        <canvas ref={canvas} style={{display:pdf?'block':'none'}}/>
        {overlayAllowed&&<svg viewBox={'0 0 '+w+' '+h} preserveAspectRatio="none">
          {!pdf&&overlays.filter(o=>o.kind==='words').map(o=><text key={o.id} x={o.bbox[0]} y={o.bbox[3]} fontSize={Math.max(3,o.bbox[3]-o.bbox[1])*.8} fill="#222">{o.label}</text>)}
          {overlays.filter(o=>enabled[o.kind]).map(o=><g key={o.id} onClick={()=>toggleSelection(o)}>
            <rect x={o.bbox[0]} y={o.bbox[1]} width={o.bbox[2]-o.bbox[0]} height={o.bbox[3]-o.bbox[1]} fill={layers[o.kind][1]} fillOpacity={isSelected(o)?'.35':'.09'} stroke={layers[o.kind][1]} strokeWidth={isSelected(o)?2:.65}/>
            {labels&&!['words','lines'].includes(o.kind)&&<text x={o.bbox[0]} y={o.bbox[1]-1} fontSize="6" fill={layers[o.kind][1]}>{o.label}</text>}<title>{o.label}</title>
          </g>)}
        </svg>}
      </div>}</div>
    </section><aside className="right">
      <label>Livelli essenziali</label>{Object.entries(layers).filter(([k])=>basicLayers.includes(k)).map(renderLayer)}
      <details><summary>Livelli avanzati</summary>{Object.entries(layers).filter(([k])=>!basicLayers.includes(k)).map(renderLayer)}<div className="layer"><input type="checkbox" checked={labels} onChange={e=>setLabels(e.target.checked)}/>Mostra etichette</div></details>
      {data && <><hr/><label>Periodo della pagina</label>
        <b>{stats.page_month && stats.page_year
          ? String(stats.page_month).padStart(2,'0')+'/'+stats.page_year
          : 'Periodo non determinato'}</b>
        {stats.year_month_source && <small>Fonte: {stats.year_month_source}</small>}
        {stats.page_month && stats.page_year && !data.page_date?.anchors?.some(a=>a.bbox) &&
          <small>{data.page_date ? 'Nessuna coordinata sorgente dimostrabile sulla pagina.' : 'Evidenza geometrica non salvata: rieseguire Extract Events.'}</small>}
        <details><summary>Date delle righe</summary><div className="eventlist">
          {data.row_dates == null ? <>
            <small>Dettaglio per riga assente in questa estrazione.</small>
            {!!data.trace_days?.length && <span>Giorni nella traccia: {data.trace_days.join(', ')}</span>}
            {[...new Set(data.events.map(e=>e.event_ts?.split(' ')[0]).filter(Boolean))].map(date=>
              <span key={date}>{date.split('-').reverse().join('/')} · eventi CSV</span>)}
          </> : data.row_dates.length ? data.row_dates.map((row,i)=>
            <div key={i}><b>{row.date ? row.date.split('-').reverse().join('/') : 'Giorno '+row.day}</b>
              <small>{row.line_id || 'Riga '+row.line_no} · {row.dow}
                {row.weekday_mismatch && ' · giorno della settimana discordante'}</small></div>
          ) : <small>Nessuna riga giornaliera riconosciuta.</small>}
        </div></details></>}
      <hr/><label>Qualità estrazione della pagina</label><b>{state(stats)}</b><small>{stats.parser_id||'—'}</small>{data&&stats.quality_state==='NOT_PROCESSED'&&<small>Questa pagina non è stata elaborata.</small>}
      <div className="metrics">{[['Eventi',data?.events.length],['Da verificare',data?Number(stats.unmatched_punches||0)+Number(stats.uncertain_signals||0):null]].map(([k,v])=><div key={k}><small>{k}</small><strong>{v==null?'—':v}</strong></div>)}</div>
      <details><summary>Metriche di validazione</summary>
      <div className="metrics">{[['Eventi',data?.events.length],['Non localizzati',data?.unlocated.length],['Candidati mancanti',stats.unmatched_punches],['Segnali incerti',stats.uncertain_signals],['Copertura righe',percent(stats.row_coverage)],['Copertura timbrature',percent(stats.punch_coverage)],['Supporto eventi',percent(stats.event_support)],['Copertura direzione',percent(stats.direction_coverage)],['Copertura data',percent(stats.date_coverage)]].map(([k,v])=><div key={k}><small>{k}</small><strong>{v==null||v===''?'—':v}</strong></div>)}</div>
      </details>
      {data&&<><label>Motivi della validazione</label>
        {(stats.quality_reasons||'').split(';').filter(Boolean).map(reason=><small key={reason}>{reasonLabel(reason)}</small>)}
        {stats.parse_error&&<small>Errore: {stats.parse_error}</small>}
        {!data.validation_available&&<small>Dettaglio non presente negli artefatti: rieseguire Extract Events.</small>}
        {data.validation_metrics&&<details><summary>Conteggi di validazione</summary><div className="metrics">{[['Righe giornaliere','daily_rows'],['Candidati','punch_candidates'],['Eventi supportati','output_events'],['Eventi con data','dated_events']].map(([label,key])=>{const metric=data.validation_metrics[key];return <div key={key}><small>{label}</small><strong>{metric?.total?metric.matched+'/'+metric.total :'—'}</strong></div>})}</div></details>}
        {!!data.validation_issues?.length&&<details open><summary>Righe ed eventi da verificare ({data.validation_issues.length})</summary><div className="eventlist">
          {data.validation_issues.map(item=><button key={item.id} className={isSelected(item)?'active':''} onClick={()=>{setEnabled(previous=>({...previous,[item.kind]:true}));toggleSelection(item)}}>{item.label}<small>{reasonLabel(item.detail.reason)}{!item.bbox?' · coordinate non disponibili':''}</small></button>)}
        </div></details>}
        {data.validation_available&&state(stats)==='PARTIAL'&&!data.validation_issues?.length&&!stats.quality_reasons&&<small>Validazione incompleta: consultare decisione e motivazione del parser.</small>}
      </>}
      {data&&((data.ambiguities?.length||0)>0||Number(stats.uncertain_signals)>0)&&<details open><summary>Ambiguità orarie ({data.ambiguities?.length||0})</summary><div className="eventlist">
        {(data.ambiguities||[]).map(item=><button key={item.id} className={isSelected(item)?'active':''} onClick={()=>{setEnabled(previous=>({...previous,ambiguities:true}));toggleSelection(item)}}><b>{item.label}</b><small>{reasonLabel(item.detail.reason)} · {stats.parser_id||'validatore'}</small><small>{item.detail.line_id||'Riga non disponibile'} · {item.origin==='source line fallback'?'Box della riga (non del segnale)':item.bbox?'Box del segnale':'Coordinate non disponibili'}</small>{item.detail.context&&<small style={{whiteSpace:'pre-wrap',overflowWrap:'anywhere'}}>{item.detail.context}</small>}</button>)}
        {Number(stats.uncertain_signals)>(data.ambiguities?.length||0)&&<small>Alcune evidenze non sono salvate negli artefatti: rieseguire Extract Events.</small>}
      </div></details>}
      {!!data?.unlocated_candidates?.length && <details><summary>Evidenze senza coordinate ({data.unlocated_candidates.length})</summary><div className="eventlist">{data.unlocated_candidates.map((item,i)=><button key={i} onClick={()=>toggleSelection({kind:'candidates',id:'candidate:'+i,label:item.text,origin:'intervallo testuale',detail:item})}>{item.text}<small>{item.reason}</small></button>)}</div></details>}
      <hr/><details><summary>Eventi estratti ({data?.events.length||0})</summary><div className="eventlist">{data?.events.map((e,i)=><button key={i} className={isSelected(overlays.find(o=>o.kind==='events'&&o.detail.event_id===e.event_id)||{kind:'events',id:'event:'+i})?'active':''} onClick={()=>toggleSelection(overlays.find(o=>o.kind==='events'&&o.detail.event_id===e.event_id)||{kind:'events',id:'event:'+i,label:e.event_raw,origin:'coordinate non disponibili',detail:e})}>{e.event_kind} {e.event_time_hhmm}<small>{e.event_ts}</small></button>)}</div></details>
      <hr/><label>Riferimenti selezionati · {selection.length}</label>
      <div className="selection-actions"><button className="copy-references" disabled={!selection.length} onClick={copySelection}>Copia riferimenti ({selection.length})</button><button disabled={!selection.length} onClick={clearSelection}>Svuota</button></div>
      {copyStatus&&<small role="status">{copyStatus}</small>}
      <div className="selection-list">{selection.map(({key,reference:r})=><div key={key} className="selection-item"><div><b>{r.label||r.layer}</b><small>{r.layer} · p. {r.page_no} · {r.line_id||r.event_id||r.document_id}</small><small title={r.document_id}>{r.lot} / {r.document_id}</small></div><button title="Rimuovi dalla selezione" aria-label="Rimuovi riferimento" onClick={()=>{setSelection(previous=>previous.filter(item=>item.key!==key));setCopyStatus('')}}>×</button></div>)}</div>
      <hr/><details open={!!selected}><summary>Ultimo elemento ispezionato</summary>{selected?<><b>{selected.label}</b><small>{selected.origin}</small><pre>{JSON.stringify(selected.detail,null,2)}</pre></>:<small>Seleziona un box o una timbratura.</small>}</details>
    </aside></main></>;
}
createRoot(document.getElementById('root')).render(<App/>);
