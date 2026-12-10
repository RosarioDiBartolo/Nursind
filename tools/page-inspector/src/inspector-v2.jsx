import React,{useEffect,useState,useRef} from 'react';
import {createRoot} from 'react-dom/client';
import * as pdfjs from 'pdfjs-dist';
import worker from 'pdfjs-dist/build/pdf.worker.min.mjs?url';
import {cached,apiUrl,invalidateLot} from './inspector-cache';
import {layers as legacyLayers,state,referenceFor,copyText} from './inspector-shared';
import {Overlay} from './page-views.jsx';
import {listAnnotations,saveAnnotation,legacyReviewRecords} from './inspector-annotations.js';
import {semanticLayers,semanticEnabled,semanticOverlays,pdfRotation,verifyLocalPdf} from './semantic-view.js';
const layers={...legacyLayers,...semanticLayers};
import './inspector-v2.css';
pdfjs.GlobalWorkerOptions.workerSrc=worker;
const read=()=>Object.fromEntries(new URLSearchParams(location.search));
const href=(p)=>'/inspector.html?'+new URLSearchParams(Object.entries(p).filter(([,v])=>v!=null&&v!==''));
const pdfs=new Map();
function getPdf(lot,doc,revision,local){
  const key=JSON.stringify([lot,doc,revision,local?.name,local?.lastModified]);
  if(pdfs.has(key))return pdfs.get(key).promise;
  const task=pdfjs.getDocument(local?{url:URL.createObjectURL(local)}:apiUrl('pdf',{lot,doc}));
  pdfs.set(key,task);
  task.promise.catch(()=>{pdfs.delete(key);task.destroy();});
  return task.promise;
}
function useLoad(endpoint,params,revision='',enabled=true){
  const key=JSON.stringify([endpoint,params,revision]);
  const [result,set]=useState(null);
  useEffect(()=>{
    if(!enabled)return;
    let live=true;
    cached(endpoint,params,revision).then(value=>{if(live)set({key,value})},error=>{if(live)set({key,error:error.message})});
    return()=>{live=false};
  },[key,enabled]);
  return enabled&&result?.key===key?result:{};
}
function SemanticOverlay({data,overlays,enabled,selected,onSelect,reconstruction=false}){
  return <Overlay overlays={overlays} layers={layers} enabled={enabled} labels={false}
    selected={selected} isSelected={o=>selected?.id===o.id&&selected?.kind===o.kind}
    onInspect={onSelect} notes={[]} stats={data.diagnostic||{}} w={data.width} h={data.height} reconstruction={reconstruction}/>;
}
function PdfCanvas({pdf,page,data,overlays,enabled,selected,onSelect,allowOverlay,scale=1.5}){
  const ref=useRef(null);const [error,setError]=useState(''),[rendered,setRendered]=useState(null);
  useEffect(()=>{
    let live=true,task;setError('');setRendered(null);
    if(!pdf)return;
    pdf.getPage(page).then(pg=>{
      if(!live)return;
      const viewport=pg.getViewport({scale,rotation:pdfRotation(pg,data)});
      const canvas=ref.current;canvas.width=viewport.width;canvas.height=viewport.height;
      task=pg.render({canvasContext:canvas.getContext('2d'),viewport});
      return task.promise.then(()=>{if(live)setRendered({page,width:viewport.width,height:viewport.height})});
    }).catch(e=>{if(live&&e.name!=='RenderingCancelledException')setError(e.message)});
    return()=>{live=false;task?.cancel()};
  },[pdf,page,scale,data?.rotation_ccw]);
  const aligned=rendered?.page===page&&data?.width&&data?.height&&Math.abs(rendered.width/rendered.height-data.width/data.height)<.015;
  return <>{error&&<p>{error}</p>}<div className="semantic-pdf"><canvas ref={ref}/>{allowOverlay&&aligned&&<div className="semantic-pdf-overlay"><SemanticOverlay {...{data,overlays,enabled,selected,onSelect}}/></div>}</div>{allowOverlay&&rendered&&!aligned&&<small>Overlay non disponibile: geometria incompatibile.</small>}</>;
}
function Reconstruction({data,overlays,enabled,selected,onSelect}){
  if(!data?.width||!data?.height)return <p>Coordinate non disponibili.</p>;
  return <div className="semantic-reconstruction"><SemanticOverlay {...{data,overlays,enabled,selected,onSelect}} reconstruction/></div>;
}
function App(){
 const [route,setRoute]=useState(read),[revision,setRevision]=useState(''),[provenance,setProvenance]=useState(null);
 const [filter,setFilter]=useState('all'),[zoom,setZoom]=useState(100),[showLayers,setShowLayers]=useState(true),[sync,setSync]=useState(true);
 const [enabled,setEnabled]=useState({...semanticEnabled,events:true,candidates:true,ambiguities:true,row_dates:true,page_date:true,unmatched_rows:true,unsupported_events:true});
 const [semanticMode,setSemanticMode]=useState('legacy'),[originFilter,setOriginFilter]=useState('all'),[localVerified,setLocalVerified]=useState(false);
 const [selected,setSelected]=useState(null),[local,setLocal]=useState(null),[pdfResult,setPdfResult]=useState(null),[message,setMessage]=useState('');
 const left=useRef(null),right=useRef(null),scrollLock=useRef(false);
 const navigate=p=>{history.pushState(null,'',href(p));setRoute(read())};
 useEffect(()=>{const pop=()=>setRoute(read());window.addEventListener('popstate',pop);return()=>window.removeEventListener('popstate',pop)},[]);
 const lot=route.lot||'',doc=route.doc||'',page=Math.max(1,Number(route.page)||1);
 const lotList=useLoad('lots',{}),docList=useLoad('documents',{lot},revision,!!lot);
 const lots=lotList.value||[],docs=docList.value||[],current=docs.find(d=>d.id===doc);
 const pages=Object.keys(current?.pages||{}).map(Number).sort((a,b)=>a-b);
 const visible=pages.filter(n=>filter==='all'||state(current.pages[n])===filter);
 const pageResult=useLoad('page',{lot,doc,page},revision,!!lot&&!!doc);
 const data=pageResult.value;
 const overlays=semanticOverlays(data,semanticMode,originFilter);
 async function uploadPdf(file){setLocalVerified(false);setLocal(file);if(file)setLocalVerified(await verifyLocalPdf(await file.arrayBuffer(),data?.source_sha256));}
 useEffect(()=>{
  if(!lot)return;
  let live=true,timer,previous;
  const poll=async()=>{try{
   const r=await fetch(apiUrl('revision',{lot}),{cache:'no-store'});if(!r.ok)throw Error(r.status);
   const v=await r.json();if(!live)return;
   const next=JSON.stringify(v.revision);
   if(previous!==undefined&&previous!==next)invalidateLot(lot);
   previous=next;setRevision(next);setProvenance(v.parser_provenance);
  }catch(e){if(live)setMessage('Revisione non disponibile: '+e.message)}
  finally{if(live)timer=setTimeout(poll,3000)}};
  setRevision('');setProvenance(null);poll();
  return()=>{live=false;clearTimeout(timer)};
 },[lot]);
 useEffect(()=>{setLocal(null)},[lot,doc]);
 useEffect(()=>{setSelected(null);setMessage('')},[lot,doc,page,revision]);
 useEffect(()=>{
   if(!data)return;
   const i=pages.indexOf(page);
   for(const n of [pages[i-1],pages[i+1]])if(n)cached('page',{lot,doc,page:n},revision).catch(()=>{});
 },[data,lot,doc,page,revision]);
 const pdfKey=JSON.stringify([lot,doc,revision,local?.name,local?.lastModified]);
 useEffect(()=>{
   if(!doc||(!data?.pdf&&!data?.pdf_remote&&!local))return;
   let live=true;
   getPdf(lot,doc,revision,local).then(pdf=>{if(live)setPdfResult({key:pdfKey,pdf})},error=>{if(live)setPdfResult({key:pdfKey,error:error.message})});
   return()=>{live=false};
 },[pdfKey,!!data?.pdf,!!data?.pdf_remote]);
 const pdf=pdfResult?.key===pdfKey?pdfResult.pdf:null;
 const index=visible.indexOf(page);
 const move=n=>{if(visible[index+n])navigate({...route,page:visible[index+n]})};
 const source=JSON.stringify([lot,doc,page,revision]);
 const [annotations,setAnnotations]=useState(()=>{try{return JSON.parse(localStorage.getItem('nursind-inspector-v2-review')||'{}')}catch{return {}}});
 const annotation=annotations[source]||{};
 const [savedNotes,setSavedNotes]=useState([]),[saving,setSaving]=useState(false),[elementNote,setElementNote]=useState('');
 const savingRef=useRef(false);
 useEffect(()=>{let live=true;listAnnotations().then(items=>{if(live)setSavedNotes(old=>[...items,...old.filter(n=>!items.some(item=>item.id===n.id))])}).catch(e=>{if(live)setMessage('Annotazioni non disponibili: '+e.message)});return()=>{live=false}},[lot,doc,page,revision]);
 useEffect(()=>{setElementNote('')},[selected,source]);
 const pageNotes=savedNotes.filter(n=>n.reference?.lot===lot&&n.reference?.document_id===doc&&n.reference?.page_no===page);
 const legacyRecords=legacyReviewRecords(annotations);
 async function persistNotes(records, messageOnSuccess){
   if(savingRef.current||!records.length)return;
   savingRef.current=true;setSaving(true);
   let count=0;
   try{
     for(const record of records){
       const saved=await saveAnnotation(record.note,record.reference,{idempotent:true});
       setSavedNotes(old=>old.some(n=>n.id===saved.id)?old:[...old,saved]);
       count++;
     }
     setMessage(messageOnSuccess+' ('+count+')');
   }catch(e){setMessage('Salvataggio parziale: '+count+'/'+records.length+' · '+e.message)}
   finally{savingRef.current=false;setSaving(false)}
 }
 const pageReference=()=>referenceFor(lot,doc,page,{kind:'page',id:'page',label:'Pagina '+page,detail:{}},data?.diagnostic||{},data?.overlays||[]);
 function publishPageReview(){
   if(!data||(!annotation.note?.trim()&&!annotation.status))return;
   const reference={...pageReference(),review_revision:revision,review_status:annotation.status||''};
   persistNotes([{note:annotation.note?.trim()||'Revisione pagina: '+annotation.status,reference}],'Revisione salvata nel progetto');
 }
 function publishElementNote(){
   if(!data||!selected||!elementNote.trim())return;
   const reference=referenceFor(lot,doc,page,selected,data.diagnostic||{},overlays);
   persistNotes([{note:elementNote.trim(),reference}],'Nota salvata nel progetto');
 }
 function annotate(patch){const next={...annotations,[source]:{...annotation,...patch}};try{localStorage.setItem('nursind-inspector-v2-review',JSON.stringify(next));setAnnotations(next)}catch(e){setMessage('Salvataggio non riuscito: '+e.message)}}
 const copy=async(o)=>{try{await copyText(JSON.stringify({schema:'nursind.inspector.references.v1',elements:[referenceFor(lot,doc,page,o||{kind:'page',id:'page',label:'Pagina '+page,detail:{}},data?.diagnostic||{},data?.overlays||[])]},null,2));setMessage('Riferimento copiato')}catch(e){setMessage(e.message)}};
 const syncScroll=(a,b)=>{if(!sync||scrollLock.current||!a||!b)return;scrollLock.current=true;b.scrollTop=a.scrollTop/Math.max(1,a.scrollHeight-a.clientHeight)*Math.max(0,b.scrollHeight-b.clientHeight);b.scrollLeft=a.scrollLeft/Math.max(1,a.scrollWidth-a.clientWidth)*Math.max(0,b.scrollWidth-b.clientWidth);requestAnimationFrame(()=>scrollLock.current=false)};
 const block=route.block||'',employee=route.employee||'';
 const blocks=[...new Set(lots.map(l=>l.split('/')[0]))];
 const employees=[...new Set(docs.map(d=>d.employee||'Non assegnato'))].sort();
 return <div className="v2">
 <header><a href={href({})}>NURSIND / Inspector 2</a><a href="/">Inspector precedente</a></header>
 <nav aria-label="Breadcrumb"><a href={href({})}>Blocchi</a>{block&&<> / <a href={href({block})}>{block}</a></>}{lot&&<> / <a href={href({block,lot})}>{lot}</a></>}{employee&&<> / <a href={href({block,lot,employee})}>{employee}</a></>}{current&&<> / {current.name} / p. {page}</>}</nav>
 {lotList.error||docList.error||pageResult.error?<p role="alert">{lotList.error||docList.error||pageResult.error}</p>:null}
 {!doc?<section className="browse"><h2>{!block?'Blocchi':!lot?'Lotti':!employee?'Dipendenti':'Documenti'}</h2>
 {(!block?blocks.map(b=>[b,{block:b}]):!lot?lots.filter(l=>l.split('/')[0]===block).map(l=>[l,{block,lot:l}]):!employee?employees.map(e=>[e,{block,lot,employee:e}]):docs.filter(d=>(d.employee||'Non assegnato')===employee).map(d=>[d.name,{block,lot,employee,doc:d.id,page:Object.keys(d.pages||{}).map(Number).sort((a,b)=>a-b)[0]||1}])).map(([label,p],i)=><a key={i} href={href(p)} onClick={e=>{if(!e.ctrlKey&&!e.metaKey){e.preventDefault();navigate(p)}}}>{label}</a>)}</section>:<>
 <div className="toolbar"><button onClick={()=>move(-1)} disabled={index<=0}>‹</button><select value={page} onChange={e=>navigate({...route,page:+e.target.value})}>{pages.map(n=><option key={n} value={n}>{n} · {state(current.pages[n])}</option>)}</select><button disabled={index<0||index>=visible.length-1} onClick={()=>move(1)}>›</button>
 <select value={filter} onChange={e=>setFilter(e.target.value)}><option value="all">Tutti gli stati</option>{[...new Set(pages.map(n=>state(current.pages[n])))].map(s=><option key={s}>{s}</option>)}</select><button onClick={()=>{invalidateLot(lot);setRevision(r=>r+'!')}}>Aggiorna</button></div>
 <div className="thumbs">{visible.map(n=><button key={n} aria-current={page===n?'page':undefined} onClick={()=>navigate({...route,page:n})}><span className="thumb">{n}</span><small>{state(current.pages[n])}</small></button>)}</div>
 <div className="toolbar"><button onClick={()=>setShowLayers(v=>!v)}>Livelli</button><select aria-label="Modello semantico" value={semanticMode} onChange={e=>{setSemanticMode(e.target.value);setSelected(null)}}><option value="legacy">Legacy</option><option value="parsed" disabled={!data?.semantic?.parsed}>Parser</option><option value="effective" disabled={!data?.semantic?.effective}>Effettivo</option></select>{semanticMode!=='legacy'&&<select value={originFilter} aria-label="Provenienza" onChange={e=>setOriginFilter(e.target.value)}><option value="all">Tutte</option><option value="parser">Parser</option><option value="ai_integration">AI</option><option value="manual_integration">Manuale</option></select>}<b>{data?state(data.diagnostic||{}):'Caricamento…'}</b><label>Zoom {zoom}% <input type="range" min="50" max="200" value={zoom} onChange={e=>setZoom(+e.target.value)}/></label><label><input type="checkbox" checked={sync} onChange={e=>setSync(e.target.checked)}/> Scroll sincronizzato</label><button disabled={!data} onClick={()=>copy()}>Copia riferimento</button></div>
 <div className="workspace">
 {showLayers&&<aside><h3>Livelli</h3>{Object.entries(layers).map(([k,[name,color]])=><label key={k}><input type="checkbox" checked={!!enabled[k]} onChange={e=>setEnabled(v=>({...v,[k]:e.target.checked}))}/><i style={{background:color}}/>{name}</label>)}<hr/><p>Parser corrente: {provenance?.current?.parser_version||'—'}</p><p>Estratto: {data?.diagnostic?.parser_version||'—'}</p><p>Eventi: {data?.events?.length??'—'}</p>{semanticMode!=='legacy'&&<><p>{data?.semantic?.status} · {data?.semantic?.[semanticMode]?.quality?.effective_complete?'Completa':'Copertura non completa'}</p>{overlays.filter(o=>o.kind.startsWith('semantic_')&&enabled[o.kind]).map(o=><button key={o.id} onClick={()=>setSelected(o)}>{o.label} · {o.origin}{!o.bbox&&!o.point?' · senza posizione':''}</button>)}</>}</aside>}
 <section className="pane"><h3>Ricostruzione</h3><div className="scroll" ref={left} onScroll={()=>syncScroll(left.current,right.current)}><div className="sheet" style={{width:zoom+'%'}}><Reconstruction data={data} overlays={overlays} enabled={enabled} selected={selected} onSelect={setSelected}/></div></div></section>
 <section className="pane"><h3>PDF originale</h3><div className="scroll" ref={right} onScroll={()=>syncScroll(right.current,left.current)}><div className="sheet" style={{width:zoom+'%'}}>{pdf?<PdfCanvas key={pdfKey+page} pdf={pdf} page={page} data={data} overlays={overlays} enabled={enabled} selected={selected} onSelect={setSelected} allowOverlay={!!data?.source_sha256&&(!local||localVerified)&&(semanticMode==='legacy'||!!data?.semantic?.[semanticMode]?.layout_matches)}/>:<div className="missing">{pdfResult?.key===pdfKey&&pdfResult.error||(!data?'Caricamento…':(data.pdf||data.pdf_remote)?'Caricamento PDF…':'PDF non disponibile')}<input type="file" accept="application/pdf" onChange={e=>uploadPdf(e.target.files[0]||null)}/>{data?.source_link&&<a href={data.source_link} target="_blank" rel="noreferrer">Apri fonte Drive</a>}</div>}</div></div></section>
 </div>
 <footer><details><summary>Revisione manuale e annotazioni (separate dal parser)</summary><select value={annotation.status||''} onChange={e=>annotate({status:e.target.value})}><option value="">Non revisionata</option>{['COMPLETE','PARTIAL','UNRECOGNIZED','EMPTY_VALID'].map(s=><option key={s}>{s}</option>)}</select><textarea value={annotation.note||''} placeholder="Nota pagina (bozza locale)" onChange={e=>annotate({note:e.target.value})}/>
 <button disabled={saving||!data||(!annotation.note?.trim()&&!annotation.status)} onClick={publishPageReview}>Salva revisione nel progetto</button>
 <button disabled={saving||!legacyRecords.length} onClick={()=>persistNotes(legacyRecords,'Importazione completata; bozze originali conservate')}>Importa revisioni locali ({legacyRecords.length})</button>
 <button disabled={!pageNotes.length} onClick={()=>copyText(JSON.stringify({schema:'nursind.inspector.annotations.v1',annotations:pageNotes},null,2)).catch(e=>setMessage(e.message))}>Copia note pagina ({pageNotes.length})</button>
 <div style={{maxHeight:160,overflow:'auto'}}>{pageNotes.map(n=><p key={n.id}>#{n.number} · {n.reference.review_status||n.reference.label||n.reference.layer} · {n.note}{n.reference.parser_fingerprint&&n.reference.parser_fingerprint!==data?.diagnostic?.parser_fingerprint?' (versione precedente)':''}</p>)}</div></details>{message&&<span role="status">{message}</span>}</footer>
 {selected&&<dialog open className="event-dialog"><button onClick={()=>setSelected(null)}>Chiudi</button><h3>{selected.label}</h3><button onClick={()=>copy(selected)}>Copia riferimento</button><textarea value={elementNote} placeholder="Nota sull’entità" onChange={e=>setElementNote(e.target.value)}/><button disabled={saving||!data||!elementNote.trim()} onClick={publishElementNote}>Salva nota</button><pre>{JSON.stringify(selected.detail,null,2)}</pre></dialog>}
 </>}
 </div>
}
createRoot(document.getElementById('root')).render(<App/>);
