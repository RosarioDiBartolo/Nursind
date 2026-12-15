import React,{useEffect,useRef} from 'react';

export function Overlay({overlays,layers,enabled,labels,selected,isSelected,onInspect,onContextMenu,notes,stats,w,h,reconstruction}){
  const svg=useRef(null)
  useEffect(()=>{
    if(!selected) return
    const node=svg.current?.querySelector('[data-active="true"]')
    const viewport=node?.closest('[data-document-scroll]')
    if(!viewport) return
    const box=node.getBoundingClientRect(), frame=viewport.getBoundingClientRect()
    viewport.scrollBy({top:box.top+box.height/2-frame.top-frame.height/2,
      left:box.left+box.width/2-frame.left-frame.width/2,behavior:'instant'})
  },[selected])
  const visible=overlays.filter(o=>(o.bbox||o.point)&&layers[o.kind]&&enabled[o.kind]);
  const markers=notes.filter(n=>n.reference.bbox&&n.reference.parser_fingerprint&&n.reference.parser_fingerprint===stats.parser_fingerprint);
  return <svg ref={svg} viewBox={'0 0 '+w+' '+h} preserveAspectRatio="none">
    {reconstruction&&overlays.filter(o=>o.kind==='words'&&o.bbox).map(o=><text key={o.id} x={o.bbox[0]} y={o.bbox[3]} fontSize={Math.max(3,o.bbox[3]-o.bbox[1])*.8} fill="#222">{o.label}</text>)}
    {visible.map(o=>{const active=isSelected(o)||(selected?.id===o.id&&selected?.kind===o.kind),boxes=o.boxes?.length?o.boxes:(o.bbox?[o.bbox]:[]),color=o.color||layers[o.kind][1];return <g key={o.kind+':'+o.id} data-active={active?'true':undefined} strokeDasharray={o.dashed||o.unverified?'3 2':undefined} onClick={()=>onInspect(o)} onContextMenu={onContextMenu ? e=>onContextMenu(e,o) : undefined}>{boxes.map(([x,y,x2,y2],i)=><rect key={i} x={x} y={y} width={x2-x} height={y2-y} fill={color} fillOpacity={active ? .40 : (o.opacity??.09)} stroke={color} strokeWidth={active?2:(o.weight??.65)}/>)}{o.point&&<circle cx={o.point[0]} cy={o.point[1]} r={active?4:2.5} fill={color} stroke={color} fillOpacity={active?1:(o.opacity??1)}/>} {labels&&o.bbox&&!['words','lines'].includes(o.kind)&&<text x={o.bbox[0]} y={o.bbox[1]-1} fontSize="6" fill={color}>{o.label}</text>}<title>{o.display_label||o.label}{o.priority_reason?' · '+o.priority_reason:''}{o.unverified?' · posizione AI non verificata':''}</title></g>})}
    {markers.map(n=><g key={n.id} pointerEvents="none"><circle cx={n.reference.bbox[0]} cy={n.reference.bbox[1]} r="6" fill="#1d4ed8"/><text x={n.reference.bbox[0]} y={n.reference.bbox[1]+2} textAnchor="middle" fill="white" fontSize="6">{n.number}</text></g>)}
  </svg>;
}
export function PageViews({mode,data,pdf,pdfAvailable,pdfError,onRetry,local,canvas,size,rendered,aligned,zoom,overlays,layers,enabled,labels,selected,isSelected,onInspect,actions,onUpload,notes,stats}){
  const reconstruction=useRef(null), original=useRef(null), syncing=useRef(null);
  function sync(source,target){if(mode!=='split'||!target.current)return;if(syncing.current===source.current){syncing.current=null;return}const a=source.current,b=target.current; if(!a)return;
    const top=a.scrollHeight>a.clientHeight?a.scrollTop/(a.scrollHeight-a.clientHeight)*(b.scrollHeight-b.clientHeight):0;
    const left=a.scrollWidth>a.clientWidth?a.scrollLeft/(a.scrollWidth-a.clientWidth)*(b.scrollWidth-b.clientWidth):0;
    if(Math.abs(b.scrollTop-top)<1&&Math.abs(b.scrollLeft-left)<1)return;
    syncing.current=b;b.scrollTop=top;b.scrollLeft=left;
  }
  if(!data)return <div className="grid flex-1 place-items-center text-slate-500">Seleziona un documento e una pagina.</div>;
  const w=data.width,h=data.height,props={overlays,layers,enabled,labels,selected,isSelected,onInspect,notes,stats,w,h};
  return <><div className="flex items-center gap-2 border-b border-slate-200 bg-white px-3 py-1"><span className="min-w-0 flex-1 truncate text-xs">{selected?(selected.display_label||selected.label):'Clicca una timbratura o un riquadro per ispezionarlo'}</span>{selected&&actions(selected)}</div><div className={'grid min-h-0 flex-1 '+(mode==='split'?'grid-cols-2':'grid-cols-1')}>
    {mode!=='pdf'&&<div className="flex min-h-0 min-w-0 flex-col border-r border-slate-200"><div className="border-b border-slate-200 bg-white px-3 py-2 font-semibold">Ricostruzione</div><div className="viewport" ref={reconstruction} onScroll={()=>sync(reconstruction,original)}>{w&&h?<div className="paper" style={{width:zoom*6.2,aspectRatio:w+'/'+h}}><Overlay {...props} reconstruction/></div>:<p className="notice">Coordinate della pagina non disponibili.</p>}</div></div>}
    {mode!=='reconstruction'&&<div className="flex min-h-0 min-w-0 flex-col"><div className="flex flex-wrap items-center justify-between gap-2 border-b border-slate-200 bg-white px-3 py-2"><b>PDF originale</b><label className="cursor-pointer rounded border border-slate-200 px-2 py-1">Carica PDF<input type="file" accept="application/pdf" className="sr-only" onChange={async e=>{const f=e.target.files?.[0];if(f)onUpload(await f.arrayBuffer());e.target.value=''}}/></label></div><div className="viewport" ref={original} onScroll={()=>sync(original,reconstruction)}>
      {pdfError?<div className="mx-auto max-w-xs rounded-lg border border-amber-200 bg-white p-4"><b>Impossibile recuperare il PDF</b><p className="my-2 text-slate-500">{pdfError.includes('409')?'Il PDF su Drive non coincide con il sorgente estratto.':pdfError+' — controlla le credenziali Drive del server.'}</p><button onClick={onRetry}>Riprova</button>{data.source_link&&<a className="ml-2" href={data.source_link} target="_blank" rel="noreferrer">Apri fonte</a>}</div>:!pdfAvailable&&!local?<div className="mx-auto max-w-xs rounded-lg border border-slate-200 bg-white p-4"><b>PDF sorgente non disponibile</b><p className="my-2 text-slate-500">Carica il PDF esatto per confrontarlo con la ricostruzione.</p>{data.source_link&&<a href={data.source_link} target="_blank" rel="noreferrer">Apri fonte</a>}</div>:<>{!rendered&&<p className="notice">{data.pdf_remote&&!data.pdf&&!local?"Recupero PDF da Google Drive…":"Caricamento PDF…"}</p>}{data.pdf_remote&&!data.pdf&&!local&&!data.pdf_hash_available&&<p className="notice">Sorgente identificato tramite ID Drive; hash originale non disponibile.</p>}<div className="paper" style={{width:zoom*6.2,aspectRatio:size?size.width+'/'+size.height:w&&h?w+'/'+h:'0.707'}}><canvas ref={canvas}/>{pdf&&rendered&&aligned&&<Overlay {...props}/>}</div>{pdf&&rendered&&!aligned&&<p className="notice">Dimensioni incompatibili: overlay disattivati.</p>}</>}
    </div></div>}
  </div></>;
}
