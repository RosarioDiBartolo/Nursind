import React, {useEffect,useId,useState} from 'react';
import {Accordion,Collapsible,DropdownMenu,Dialog,Tabs,Checkbox} from '@animate-ui/react/primitives/radix-ui';

export function AccordionSection({title,defaultOpen=false,children}){
  return <Accordion.Root type="single" collapsible defaultValue={defaultOpen?'content':undefined} className="border-b border-slate-200 pb-2">
    <Accordion.Item value="content"><Accordion.Header><Accordion.Trigger className="group flex w-full items-center justify-between border-0 bg-transparent font-semibold">{title}<span aria-hidden className="transition-transform group-data-[state=open]:rotate-180">⌄</span></Accordion.Trigger></Accordion.Header>
      <Accordion.Content className="grid gap-2 pt-2">{children}</Accordion.Content>
    </Accordion.Item>
  </Accordion.Root>;
}
export function Disclosure({title,defaultOpen=false,children}){
  return <Collapsible.Root defaultOpen={defaultOpen}><Collapsible.Trigger className="group flex w-full items-center justify-between border-0 bg-transparent text-xs font-medium">{title}<span aria-hidden className="transition-transform group-data-[state=open]:rotate-180">⌄</span></Collapsible.Trigger><Collapsible.Content className="grid gap-2 pt-1">{children}</Collapsible.Content></Collapsible.Root>;
}
export function SearchPicker({label,value,options,onChange}){
  const id=useId(), [query,setQuery]=useState(''), [open,setOpen]=useState(false);
  const selected=options.find(o=>o.value===value);
  const results=options.filter(o=>(o.label+' '+o.detail).toLowerCase().includes(query.toLowerCase()));
  function choose(o){onChange(o.value);setQuery('');setOpen(false);}
  return <div className="relative">
    <input aria-label={label} role="combobox" aria-autocomplete="list" aria-expanded={open} aria-controls={id} disabled={!options.length} value={open?query:selected?.label||''} placeholder={selected?.label||'Cerca '+label.toLowerCase()} onFocus={()=>{setQuery('');setOpen(true)}} onChange={e=>{setQuery(e.target.value);setOpen(true)}} onBlur={()=>setOpen(false)} onKeyDown={e=>{if(e.key==='Escape'){setOpen(false);e.currentTarget.blur()}if(e.key==='Enter'&&results.length){e.preventDefault();choose(results.find(o=>o.label===query)||results[0]);e.currentTarget.blur()}}} className="w-full"/>
    {open&&<div id={id} role="listbox" className="absolute z-30 mt-1 max-h-56 w-full overflow-auto rounded-md border border-slate-200 bg-white p-1 shadow-lg">{results.map(o=><div key={o.value} role="option" aria-selected={o.value===value} className="cursor-pointer rounded p-2 hover:bg-blue-50" onMouseDown={e=>e.preventDefault()} onClick={()=>choose(o)}><b className="block break-words">{o.label}</b><small>{o.detail}</small></div>)}{!results.length&&<small className="p-2">Nessun risultato</small>}</div>}
  </div>;
}
export function ViewMode({value,onChange}){
  return <Tabs.Root value={value} onValueChange={onChange}><Tabs.List aria-label="Vista documento" className="flex rounded-lg bg-slate-100 p-1">{[['reconstruction','Ricostruzione'],['pdf','PDF'],['split','Affiancati']].map(([v,label])=><Tabs.Trigger key={v} value={v} className="rounded-md border-0 bg-transparent px-2 py-1 text-xs data-[state=active]:bg-white data-[state=active]:shadow-sm">{label}</Tabs.Trigger>)}</Tabs.List></Tabs.Root>;
}
export function EvidenceMenu({onCopy,onSelect,onNote,selected}){
  return <DropdownMenu.Root><DropdownMenu.Trigger aria-label="Azioni evidenza" className="shrink-0 border-0 bg-transparent px-2 py-1">⋯</DropdownMenu.Trigger><DropdownMenu.Portal><DropdownMenu.Content sideOffset={4} align="end" className="z-50 min-w-44 rounded-md border border-slate-200 bg-white p-1 shadow-lg">{[[onCopy,'Copia riferimento'],[onSelect,selected?'Rimuovi dalla selezione':'Aggiungi alla selezione'],[onNote,'Aggiungi nota']].map(([fn,label])=><DropdownMenu.Item key={label} onSelect={fn} className="cursor-pointer rounded px-2 py-2 text-sm outline-none data-[highlighted]:bg-blue-50">{label}</DropdownMenu.Item>)}</DropdownMenu.Content></DropdownMenu.Portal></DropdownMenu.Root>;
}
export function NoteDialog({target,onClose,onSave,status,saving}){
  const [note,setNote]=useState('');
  useEffect(()=>setNote(''),[target]);
  return <Dialog.Root open={!!target} onOpenChange={v=>{if(!v)onClose()}}><Dialog.Portal><Dialog.Overlay className="fixed inset-0 z-50 bg-slate-950/40"/><Dialog.Content className="fixed top-1/2 left-1/2 z-50 w-[min(90vw,440px)] -translate-x-1/2 -translate-y-1/2 rounded-xl bg-white p-5 shadow-xl"><Dialog.Title className="text-base font-semibold">Aggiungi nota</Dialog.Title><Dialog.Description className="mt-1 text-sm text-slate-500">{target?.label}</Dialog.Description><textarea autoFocus value={note} onChange={e=>setNote(e.target.value)} rows={4} className="my-3 w-full rounded-md border border-slate-300 p-2" placeholder="Descrivi l’anomalia…"/>{status&&<small>{status}</small>}<div className="flex justify-end gap-2"><Dialog.Close>Annulla</Dialog.Close><button disabled={!note.trim()||saving} onClick={()=>onSave(note)}>{saving?"Salvataggio…":"Salva nota"}</button></div></Dialog.Content></Dialog.Portal></Dialog.Root>;
}

export function LayerCheckbox({label,checked,disabled,onChange}){
  return <Checkbox.Root aria-label={label} checked={checked} disabled={disabled} onCheckedChange={v=>onChange(v===true)} className="grid size-4 shrink-0 place-items-center rounded border border-slate-400 bg-white p-0 data-[state=checked]:border-blue-600 data-[state=checked]:bg-blue-600 data-[state=checked]:text-white"><Checkbox.Indicator>✓</Checkbox.Indicator></Checkbox.Root>;
}
export function EvidenceRow({active,onInspect,menu,children}){
  return <div className={'flex min-w-0 items-center rounded-md border border-slate-200 '+(active?'bg-blue-50':'bg-white')}><button className="min-w-0 flex-1 break-all border-0 bg-transparent" onClick={onInspect}>{children}</button>{menu}</div>;
}
