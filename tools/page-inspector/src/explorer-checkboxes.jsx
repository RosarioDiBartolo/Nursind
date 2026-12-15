import React from 'react'
import { categories,eventLevels,gapLevels,filterCounts,toggleGroup } from './explorer-priorities'

function Check({checked,mixed=false,onChange,children}) {
  return <label className="flex items-center gap-2 text-xs cursor-pointer select-none">
    <input type="checkbox" className="size-4 accent-teal-700" checked={checked}
      ref={node=>{if(node)node.indeterminate=mixed}} onChange={e=>onChange(e.target.checked)}/>
    {children}
  </label>
}
export function DisplayChecks({groups,filters,change,mode}) {
  const counts=filterCounts(groups)
  const events=mode==='parsed'?['parser']:eventLevels
  function section(title,keys) {
    const checked=keys.every(k=>filters[k]), some=keys.some(k=>filters[k])
    return <fieldset className="min-w-0 space-y-2 rounded-md border border-slate-200 p-2">
      <Check checked={checked} mixed={some&&!checked} onChange={v=>change(toggleGroup(filters,keys,v))}>
        <strong>{title}</strong><span className="ml-auto text-slate-500 tabular-nums">{keys.reduce((n,k)=>n+counts[k],0)}</span>
      </Check>
      <div className="pl-4 space-y-1">
        {keys.map(k=><Check key={k} checked={!!filters[k]} onChange={v=>change({...filters,[k]:v})}>
          <span className="size-2 rounded-full shrink-0" style={{backgroundColor:categories[k][1]}}/>
          <span>{categories[k][0]}</span><span className="ml-auto text-slate-500 tabular-nums">{counts[k]}</span>
        </Check>)}
      </div>
    </fieldset>
  }
  return <div className="space-y-2">
    {section('Timbrature',events)}
    {section('Problematiche / Lacune',gapLevels)}
  </div>
}
