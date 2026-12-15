import React from 'react'
import { Slot } from 'radix-ui'
import { Tabs } from '@animate-ui/react/primitives/radix-ui'

// Local shadcn/ui button and tabs variants, adapted to the Inspector palette.
export function Button({ asChild, primary, className='', ...props }) {
  const Component = asChild ? Slot.Root : 'button'
  return <Component data-slot="button" className={'inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md text-sm font-medium transition-colors disabled:pointer-events-none disabled:opacity-50 h-9 px-3 shadow-xs ' +
    (primary ? 'bg-teal-700 text-white hover:bg-teal-800 ' : 'border border-slate-200 bg-white hover:bg-slate-100 ') + className} {...props}/>
}

export function Switcher({value, onChange, options, label}) {
  return <Tabs.Root value={value} onValueChange={onChange}>
    <Tabs.List aria-label={label} data-slot="tabs-list" className="inline-flex flex-wrap items-center rounded-lg bg-slate-100 p-1 text-slate-600">
      {options.map(([id,text]) => <Tabs.Trigger key={id} value={id} data-slot="tabs-trigger"
        className="rounded-md px-3 py-1.5 font-medium text-xs data-[state=active]:shadow-sm data-[state=active]:bg-white data-[state=active]:text-teal-800">{text}</Tabs.Trigger>)}
    </Tabs.List>
  </Tabs.Root>
}

const labels = { missing_day:'Giorno mancante', missing_period:'Periodo mancante',
  missing_direction:'Verso mancante', ambiguous_period:'Periodo ambiguo',
  not_in_effective:'Non rappresentata in Effective', extraction_error:'Errore di estrazione',
  review_pending:'Revisione da completare', source_mismatch:'Sorgente non coerente', ambiguous:'Associazione ambigua', global_conflict:'Conflitto globale', unresolved:'Non risolta',
  skipped:'Pagina ignorata', protected:'Dato protetto', added:'Aggiunta', confirmed:'Confermata', updated:'Aggiornata' }
export const label = key => labels[key] || key?.replaceAll('_',' ')
export function Issues({items}) {
  return <div className="flex flex-wrap gap-1">{items.map(i => <span key={i.source+i.kind}
    className="inline-flex items-center rounded-md bg-amber-50 px-2 py-1 text-xs text-amber-900 ring-1 ring-amber-200/60 ring-inset">
    {label(i.kind)} · {i.count}</span>)}</div>
}
