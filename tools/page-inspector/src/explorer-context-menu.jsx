import React, { useEffect, useRef } from 'react'
import { createPortal } from 'react-dom'

export function ItemContextMenu({menu,close,actions}) {
  const ref=useRef(null)
  useEffect(()=>{
    const node=ref.current
    if(!node) return
    const box=node.getBoundingClientRect()
    node.style.left=Math.max(4,Math.min(menu.x,window.innerWidth-box.width-4))+'px'
    node.style.top=Math.max(4,Math.min(menu.y,window.innerHeight-box.height-4))+'px'
    node.querySelector('button')?.focus({preventScroll:true})
    const outside=e=>{if(!node.contains(e.target)) close()}
    const resize=()=>close()
    document.addEventListener('pointerdown',outside)
    window.addEventListener('resize',resize)
    return ()=>{document.removeEventListener('pointerdown',outside);window.removeEventListener('resize',resize)}
  },[menu])
  return createPortal(<div ref={ref} role="menu" aria-label="Azioni elemento"
    className="fixed z-50 min-w-56 max-w-[calc(100vw-8px)] rounded-lg border border-slate-200 bg-white p-1 text-sm shadow-xl"
    style={{left:menu.x,top:menu.y}} onContextMenu={e=>e.preventDefault()}
    onKeyDown={e=>{
      if(e.key==='Escape'||e.key==='Tab'){if(e.key==='Escape')e.preventDefault();e.stopPropagation();close();menu.trigger?.focus?.({preventScroll:true});return}
      if(!['ArrowDown','ArrowUp','Home','End'].includes(e.key))return
      e.preventDefault();e.stopPropagation()
      const buttons=[...ref.current.querySelectorAll('button')]
      const index=buttons.indexOf(document.activeElement)
      buttons[e.key==='Home'?0:e.key==='End'?buttons.length-1:(index+(e.key==='ArrowDown'?1:-1)+buttons.length)%buttons.length]?.focus()
    }}>
    <div className="max-w-64 truncate px-3 py-1 text-xs text-slate-500">{menu.item.label || 'Elemento'}</div>
    {actions.map(([label,action])=><button type="button" role="menuitem" key={label}
      className="block w-full rounded px-3 py-2 text-left hover:bg-teal-50 focus:bg-teal-50 focus:outline-none"
      onClick={()=>{close();action();menu.trigger?.focus?.({preventScroll:true})}}>{label}</button>)}
  </div>,document.body)
}
