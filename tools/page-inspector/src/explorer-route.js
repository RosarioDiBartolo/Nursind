export function routeFor(pathname, search, lots) {
  const path = pathname.split('/').slice(2).filter(Boolean).map(decodeURIComponent)
  if (path.some(x => /[/\\]/.test(x) || x === '..')) throw Error('Percorso non valido')
  const query = Object.fromEntries(new URLSearchParams(search))
  // Old links resolve the current publication; hashes are only internal read tokens.
  delete query.generation
  const key = id => id.replace(/\/artifacts$/, '')
  const marker = path.lastIndexOf('artifacts')
  const scope = path.slice(0, marker < 0 ? path.length : marker).join('/')
  const lot = lots.find(id => key(id) === scope)
  const [stage, view, doc, pages, number, ...rest] = marker < 0 ? [] : path.slice(marker + 1)
  if (marker >= 0 && (!lot || !['parsed','effective'].includes(stage) || rest.length ||
      (view === 'docs' ? (!doc || pages !== 'pages' || !/^[1-9]\d*$/.test(number)) :
        (view && view !== 'to-review') || doc))) throw Error('Risorsa non disponibile')
  const block = path[0]
  if (block && !lot && (path.length > 1 || !lots.some(id => id.startsWith(block+'/'))))
    throw Error('Lotto non trovato')
  return { scope, block, lot, stage, view, doc, number, query }
}

export function link(scope='', stage, row, query={}, review=false) {
  const path = ['runs', ...scope.split('/').filter(Boolean)]
  if (stage) path.push('artifacts', stage)
  if (row) path.push('docs', row.doc, 'pages', row.page)
  else if (review) path.push('to-review')
  const params = new URLSearchParams(Object.entries(query).filter(([k,v]) => k !== 'generation' && v != null && v !== ''))
  return '/' + path.map(encodeURIComponent).join('/') + (params.size ? '?' + params : '')
}
