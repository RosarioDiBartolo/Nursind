// Keep full catalog identifiers for requests; only shorten display labels.
export function lotLocation(id) {
  const parts = id.split('/').filter(Boolean);
  if (parts.length > 1 && parts.at(-1) === 'artifacts') parts.pop();
  return { block: parts.length > 1 ? parts[0] : '.', label: parts.slice(parts.length > 1 ? 1 : 0).join('/') || id };
}
export const blockLabel = block => block === '.' ? 'Senza blocco' : block;
const compare = (a, b) => a.localeCompare(b, 'it', { numeric: true, sensitivity: 'base' });
export function groupLots(ids) {
  const groups = new Map();
  for (const id of ids) {
    const { block, label } = lotLocation(id);
    if (!groups.has(block)) groups.set(block, []);
    groups.get(block).push({ value: id, label });
  }
  return [...groups].sort(([a], [b]) => compare(blockLabel(a), blockLabel(b))).map(([value, lots]) => ({
    value, label: blockLabel(value), lots: lots.sort((a, b) => compare(a.label, b.label) || compare(a.value, b.value))
  }));
}

export const versionLabel = status => ({
  current: 'Codice aggiornato', obsolete: 'Codice diverso', incomplete: 'Estrazione incompleta',
  mixed: 'Versioni miste', legacy: 'Provenienza non verificabile', stale: 'Generazione non allineata',
  not_processed: 'Non elaborato', publishing: 'Pubblicazione in corso'
})[status] || 'Non disponibile';

export const shortVersion = p => p ? ((p.parser_version || '—') + ' · ' + (p.code_fingerprint?.slice(0, 12) || '—')) : '—';

// The server remains authoritative. Matching engine files alone do not prove
// compatibility: shared parser dependencies are included in the global hash.
export function describeProvenance(provenance) {
  const status = provenance?.status;
  const current = provenance?.current, run = provenance?.run;
  const result = { status, title: versionLabel(status), detail: '', fingerprintOnly: false };
  if (status === 'current') return { ...result, title: 'Eventi compatibili col parser' };
  if (status !== 'obsolete') return result;
  result.title = 'Estrazione con codice diverso';
  if (!current || !run || !current.code_fingerprint || !run.code_fingerprint ||
      !current.parser_version || !run.parser_version || current.calendar_year == null || run.calendar_year == null) {
    return { ...result, detail: 'Provenienza incompleta: compatibilità da verificare.' };
  }
  if (current.parser_version !== run.parser_version || current.calendar_year !== run.calendar_year) {
    return { ...result, title: 'Versione o anno del parser cambiati', detail: 'Verificare la necessità di una nuova estrazione.' };
  }
  const names = Object.keys(current.engines || {});
  const previous = Object.keys(run.engines || {});
  const complete = names.length > 0 && names.length === previous.length &&
    names.every(name => current.engines[name]?.source_fingerprint && run.engines?.[name]?.source_fingerprint);
  const changed = complete ? names.filter(name => current.engines[name].source_fingerprint !== run.engines[name].source_fingerprint) : [];
  if (complete && changed.length) {
    return { ...result, title: 'Motori del parser modificati', detail: 'Motori diversi: ' + changed.join(', ') + '. Verificare una nuova estrazione.' };
  }
  if (complete && current.code_fingerprint !== run.code_fingerprint) {
    return { ...result, title: 'Impronta del codice diversa', fingerprintOnly: true,
      detail: 'Versione, anno e motori strutturali invariati. Il codice complessivo è cambiato; verificare le dipendenze prima di rigenerare.' };
  }
  return { ...result, detail: 'La compatibilità non è confermata. Verificare le modifiche al codice prima di rigenerare.' };
}
