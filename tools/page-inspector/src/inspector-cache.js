const entries = new Map();
const LIMIT = 160;
export function apiUrl(endpoint, params = {}) {
  return '/api/' + endpoint + '?' + new URLSearchParams(params);
}
export function cached(endpoint, params = {}, revision = '', ttl = 60000) {
  const key = JSON.stringify([endpoint, params, revision]);
  const old = entries.get(key);
  if (old && (old.pending || Date.now() - old.time < ttl)) {
    entries.delete(key); entries.set(key, old); return old.promise;
  }
  const entry = {pending:true,time:Date.now()};
  entry.promise = fetch(apiUrl(endpoint, params), {cache:'no-store'}).then(r => {
    if (!r.ok) throw Error(endpoint + ': ' + r.status);
    return r.json();
  }).then(value => {entry.pending=false;entry.time=Date.now();return value;}, error => {
    if(entries.get(key)===entry)entries.delete(key);throw error;
  });
  entries.set(key,entry);
  for (const [k,v] of entries) {
    if(entries.size<=LIMIT)break;
    if(!v.pending)entries.delete(k);
  }
  return entry.promise;
}
export function invalidateLot(lot) {
  for(const key of entries.keys())if(JSON.parse(key)[1].lot===lot)entries.delete(key);
}
