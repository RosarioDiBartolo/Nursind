import test from 'node:test';
import assert from 'node:assert/strict';
import { groupLots, lotLocation, describeProvenance } from '../src/catalog-view.js';

test('groups lots by block, retains full IDs and sorts naturally', () => {
  const groups = groupLots(['Blocco 10/LATINA/artifacts', 'Blocco 2/RAGUSA/artifacts', 'Blocco 2/LATINA/artifacts', 'VERONA/artifacts']);
  assert.deepEqual(groups.map(g => g.value), ['Blocco 2', 'Blocco 10', '.']);
  assert.deepEqual(groups[0].lots.map(l => l.label), ['LATINA', 'RAGUSA']);
  assert.equal(groups[0].lots[0].value, 'Blocco 2/LATINA/artifacts');
  assert.equal(groups[1].lots[0].value, 'Blocco 10/LATINA/artifacts');
  assert.deepEqual(lotLocation('VERONA/artifacts'), { block: '.', label: 'VERONA' });
  assert.deepEqual(lotLocation('Blocco 2/Area/LATINA/artifacts'), { block: 'Blocco 2', label: 'Area/LATINA' });
});

const engine = source_fingerprint => ({ source_fingerprint });
const current = { parser_version: '1.1.2', calendar_year: 2026, code_fingerprint: 'new',
  engines: { explicit_punches: engine('a'), column_punches: engine('b'), movement_list: engine('c') } };
const run = { ...current, code_fingerprint: 'old', status: 'complete' };

test('global fingerprint mismatch with unchanged engines remains obsolete, not a confirmed parser regression', () => {
  const info = describeProvenance({ current, run, status: 'obsolete' });
  assert.equal(info.status, 'obsolete');
  assert.equal(info.fingerprintOnly, true);
  assert.match(info.detail, /verificare le dipendenze/);
});
test('changed engines, version, calendar or missing engine hashes are not classified as fingerprint-only', () => {
  for (const old of [
    { ...run, parser_version: '1.1.1' },
    { ...run, calendar_year: 2025 },
    { ...run, engines: { ...run.engines, movement_list: engine('different') } },
    { ...run, engines: {} },
  ]) assert.equal(describeProvenance({ current, run: old, status: 'obsolete' }).fingerprintOnly, false);
});
test('server states are preserved even when fingerprints match', () => {
  for (const status of ['incomplete', 'mixed', 'publishing', 'legacy', 'stale', 'not_processed', 'current']) {
    assert.equal(describeProvenance({ current, run: current, status }).status, status);
  }
});
