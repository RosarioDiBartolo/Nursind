import csv
import json
import subprocess
import sys
import time
import logging
from pathlib import Path

from core.events.extraction.writers import EVENT_COLUMNS, PAGE_COLUMNS
from core.pipeline.fingerprints import file_digest, fingerprint
from core.semantic.generation_storage import PROTOCOL, RECEIPT
from core.semantic.publication import parser_input_digests
from core.semantic.run_diagnostic import diagnose
from core.semantic import run_diagnostic_data
from core.pipeline.progress import progress_operation


def _csv(path, fields, rows):
    with path.open('w', encoding='utf-8', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def _publish(run, lot, ident, states, events, gaps=(), documentary_states=None):
    root = run / lot / 'artifacts'
    base = root / 'parsed'
    folder = base / 'generations' / ident
    folder.mkdir(parents=True)
    _csv(folder / 'pages.csv', PAGE_COLUMNS,
         [dict(source_file_id='file', page_no=i, quality_state=s,
               documentary_state=documentary_states[i-1] if documentary_states else '', page_kind='events_table',
               decision='parsed', decision_reason='parsed', quality_reasons='unmatched_punch_candidates',
               source_employee='Sensitive Name', review_required=str(s in {'UNRECOGNIZED', 'REVIEW_REQUIRED'}),
               rows_considered=30, events_extracted=1) for i,s in enumerate(states, 1)])
    _csv(folder / 'events.csv', EVENT_COLUMNS,
         [dict(source_file_id='file', source_page_no=page, event_ts=time, event_kind=kind,
               source_origin='parser', source_employee='Sensitive Name') for page,time,kind in events])
    (folder / 'gap_summary.json').write_text('{}', encoding='utf-8')
    (folder / 'gap_report.jsonl').write_text(''.join(json.dumps(g) + '\n' for g in gaps), encoding='utf-8')
    receipt = {'generation': ident, 'files': {p.name:file_digest(p) for p in folder.iterdir()}}
    (folder / RECEIPT).write_text(json.dumps(receipt), encoding='utf-8')
    manifest = dict(generation=ident, stage='parsed', publication_protocol=PROTOCOL,
                    parser_revision=fingerprint(parser_input_digests(root / 'events')))
    (base / 'run_manifest.json').write_text(json.dumps(manifest), encoding='utf-8')
    return folder


def test_summary_and_baseline_compare(tmp_path):
    run = tmp_path / 'block'
    punch = (1, '2026-01-01 08:00:00', 'E')
    _publish(run, 'lot', 'a'*64, ['UNRECOGNIZED', 'COMPLETE'], [punch, punch],
             [dict(status='OPEN', type='unresolved_event', reason='missing_event')])
    before = diagnose(run, stage='parsed')
    assert before['total']['parsed']['metrics']['ready_events'] == 2
    assert before['total']['parsed']['metrics']['page_states']['UNRECOGNIZED'] == 1
    _publish(run, 'lot', 'b'*64, ['EMPTY_VALID', 'COMPLETE', 'PARTIAL'],
             [punch, (3, '2026-01-01 12:00:00', 'U')])
    result = diagnose(run, stage='parsed', baseline=before['report'])
    comparison = result['total']['parsed']['comparison']
    assert comparison['page_transitions'] == {'UNRECOGNIZED->EMPTY_VALID':1, 'COMPLETE->COMPLETE':1, 'NEW->PARTIAL':1}
    assert (comparison['events_added'], comparison['events_removed'], comparison['events_unchanged']) == (1, 1, 1)
    assert comparison['open_gaps_delta'] == -1
    assert comparison['unrecognized_to_closed'] == 1
    assert comparison['closed_to_open'] == 0
    assert comparison == diagnose(run, stage='parsed', previous=True)['total']['parsed']['comparison']
    assert 'Sensitive Name' not in Path(result['report']).read_text(encoding='utf-8')
    assert result['lots']['lot']['stages']['parsed']['freshness'] == 'current'


def test_diagnostic_distinguishes_documentary_and_functional_states(tmp_path):
    run = tmp_path / 'block'
    _publish(run, 'old', 'a'*64, ['UNRECOGNIZED'], [])
    _publish(run, 'new', 'b'*64, ['READY', 'REVIEW_REQUIRED', 'EXCLUDED'], [],
             documentary_states=['EMPTY_VALID', 'COMPLETE', 'NON_ATTENDANCE'])
    result = diagnose(run, stage='parsed')
    metrics = result['total']['parsed']['metrics']
    assert metrics['documentary_states'] == dict(UNRECOGNIZED=1, EMPTY_VALID=1, COMPLETE=1, NON_ATTENDANCE=1)
    assert metrics['functional_states'] == dict(READY=1, REVIEW_REQUIRED=1, EXCLUDED=1)
    assert metrics['closed_pages'] == 2
    assert metrics['pages'] == 4


def test_partial_error_and_pending_publication(tmp_path):
    run = tmp_path / 'block'
    good = _publish(run, 'good', 'a'*64, ['COMPLETE'], [])
    bad = _publish(run, 'bad', 'b'*64, ['COMPLETE'], [])
    (good.parent.parent / '.parse-pending.json').write_text('{}', encoding='utf-8')
    (bad / 'pages.csv').write_text('corrupt', encoding='utf-8')
    result = diagnose(run, stage='parsed')
    assert result['status'] == 'partial'
    assert result['total']['parsed']['published_lots'] == 1
    assert result['total']['parsed']['failed_lots'] == 1
    assert result['lots']['good']['stages']['parsed']['freshness'] == 'pending'
    assert result['lots']['bad']['stages']['parsed']['status'] == 'error'


def test_v2_summary_before_delivery_priorities(tmp_path):
    run = tmp_path / 'block'
    ident = 'a'*64
    folder = _publish(run, 'lot', ident, ['COMPLETE'], [])
    summary = folder / 'gap_summary.json'
    summary.write_text(json.dumps(dict(schema_version=2, stage='parsed', generation=ident,
                                      gap_states={}, categories={}, priorities={},
                                      delivery={'gaps':0}, event_coverage={'pages':1})), encoding='utf-8')
    receipt = folder / RECEIPT
    info = json.loads(receipt.read_text(encoding='utf-8'))
    info['files'][summary.name] = file_digest(summary)
    receipt.write_text(json.dumps(info), encoding='utf-8')
    result = diagnose(run, stage='parsed')
    metrics = result['total']['parsed']['metrics']
    assert result['status'] == 'success'
    assert metrics['lots_with_published_v2_summary'] == 1
    assert metrics['published_delivery']['gaps'] == 0
    assert 'delivery_priorities' not in metrics


def test_cli_default_verbose_and_json(tmp_path):
    run = tmp_path / 'block'
    _publish(run, 'lot', 'a'*64, ['READY'], [], documentary_states=['EMPTY_VALID'])
    script = Path(__file__).resolve().parents[1] / 'src/scripts/diagnose.py'
    command = [sys.executable, str(script), '--run', str(run), '--lot', 'lot', '--stage', 'parsed']
    for mode in ([], ['--verbose'], ['--json']):
        proc = subprocess.run(command + mode, capture_output=True, text=True, check=True)
        assert 'INFO' in proc.stderr and 'stato=success' in proc.stderr
        if mode == ['--json']:
            data = json.loads(proc.stdout)
            assert data['total']['parsed']['metrics']['pages'] == 1
            assert data['total']['parsed']['metrics']['functional_states'] == {'READY':1}
            assert data['total']['parsed']['metrics']['documentary_states'] == {'EMPTY_VALID':1}
            assert Path(data['report']).exists()
        else:
            assert 'pagine=1' in proc.stdout and 'Report:' in proc.stdout
            assert 'READY=1' in proc.stdout and 'empty=1' in proc.stdout
            assert 'quality_reasons_by_state' not in proc.stdout


def test_stalled_read_logs_heartbeat(tmp_path, monkeypatch, caplog):
    run = tmp_path / 'block'
    _publish(run, 'lot', 'a'*64, ['COMPLETE'], [])
    original = run_diagnostic_data.GenerationFiles.checked

    def slow_check(self, name):
        if name == 'pages.csv':
            time.sleep(.10)
        return original(self, name)

    monkeypatch.setattr(run_diagnostic_data.GenerationFiles, 'checked', slow_check)
    monkeypatch.setattr(run_diagnostic_data, 'progress_operation',
                        lambda stage: progress_operation(stage, interval=.02))
    with caplog.at_level(logging.INFO):
        assert diagnose(run, stage='parsed')['status'] == 'success'
    assert any('Lettura parsed/pages.csv' in r.message and 'heartbeat' in r.message
               and 'nessun elemento completato' in r.message for r in caplog.records)
    assert any('report=' in r.message and 'stato=success' in r.message for r in caplog.records)
