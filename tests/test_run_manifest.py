"""The operational manifest contract and lossless block migration."""
import json
from pathlib import Path
import subprocess
import sys

import pytest
from conftest import declare_lot
from core.config import load_lot_config, load_pipeline_config
from core.manifest_migration import migrate
from core.run_manifest import discover, select_lots
from core.tools.consegna.plan import discover as delivery_groups
from core.workspace.discovery import discover_lots


def test_manifest_scope_and_deep_override(tmp_path):
    root = declare_lot(tmp_path, 'City/part', 'source', delivery_group='City', counting_rule='M P N')
    declare_lot(tmp_path, 'Other', 'other')
    config = tmp_path / 'config.json'
    config.write_text(json.dumps({'steps': {'extract_documents': {'extract_workers': 4,
        'ocr': {'enabled': True, 'threads': 1}}}, 'overrides': {'City/part': {
        'extract_documents': {'ocr': {'threads': 2}}}}}))
    # Stray artifact folders and obsolete configs are not declared lots.
    (tmp_path/'stray/artifacts/events').mkdir(parents=True)
    (tmp_path/'stray/pipeline.json').write_text('{}')
    (tmp_path/'review/fake/artifacts/events').mkdir(parents=True)
    assert set(discover(tmp_path)) == {'City/part', 'Other'}
    assert set(select_lots(tmp_path)) == {'City/part', 'Other'}
    assert set(discover_lots(tmp_path)) == {'City/part/artifacts', 'Other/artifacts'}
    assert not root.exists()
    resolved = load_lot_config(root.parent)
    assert resolved.paths.pipeline_root == root
    assert resolved.drive_root_id == 'source'
    assert resolved.config_path == config
    assert resolved.step('extract_documents') == {'extract_workers': 4, 'ocr': {'enabled': True, 'threads': 2}}
    assert load_lot_config(tmp_path/'Other').step('extract_documents')['ocr']['threads'] == 1
    with pytest.raises(ValueError):
        select_lots(tmp_path, 'stray')
    with pytest.raises(ValueError):
        select_lots(tmp_path, '../escape')


def legacy_block(block):
    rows = []
    for key, workers in [('City/one', 4), ('City/two', 2)]:
        folder = block / key
        folder.mkdir(parents=True)
        path = folder / 'pipeline.json'
        path.write_text(json.dumps({'pipeline': {'name': key, 'base_output_dir': 'artifacts'},
            'drive': {'root_id': key}, 'steps': {'scan': {'workers': 8},
            'extract_documents': {'extract_workers': workers, 'ocr': {'enabled': True}}}}))
        (folder/'artifacts').mkdir()
        (folder/'artifacts/keep.txt').write_text('preserve')
        rows.append({'config': f'{key}/pipeline.json', 'artifacts': f'{key}/artifacts',
                     'gruppo': 'City', 'criterio': 'M P N'})
    (block/'indice.json').write_text(json.dumps({'runs': rows}))
    return rows


def test_migration_verifies_exact_settings_and_delivery_before_removing(tmp_path):
    rows = legacy_block(tmp_path)
    old = [load_pipeline_config(tmp_path / row['config']) for row in rows]
    result = migrate(tmp_path)
    assert result['status'] == 'planned' and not (tmp_path/'config.json').exists()
    assert (tmp_path/'indice.json').exists()
    result = migrate(tmp_path, apply=True)
    assert result['status'] == 'success' and result['lots'] == 2 and result['overrides'] == 1
    assert not (tmp_path/'indice.json').exists()
    assert Path(result['inventory']).exists()
    assert not list(tmp_path.rglob('pipeline.json'))
    for config in old:
        new = load_lot_config(config.paths.pipeline_root.parent)
        assert (new.name, new.paths, new.steps, new.drive_root_id) == (config.name, config.paths, config.steps, config.drive_root_id)
        assert (new.paths.pipeline_root/'keep.txt').read_text() == 'preserve'
    group, = delivery_groups(tmp_path)
    assert group.name == 'City' and group.rule == 'M P N' and len(group.roots) == 2


def test_failed_migration_preserves_existing_files(tmp_path):
    rows = legacy_block(tmp_path)
    config = tmp_path/rows[1]['config']
    raw = json.loads(config.read_text())
    raw['pipeline']['base_output_dir'] = '../wrong'
    config.write_text(json.dumps(raw))
    with pytest.raises(ValueError, match='canonico'):
        migrate(tmp_path, apply=True)
    assert (tmp_path/'indice.json').exists() and config.exists()
    assert not (tmp_path/'manifest.json').exists()


@pytest.mark.parametrize('flags', [[], ['--verbose'], ['--json']])
def test_migration_cli_output(tmp_path, flags):
    legacy_block(tmp_path)
    script = Path(__file__).resolve().parents[1]/'src/scripts/migrate_manifests.py'
    result = subprocess.run([sys.executable, str(script), '--run', str(tmp_path), *flags],
                            capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stderr
    assert 'INFO' in result.stderr and 'stato=success' in result.stderr
    assert len(result.stdout.splitlines()) == 1
    if '--json' in flags:
        assert json.loads(result.stdout)['lots'] == 2
    else:
        assert 'lotti=2' in result.stdout
