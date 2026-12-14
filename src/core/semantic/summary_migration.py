"""Prepare verified replacements of active generations under the parser lease."""
from shutil import copyfile

from core.drive.io_json import load_json, write_json
from core.pipeline.completion import track_progress
from core.pipeline.progress import current_operation
from core.semantic.downstream import FILTERED_FILES
from core.semantic.gap_summary import FIELDS, VERSION, payload
from core.semantic.delivery_gaps import revision
from core.semantic.generation_storage import generation_identity, publish_generation, receipt_files, verify_generation
from core.semantic.publication import expected_files, generation, manifest, published_summary
from core.semantic.source import _source_record, current_parsed, source_receipt


def _prepare(root, old, new, checks, summary=None):
    stage = old['stage']
    source = generation(root, stage, old)
    unchanged = {name:digest for name, digest in checks.items() if name != 'gap_summary.json'}

    def build(out):
        for name in track_progress(sorted(unchanged), total=len(unchanged), stage=f'{stage} | riuso file'):
            target = out / name
            target.parent.mkdir(exist_ok=True, parents=True)
            copyfile(source / name, target)
        if summary is not None:
            write_json(str(out/'gap_summary.json'), summary)
        return unchanged

    publish_generation(root, stage, new, checks, build, activate=False)
    folder = generation(root, stage, new)
    actual = receipt_files(folder, new, checks)
    if any(actual[name] != digest for name, digest in unchanged.items()):
        raise ValueError('File riusati differenti dalla generazione attiva')


def _upgrade(root, old, parsed=None):
    stage = old['stage']
    current_operation().phase(f'{stage} | verifica generazione attiva')
    folder = generation(root, stage, old)
    checks = verify_generation(folder, old, expected_files(old))
    report = load_json(str(folder/'merge_report.json')) if parsed else None
    metadata = {k:v for k,v in old.items() if k not in
                ('schema_version','stage','generation','document_hashes','publication_protocol')}
    def identity():
        return generation_identity([stage, old['document_hashes'], metadata, report])
    if identity() != old['generation']:
        raise ValueError('Identità della generazione non valida')
    metadata['gap_summary_version'] = VERSION
    metadata['delivery_revision'] = revision(root)
    if parsed:
        metadata['parsed_generation'] = parsed['generation']
    new = dict(old, **metadata, generation=identity())
    summary = published_summary(root, old)
    if new == old:
        return old, summary
    summary = payload(new, {k:summary[k] for k in (*FIELDS, 'delivery_files')}, report, parsed)
    _prepare(root, old, new, checks, summary)
    if stage == 'parsed':
        record = _source_record(root, old)
        if record:
            write_json(str(source_receipt(root, new)), dict(record, generation=new['generation']))
    return new, summary


def migrate_active(root):
    old = dict(parsed=current_parsed(root), effective=manifest(root, 'effective'))
    if old['effective']['parsed_generation'] != old['parsed']['generation']:
        raise ValueError('Effective e Parsed disallineati, attendere il merge')
    new, reports = {}, {}
    new['parsed'], reports['parsed'] = _upgrade(root, old['parsed'])
    new['effective'], reports['effective'] = _upgrade(root, old['effective'], reports['parsed'])
    if new['effective'] != old['effective'] and (root/'filtered/run_manifest.json').exists():
        filtered = manifest(root, 'filtered')
        if filtered['effective_generation'] == old['effective']['generation']:
            old['filtered'] = filtered
            checks = verify_generation(generation(root, 'filtered', filtered), filtered, FILTERED_FILES)
            ident = new['effective']['generation']
            new['filtered'] = dict(filtered, effective_generation=ident,
                                   generation=generation_identity(['filter_midnights.v1', ident]))
            _prepare(root, filtered, new['filtered'], checks)
    current_operation().phase('Pubblicazione manifest attivi verificati')
    changed = []
    try:
        for stage, info in new.items():
            if old[stage] != info:
                write_json(str(root/stage/'run_manifest.json'), info)
                changed.append(stage)
    except BaseException:
        for stage in reversed(changed):
            write_json(str(root/stage/'run_manifest.json'), old[stage])
        raise
    return reports, changed
