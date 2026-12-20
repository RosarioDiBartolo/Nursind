"""Prepare verified replacements of active generations under the parser lease."""
import logging
from shutil import copyfile

from core.drive.io_json import load_json, write_json
from core.pipeline.completion import track_progress
from core.pipeline.fingerprints import file_digest
from core.pipeline.progress import current_operation
from core.semantic.downstream import FILTERED_FILES
from core.semantic.gap_summary import FIELDS, VERSION, payload, summarize
from core.semantic.delivery_gaps import failures, revision, manual_pages
from core.semantic.generation_storage import generation_identity, publish_generation, receipt_files, verify_generation
from core.semantic.publication import expected_files, generation, manifest, published_summary, read_documents
from core.semantic.source import _source_record, current_parsed, source_receipt


logger = logging.getLogger(__name__)


def _verify_summary_source(folder, info):
    """Only summary recovery may rebuild an invalid derivative, never source data."""
    expected = expected_files(info)
    try:
        return verify_generation(folder, info, expected), False
    except (ValueError, FileNotFoundError):
        # The receipt must still describe the entire generation. Independently
        # verify every other artifact before allowing summary reconstruction.
        checks = receipt_files(folder, info, expected)
        summary = folder / 'gap_summary.json'
        if summary.is_file() and file_digest(summary) == checks['gap_summary.json']:
            raise
        for name in track_progress(sorted(set(checks) - {'gap_summary.json'}),
                                   total=len(checks) - 1,
                                   stage=f"{info['stage']} | verifica sorgenti recupero"):
            if file_digest(folder / name) != checks[name]:
                raise ValueError(f'Corrupt completed semantic generation: {folder}')
        logger.warning('%s | solo gap_summary.json non integro; ricostruzione dai documenti verificati',
                       info['stage'])
        return checks, True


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
    if stage == 'parsed' and old.get('storage') == 'sqlite':
        info = dict(old, delivery_revision=revision(root, stage=stage))
        return old, payload(info, published_summary(root, old))
    folder = generation(root, stage, old)
    checks, repair = _verify_summary_source(folder, old)
    report = load_json(str(folder/'merge_report.json')) if parsed else None
    metadata = {k:v for k,v in old.items() if k not in
                ('schema_version','stage','generation','document_hashes','publication_protocol')}
    def identity():
        return generation_identity([stage, old['document_hashes'], metadata, report])
    if identity() != old['generation']:
        raise ValueError('Identità della generazione non valida')
    metadata['gap_summary_version'] = VERSION
    metadata['delivery_revision'] = revision(root, stage=stage)
    if parsed:
        metadata['parsed_generation'] = parsed['generation']
    if repair and identity() == old['generation']:
        # A new identity is necessary even when the policy has not changed.
        # Never rewrite a completed generation or accept its altered receipt.
        metadata['summary_recovery_from'] = old['generation']
    new = dict(old, **metadata, generation=identity())
    if repair:
        failed = failures(root)
        reviewed = manual_pages(root, stage)
        if revision(root, failed, stage=stage, reviewed=reviewed) != new['delivery_revision']:
            raise ValueError('Inventario errori o revisioni manuali cambiato durante il recupero')
        summary = summarize(read_documents(root, stage, old), failed, reviewed=reviewed)
    else:
        summary = published_summary(root, old)
    if revision(root, stage=stage) != new['delivery_revision']:
        raise ValueError('Inventario errori o revisioni manuali cambiato durante il recupero')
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
