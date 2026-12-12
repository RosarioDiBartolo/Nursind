"""One portable review ZIP, original pages and a complete manifest for Colab."""
import json
from hashlib import sha256
from pathlib import Path
from zipfile import ZipFile, ZIP_STORED

from core.drive.fs_utils import atomic_output
from core.drive.io_json import write_json
from core.integration.review import select_lots, export_pages
from core.integration.review_page_identity import unique_pages, physical_page
from core.pipeline.fingerprints import fingerprint
from core.pipeline.progress import progress_operation

SCHEMA = 'nursind.review.package.v1'


def package_manifest(path):
    with ZipFile(path) as archive:
        if len(archive.namelist()) != len(set(archive.namelist())):
            raise ValueError('ZIP con nomi duplicati')
        manifest = json.loads(archive.read('manifest.json'))
    if manifest.get('schema') != SCHEMA or not isinstance(manifest.get('pages'), list):
        raise ValueError('Pacchetto semplice non riconosciuto')
    expected = fingerprint([manifest['run'], manifest['pages']])
    if manifest.get('package_id') != expected:
        raise ValueError('Identita del pacchetto non coerente')
    bindings = set()
    for page in manifest['pages']:
        if not page.get('assignments'):
            raise ValueError('Pacchetto senza assegnazioni canoniche')
        for assignment in page['assignments']:
            key = (assignment['lot'],assignment['page_ref'])
            if key in bindings or physical_page(assignment) != physical_page(page):
                raise ValueError('Assegnazioni duplicate o sorgenti non corrispondenti')
            bindings.add(key)
    return manifest


def prepare_package(run, output, *, lot=None, all_pages=False, limit=None):
    run, output = Path(run).resolve(), Path(output).resolve()
    if output.exists():
        raise ValueError('Output gia esistente: scegliere un nuovo ZIP; gli input non vengono sovrascritti')
    if output.suffix.lower() != '.zip' or limit is not None and limit < 1:
        raise ValueError('Serve un output .zip e un limite positivo')
    roots = select_lots(run, lot)
    if any(output.is_relative_to(root) for root in roots.values()):
        raise ValueError('Il pacchetto deve restare fuori dagli artefatti')
    errors, skipped, raw_count = [], 0, 0
    with progress_operation('Prepare Review | unico ZIP Colab') as progress:
        def exported():
            nonlocal skipped, raw_count
            for name, root in roots.items():
                report = dict(errors=[], skipped=0)
                remaining = None if limit is None else limit-raw_count
                if remaining == 0:
                    break
                for entry, pdf, _ in export_pages(name,root,report,documentary=True,
                                                  review_only=not all_pages,limit=remaining):
                    raw_count += 1
                    yield dict(context=entry,pdf=pdf,pdf_sha256=sha256(pdf).hexdigest(),batch='simple')
                errors.extend(report['errors'])
                skipped += report['skipped']
        with atomic_output(output, mode='w+b') as handle:
            with ZipFile(handle, 'w', compression=ZIP_STORED) as archive:
                def write_page(item):
                    entry = item['context']
                    entry['pdf'] = 'pages/' + fingerprint(physical_page(entry)) + '.pdf'
                    entry['exported_pdf_sha256'] = item['pdf_sha256']
                    entry['normalized_pdf_sha256'] = item['normalized_pdf_sha256']
                    archive.writestr(entry['pdf'],item['pdf'])
                # Stream PDF bytes directly; RAM retains only the small manifest.
                unique = unique_pages(exported(),on_new=write_page,keep_pdf=False)
                if errors:
                    write_json(str(output.with_suffix('.errors.json')), {'errors':errors})
                    raise ValueError(f'Esportazione incompleta: errori={len(errors)}; consultare {output.with_suffix(".errors.json")}')
                if not unique:
                    raise ValueError('Nessuna pagina selezionata; nessun ZIP pubblicato')
                pages = [item['context'] for item in unique]
                manifest = dict(schema=SCHEMA,run=str(run),selection='all' if all_pages else 'parser_flagged',pages=pages)
                manifest['package_id'] = fingerprint([manifest['run'],pages])
                progress.phase('Prepare Review | pubblicazione manifest',total=1)
                archive.writestr('manifest.json', json.dumps(manifest, ensure_ascii=False))
                progress.advance()
        result = dict(package=str(output), package_id=manifest['package_id'], pages=len(unique),
                      assignments=sum(len(p['assignments']) for p in pages),
                      duplicates=raw_count-len(unique), skipped=skipped)
        progress.finish(details=f'pagine={len(unique)} | duplicati riusati={result["duplicates"]} | output={output}')
    return result
