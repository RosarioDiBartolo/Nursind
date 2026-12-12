"""Read existing review ZIPs without extracting files or exposing parser context to AI."""
import json
from hashlib import sha256
from pathlib import Path
from zipfile import ZipFile

from core.pipeline.completion import track_progress
from core.integration.review_page_identity import unique_pages, normalized_pdf_digest


def benchmark_pages(paths):
    pages = []
    paths = list(paths)
    for path in track_progress(paths, total=len(paths), stage='Benchmark | inventario ZIP'):
        path = Path(path)
        with ZipFile(path) as archive:
            if len(archive.namelist()) != len(set(archive.namelist())):
                raise ValueError('ZIP con nomi duplicati')
            manifest = json.loads(archive.read('manifest.json'))
            for entry in track_progress(manifest['pages'], total=len(manifest['pages']),
                                        stage='Review | controllo pagine del pacchetto'):
                if not all(entry.get(k) for k in ('page_ref', 'revision', 'source_digest', 'pdf')):
                    raise ValueError('Serve il manifest ufficiale con identita pagina e digest sorgente')
                pdf = archive.read(entry['pdf'])
                digest = sha256(pdf).hexdigest()
                if entry.get('exported_pdf_sha256') and entry['exported_pdf_sha256'] != digest:
                    raise ValueError('PDF esportato diverso da quello dichiarato nel manifest')
                # source_digest identifies the ORIGINAL document, not the exported single page.
                normalized = normalized_pdf_digest(pdf)
                if entry.get('normalized_pdf_sha256') and entry['normalized_pdf_sha256'] != normalized:
                    raise ValueError('Contenuto PDF diverso da quello dichiarato')
                pages.append(dict(context=entry, pdf_source={'zip':str(path.resolve()),'member':entry['pdf']}, pdf_sha256=digest,
                                  normalized_pdf_sha256=normalized,
                                  batch=path.stem))
    return unique_pages(pages)
