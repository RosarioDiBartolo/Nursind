"""Read existing review ZIPs without extracting files or exposing parser context to AI."""
import json
from hashlib import sha256
from pathlib import Path
from zipfile import ZipFile

from core.pipeline.completion import track_progress


def benchmark_pages(paths):
    pages, seen = [], set()
    paths = list(paths)
    for path in track_progress(paths, total=len(paths), stage='Benchmark | inventario ZIP'):
        path = Path(path)
        with ZipFile(path) as archive:
            if len(archive.namelist()) != len(set(archive.namelist())):
                raise ValueError('ZIP con nomi duplicati')
            manifest = json.loads(archive.read('manifest.json'))
            for entry in manifest['pages']:
                if not all(entry.get(k) for k in ('page_ref', 'revision', 'source_digest', 'pdf')):
                    raise ValueError('Serve il manifest ufficiale con identita pagina e digest sorgente')
                key = (entry['page_ref'], entry['revision'])
                if key in seen:
                    raise ValueError('Pagina/revisione duplicata tra i batch selezionati')
                seen.add(key)
                pdf = archive.read(entry['pdf'])
                # source_digest identifies the ORIGINAL document, not the exported single page.
                pages.append(dict(context=entry, pdf=pdf, pdf_sha256=sha256(pdf).hexdigest(),
                                  batch=path.stem))
    return pages
