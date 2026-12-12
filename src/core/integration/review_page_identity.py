"""Physical-page deduplication retaining every canonical lot/page assignment."""
from copy import deepcopy
import logging
from hashlib import sha256
from zipfile import ZipFile

logger = logging.getLogger(__name__)


def load_page_pdf(item):
    if 'pdf' in item:
        return item['pdf']
    source = item['pdf_source']
    with ZipFile(source['zip']) as archive:
        data = archive.read(source['member'])
    if sha256(data).hexdigest() != item['pdf_sha256']:
        raise ValueError('PDF del pacchetto cambiato dopo l inventario')
    return data


def normalized_pdf_digest(data):
    """Ignore PDF export IDs/metadata only; retain page streams, text and geometry."""
    import pymupdf
    try:
        with pymupdf.open(stream=data,filetype='pdf') as document:
            if len(document) != 1:
                raise ValueError('Serve un PDF originale monopagina')
            document.set_metadata({})
            document.xref_set_key(-1,'ID','null')
            return sha256(document.tobytes(garbage=4,deflate=True,no_new_id=True)).hexdigest()
    except (pymupdf.FileDataError,RuntimeError) as exc:
        raise ValueError('PDF di review non valido') from exc


def physical_page(context):
    number = context.get('original_page')
    if number is None:
        number = context.get('page_ref', '').rpartition('#p')[2]
    try:
        number = int(number)
    except (ValueError, TypeError) as exc:
        raise ValueError('Numero della pagina originale mancante') from exc
    if not context.get('source_digest') or number < 1:
        raise ValueError('Identita PDF/pagina non verificabile')
    return context['source_digest'], number


def unique_pages(items, *, on_new=None, keep_pdf=True):
    """Coalesce equal source SHA/page; conflicting revisions/bytes fail closed.

    Never merge pages from different original documents merely because their
    renderings look alike. Never deduplicate repeated event rows within a page.
    """
    result, physical, assignments, exposed = [], {}, {}, {}
    duplicates = 0
    for item in items:
        context = item['context']
        key = physical_page(context)
        primary = physical.get(key)
        if primary is None:
            if context['page_ref'] in exposed and exposed[context['page_ref']] != key:
                raise ValueError('page_ref ambiguo tra documenti distinti')
            primary = deepcopy(item)
            primary['context']['assignments'] = []
            if not keep_pdf:
                primary['normalized_pdf_sha256'] = normalized_pdf_digest(load_page_pdf(item))
            physical[key] = primary
            exposed[context['page_ref']] = key
            result.append(primary)
            if on_new:
                on_new(primary)
            if not keep_pdf:
                primary.pop('pdf', None)
        else:
            duplicates += 1
            if primary['pdf_sha256'] != item['pdf_sha256']:
                previous = primary.get('normalized_pdf_sha256')
                if previous is None:
                    previous = normalized_pdf_digest(load_page_pdf(primary))
                current = item.get('normalized_pdf_sha256') or normalized_pdf_digest(load_page_pdf(item))
                if previous != current:
                    raise ValueError('Stessa pagina sorgente con contenuti PDF differenti')
                primary['normalized_pdf_sha256'] = previous
        for assigned in context.get('assignments', [context]):
            if physical_page(assigned) != key:
                raise ValueError('Assegnazione non corrispondente alla pagina fisica')
            ref = (assigned.get('lot', ''), assigned['page_ref'])
            identity = (assigned['revision'], key)
            if ref in assignments:
                if assignments[ref] != identity:
                    raise ValueError('Revisioni o sorgenti discordanti per la stessa pagina')
                continue
            assignments[ref] = identity
            primary['context']['assignments'].append(
                {k:v for k,v in assigned.items() if k != 'assignments'})
    logger.info('Review | pagine uniche=%d | copie riusate=%d | assegnazioni=%d',
                len(result), duplicates, len(assignments))
    return result
