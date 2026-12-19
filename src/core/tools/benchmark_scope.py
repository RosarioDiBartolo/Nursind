"""Selected physical pages and frozen parser context for isolated experiments."""
from core.documents.page_results import combine_page_records, failed_page
from core.documents.task_workers import read_page_checkpoint


def selected_ranges(doc, count, *, unit, batch_size, threshold):
    numbers = [p['page_no'] for p in doc['pages']]
    if not numbers or any(type(n) is not int or not 1 <= n <= count for n in numbers) or len(set(numbers)) != len(numbers):
        raise ValueError('Invalid benchmark page selection')
    selected = list(range(1, count+1)) if unit == 'documents' else sorted(numbers)
    size = batch_size if len(selected) >= threshold else len(selected)
    ranges = []
    for n in selected:
        if ranges and n == ranges[-1][1]+1 and n-ranges[-1][0] < size:
            ranges[-1] = (ranges[-1][0], n)
        else:
            ranges.append((n,n))
    return selected, ranges


def _page_map(items, count, *, complete=False):
    result = {p['page_no']: p for p in items}
    if len(result) != len(items) or any(type(n) is not int or not 1 <= n <= count for n in result):
        raise ValueError('Invalid frozen page identity')
    if complete and sorted(result) != list(range(1,count+1)):
        raise ValueError('Incomplete frozen document layout')
    return result


def scoped_payload(payload, *, count, selected, directory, source_sha256):
    """Use production checkpoints for selected pages; never substitute old readings on failure."""
    selected = set(selected)
    records = {}
    for number in selected:
        record = read_page_checkpoint(directory / f'page-{number}.json')
        if not record or record['layout']['page_no'] != number or record['metadata']['page_no'] != number:
            record = failed_page(number,'missing_page_checkpoint')
        records[number] = record
    new_errors = [{'page_no': n, 'error': records[n]['metadata']['error']} for n in sorted(selected)
                  if records[n]['metadata'].get('error')]
    original = payload['extraction']
    if len(selected) == count:
        # Identical production assembly when the complete document was extracted.
        result = combine_page_records(records.values(), min_normal_score=.72, min_score_delta=.08)
        layouts, text = result['layout']['pages'], result['text']
        meta = dict(selected_mode=result['mode'], **{k:result[k] for k in (
            'has_text_layer','tried_vertical','normal_quality','vertical_quality','pages','ocr_pages','page_errors')})
        context_errors = []
    else:
        if payload['document']['page_count'] != count:
            raise ValueError('Frozen layout and PDF page counts differ')
        layouts = _page_map(payload['layout']['pages'],count,complete=True)
        metadata = _page_map(original.get('pages',[]),count)
        context_errors = {p['page_no']:p for p in original.get('page_errors',[]) if p['page_no'] not in selected}
        for n,p in metadata.items():
            if n not in selected and p.get('error'):
                context_errors.setdefault(n,{'page_no':n,'error':p['error']})
        for number,record in records.items():
            layouts[number], metadata[number] = record['layout'],record['metadata']
        context_errors = [context_errors[n] for n in sorted(context_errors)]
        layouts = [layouts[n] for n in range(1,count+1)]
        meta_pages = [metadata[n] for n in sorted(metadata)]
        # A legacy document may lack page metadata or native candidate text. Do
        # not invent quality scores; rebuild text from its preserved layout lines.
        text = '\n'.join(records[p['page_no']]['text'] if p['page_no'] in selected else
                         '\n'.join(line['text'] for line in p['lines']) for p in layouts)
        meta = dict(selected_mode='mixed', has_text_layer=any(p.get('has_text_layer') for p in meta_pages),
                    tried_vertical=any(p.get('tried_vertical') for p in meta_pages),
                    normal_quality=None,vertical_quality=None,pages=meta_pages,
                    ocr_pages=sum(p.get('method')=='ocr' for p in meta_pages),
                    page_errors=sorted(new_errors+context_errors,key=lambda p:p['page_no']))
    meta.update(source_sha256=source_sha256,completeness='partial' if meta['page_errors'] else 'complete',
                benchmark_scope={'extracted_pages':sorted(selected),'frozen_context_pages':count-len(selected)})
    return dict(payload,extraction=meta,document=dict(page_count=count,full_text=text),layout=dict(pages=layouts)), len(new_errors), len(context_errors)
