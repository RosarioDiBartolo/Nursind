"""Append-only, independently reviewed structural benchmark labels."""
import re
from pathlib import Path
from core.pipeline.fingerprints import fingerprint
from core.tools.benchmark_storage import seal, receipt, location, checked
from core.pipeline.task_store import run_lease
from core.tools.structural_benchmark_dataset import SCHEMA as DATASET_SCHEMA

SCHEMA='nursind.structural.reference.v1'
SECTIONS=('geometry','days','punches','empty_cells')


def _box(box):
    return isinstance(box,list) and len(box)==4 and all(type(v) in (float,int) for v in box) and 0<=box[0]<box[2]<=1 and 0<=box[1]<box[3]<=1


def validate(label, case):
    if label.get('case_id')!=case['case_id'] or label.get('raster_sha256')!=(case.get('raster') or {}).get('sha256'):
        raise ValueError('Label must bind exact raster identity')
    sections=label.get('sections',{})
    if set(sections)!=set(SECTIONS): raise ValueError('All sections must declare coverage')
    for name,value in sections.items():
        if value.get('coverage') not in ('not_annotated','partial','complete') or value.get('verification') not in ('candidate','verified'):
            raise ValueError('Invalid coverage or verification')
        if value['verification']=='verified':
            provenance=value.get('provenance',{})
            if not case.get('raster') or value['coverage']=='not_annotated' or provenance.get('kind') not in ('visual_pdf','existing_pdf_verified') or not provenance.get('reference') or not provenance.get('reviewer'):
                raise ValueError('Verified label requires raster, independent provenance and explicit coverage')
        if value['coverage']=='not_annotated' and value.get('items'):
            raise ValueError('Unannotated is not empty ground truth')
    geometry=sections['geometry'].get('items',[]); ids={g.get('id'):g for g in geometry}
    if None in ids or len(ids)!=len(geometry) or any(g.get('kind') not in ('row','column','cell','region') or not _box(g.get('bbox')) for g in geometry):
        raise ValueError('Invalid geometry or duplicate IDs')
    for g in geometry:
        if g['kind']=='cell' and (ids.get(g.get('row_id'),{}).get('kind')!='row' or ids.get(g.get('column_id'),{}).get('kind')!='column'):
            raise ValueError('Cell must link known row and column')
    for day in sections['days'].get('items',[]):
        if type(day.get('day')) is not int or not 1<=day['day']<=31 or (day.get('row_id') and ids.get(day['row_id'],{}).get('kind')!='row'):
            raise ValueError('Invalid day or row link')
    occupied=set()
    for punch in sections['punches'].get('items',[]):
        if type(punch.get('day')) is not int or not 1<=punch['day']<=31 or punch.get('direction') not in ('E','U') or not re.fullmatch(r'(?:[01]\d|2[0-3]):[0-5]\d|24:00',str(punch.get('time'))):
            raise ValueError('Invalid punch label')
        cell=punch.get('cell_id')
        if cell:
            if ids.get(cell,{}).get('kind')!='cell': raise ValueError('Unknown punch cell')
            occupied.add(cell)
    empty=sections['empty_cells'].get('items',[])
    if len(set(empty))!=len(empty) or any(ids.get(c,{}).get('kind')!='cell' or c in occupied for c in empty):
        raise ValueError('Invalid or occupied empty cell')
    return label


def append(root, label):
    root=location(root); dataset=receipt(root/'manifest.json',DATASET_SCHEMA)
    if label.get('dataset_identity')!=dataset['identity']: raise ValueError('Wrong dataset')
    case=next((c for c in dataset['cases'] if c['case_id']==label.get('case_id')),None)
    if case is None: raise ValueError('Unknown case')
    validate(label,case)
    if case.get('raster'): checked(root,case['raster']['path'],case['raster']['sha256'])
    folder=root/'references'/case['case_id'];folder.mkdir(parents=True,exist_ok=True)
    with run_lease(folder/'reference.lock'):
        revisions=sorted(folder.glob('*.json'))
        prior=receipt(revisions[-1],SCHEMA) if revisions else None
        if label.get('previous_identity')!=(prior['identity'] if prior else None): raise ValueError('Stale label revision')
        next_version=len(revisions)+1
        payload={k:v for k,v in label.items() if k not in ('schema','identity','version')}
        return seal(folder/f'{next_version:04d}.json',dict(payload,schema=SCHEMA,version=next_version))


def verify_history(root, dataset):
    root=location(root); cases={c['case_id']:c for c in dataset['cases']}; stats={name:0 for name in SECTIONS}; reviewed=0; versions=0
    for folder in (root/'references').glob('*'):
        if not folder.is_dir(): continue
        case=cases.get(folder.name)
        if case is None: raise ValueError('Unknown reference folder')
        previous=None; latest=None
        for number,path in enumerate(sorted(folder.glob('*.json')),1):
            value=receipt(path,SCHEMA);validate(value,case)
            if value['dataset_identity']!=dataset['identity'] or value['previous_identity']!=previous or value['version']!=number or path.name!=f'{number:04d}.json':
                raise ValueError('Broken reference history')
            previous=value['identity'];latest=value;versions+=1
        if latest:
            reviewed+=1
            for name in SECTIONS:
                stats[name]+=latest['sections'][name]['verification']=='verified'
    return {'annotated_cases':reviewed,'versions':versions,'verified_sections':stats}
