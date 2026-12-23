import json,subprocess,sys
from pathlib import Path
import pymupdf
import pytest
from core.pipeline.fingerprints import file_digest
from core.tools.structural_benchmark_dataset import STRATA,prepare,verify
from core.tools.structural_benchmark_reference import append,validate,SECTIONS


def candidates(tmp_path):
    pdf=tmp_path/'source.pdf'
    with pymupdf.open() as doc:
        for i in range(5): doc.new_page().insert_text((20,30),str(i))
        doc.save(pdf)
    return [dict(lot='Synthetic',stratum=s,selection_reason='fixture',pdf_path=str(pdf),pdf_sha256=file_digest(pdf),pdf_page=i+1) for i,s in enumerate(STRATA)]


def test_frozen_raster_and_append_only_verified_sections(tmp_path):
    dataset=prepare(tmp_path,'b1',candidates(tmp_path),quota=1);root=tmp_path/'b1'
    assert verify(root)==dataset and dataset['status']=='ready'
    case=dataset['cases'][0]; label=dict(dataset_identity=dataset['identity'],case_id=case['case_id'],raster_sha256=case['raster']['sha256'],previous_identity=None,
        sections={name:dict(coverage='not_annotated',verification='candidate',items=[]) for name in SECTIONS})
    first=append(root,label); label['previous_identity']=first['identity']
    label['sections']['punches']=dict(coverage='partial',verification='verified',provenance=dict(kind='visual_pdf',reference='fixture',reviewer='test'),items=[dict(day=1,time='07:30',direction='E')])
    second=append(root,label); assert second['version']==2
    with pytest.raises(ValueError,match='Stale'): append(root,label)
    assert (root/'references'/case['case_id']/'0001.json').is_file()
    (root/case['raster']['path']).write_bytes(b'bad')
    with pytest.raises(ValueError,match='changed'): verify(root)


def test_case_identity_and_empty_cell_rules(tmp_path):
    items=candidates(tmp_path);items[-1]['pdf_path']=str(tmp_path/'missing.pdf')
    dataset=prepare(tmp_path,'partial',items,quota=1);assert dataset['status']=='partial'
    case=dataset['cases'][-1]; label=dict(case_id=case['case_id'],raster_sha256=None,sections={name:dict(coverage='complete',verification='candidate',items=[]) for name in SECTIONS})
    label['sections']['empty_cells']['items']=['unknown']
    with pytest.raises(ValueError,match='empty cell'): validate(label,case)
    label['sections']['empty_cells']['items']=[];label['sections']['punches']['verification']='verified'
    with pytest.raises(ValueError,match='requires raster'): validate(label,case)


def test_cli_default_and_json(tmp_path):
    path=tmp_path/'candidates.json';path.write_text(json.dumps(candidates(tmp_path)),encoding='utf-8')
    script=Path(__file__).resolve().parents[1]/'src/scripts/benchmark_structure.py'
    r=subprocess.run([sys.executable,str(script),'prepare',str(path),'--name','cli','--root',str(tmp_path),'--quota','1'],capture_output=True,text=True,check=True)
    assert 'ready' in r.stdout and 'Structural benchmark' in r.stderr
    r=subprocess.run([sys.executable,str(script),'--json','verify',str(tmp_path/'cli')],capture_output=True,text=True,check=True)
    assert len(json.loads(r.stdout)['cases'])==5
