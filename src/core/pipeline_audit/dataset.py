"""Register existing sealed independent labels without making them training targets."""
from collections import Counter
import json
from pathlib import Path
from core.pipeline.fingerprints import fingerprint
from core.punch_coverage.benchmarks.coverage_acceptance import validate_seal
from core.punch_coverage.benchmarks.acceptance_bridge_candidate import validate_frozen,keyed,PDF_FRAME,need
from core.punch_coverage.benchmarks.holdout import source_alias
from core.punch_coverage.benchmarks.metrics import LABELS,event_key


def read_packet(path):
    value=json.loads(Path(path).read_bytes());validate_seal(value);return value


def load_datasets(triples,revision):
    """Treat all opened gold as exposed; historical strata retain their estimands."""
    datasets=[];records={};sources=set();docs=set();aliases=set();exposure=[]
    for manifest_path,baseline_path,gold_path in triples:
        m,b,g=map(read_packet,(manifest_path,baseline_path,gold_path))
        selected,old=validate_frozen(m,b)
        need(m['revision']==revision and g['revision']==revision and g['manifest_id']==m['id']
             and g.get('baseline_id')==b['id'] and g.get('mode')=='GOLD_ADJUDICATED','dataset_scope_mismatch')
        labels=keyed(g);need(set(labels)<=set(selected),'unexpected_gold_label')
        arms=Counter();label_counts=Counter()
        for sid,sel in selected.items():
            ident=(sel['lot'],sel['ref']);alias=source_alias(sel['ref'])
            need(ident not in records and sel['source_digest'] not in sources
                 and sel['doc_key'] not in docs and (not alias or alias not in aliases),
                 'dataset_source_cluster_overlap')
            sources.add(sel['source_digest']);docs.add(sel['doc_key'])
            if alias:aliases.add(alias)
            gold=labels.get(sid);arms[sel['arm']]+=1
            if gold:
                need(all(gold[k]==sel[k] for k in ('source_digest','page_no','layout_revision'))
                     and gold['coordinate_frame']==PDF_FRAME and gold['label_status'] in LABELS,
                     'gold_page_identity_mismatch')
                for e in gold['events']:event_key(e)
            label_counts[gold['label_status'] if gold else 'unknown']+=1
            key=fingerprint([m['id'],sid])
            records[ident]=dict(dataset_id=m['id'],gold_id=g['id'],baseline_id=b['id'],
                case_key=key,selection=sel,baseline=old[sid],gold=gold,exposure='DEVELOPMENT_EXPOSED')
            exposure.append(dict(ref=sel['ref'],doc_key=sel['doc_key'],source_digest=sel['source_digest'],
                                 page_no=sel['page_no'],layout_revision=sel['layout_revision'],
                                 dataset_id=m['id'],sample_id=sid,exposure='DEVELOPMENT_EXPOSED'))
        datasets.append(dict(manifest_id=m['id'],baseline_id=b['id'],gold_id=g['id'],
             revision=revision,arms=dict(arms),labels=dict(label_counts),exposure='DEVELOPMENT_EXPOSED',
             estimand=m.get('estimand'),independence=m.get('independence'),
             exclusions=m.get('exclusions',[]),role='historical_audit_and_regression_only',
             prevalence_allowed=False,new_holdout_requires_source_disjointness=True))
    return datasets,records,exposure
