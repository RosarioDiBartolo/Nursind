"""Shared package routing and page-local direction completion for review consumers."""
from collections import defaultdict
from copy import deepcopy
import json
from pathlib import Path

from core.integration.review_package import package_manifest
from core.integration.review_directions import complete_page_directions
from core.pipeline.completion import track_progress
from core.pipeline.fingerprints import fingerprint


def route_review(run, package, response):
    run, response = Path(run).resolve(), Path(response).resolve()
    manifest = package_manifest(package)
    if Path(manifest['run']).resolve() != run:
        raise ValueError('Il pacchetto appartiene a un altra run')
    payload = json.loads(response.read_text(encoding='utf-8-sig'))
    if (not isinstance(payload,dict) or payload.get('schema') != 'nursind.observations.v2' or
            not isinstance(payload.get('pages'), list) or not isinstance(payload.get('source'),dict)
            or payload['source'].get('type') != 'ai'):
        raise ValueError('Caricare observations.json nel contratto pubblico v2')
    inventory = {(p['page_ref'],p['revision'],p['source_digest']):p for p in manifest['pages']}
    if len(inventory) != len(manifest['pages']):
        raise ValueError('Identita pagina ambigua nel pacchetto')
    seen, groups, authorized, exact_duplicates = {}, defaultdict(list), defaultdict(set), 0
    inferred_directions = 0
    # Validate routing of the WHOLE file before the first history write.
    for page in track_progress(payload['pages'], total=len(payload['pages']),
                               stage='Receive Review | verifica e completamento versi'):
        if not isinstance(page,dict):
            raise ValueError('Risposta pagina non valida')
        key = tuple(page.get(k) for k in ('page_ref','revision','source_digest'))
        if key not in inventory:
            raise ValueError('Risposta con pagina, revisione o digest fuori dal pacchetto')
        signature = fingerprint(page)
        if key in seen:
            if seen[key] != signature:
                raise ValueError('Risposte duplicate discordanti per la stessa pagina')
            exact_duplicates += 1
            continue
        seen[key] = signature
        prepared, inferred = complete_page_directions(page)
        inferred_directions += inferred
        for assignment in inventory[key]['assignments']:
            lot = assignment['lot']
            assigned = deepcopy(prepared)
            assigned.update({k:assignment[k] for k in ('page_ref','revision','source_digest')})
            groups[lot].append(assigned)
            authorized[lot].add((assignment['page_ref'],assignment['revision']))
    if not groups:
        raise ValueError('Nessuna pagina nella risposta')
    return dict(manifest=manifest, payload=payload, groups=dict(groups), authorized=dict(authorized),
                counts=dict(received_pages=len(seen), missing_pages=len(inventory)-len(seen),
                    incomplete_pages=sum(p.get('status') != 'ok' for p in payload['pages']),
                    duplicate_responses_skipped=exact_duplicates, inferred_directions=inferred_directions))
