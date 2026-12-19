"""Display priorities for published Inspector evidence. No changes to quality or review admission."""
import re
from core.semantic.diagnostics import spatial_warning
from core.semantic.gap_diagnostics import inferred
from core.semantic.issue_priorities import observation_priority, page_issue_priority
from core.semantic.page_state import PENDING

LABELS = {
    'EXPECTED_EVENT': 'Entrata o uscita ipotizzata sulla riga, senza una timbratura identificata',
    'EXPECTED_DATE': 'Data collegata solo a posizioni ipotetiche',
    'MISSING_EVENT': 'Possibile timbratura mancante. Verificare data, ora e verso sul documento',
    'INFERRED_DIRECTION': 'Timbratura presente con verso dedotto per alternanza',
    'UNKNOWN_DIRECTION': 'Verso della timbratura sconosciuto',
    'DIRECTION_CONFLICT': 'Verso discordante a parità di data e ora',
    'DATE_CONFLICT': 'Data discordante o incompatibile con il giorno della settimana',
    'UNRESOLVED_DATE': 'Data da verificare',
    'UNRESOLVED_PERIOD': 'Mese o anno da verificare',
    'EVENT_CONFLICT': 'Evidenze di timbratura discordanti',
    'UNASSOCIATED_EVENT': 'Segnale orario o movimento da associare',
    'AMBIGUOUS_EVENT': 'Corrispondenza non univoca',
    'PAGE_REVIEW': 'Revisione complessiva della pagina',
    'OCR_QUALITY': 'Evidenza OCR incerta da verificare',
    'TECHNICAL_BLOCKER': 'Impedimento tecnico nella sorgente o estrazione',
    'REVISION_CONFLICT': 'Revisione incompatibile con le evidenze attuali',
    'HISTORICAL_CONFLICT': 'Integrazione storica incompatibile con le nuove evidenze',
    'INCOMPLETE_EVENT': 'Timbratura incompleta',
    'AI_REVIEW': 'Osservazione AI non risolta',
    'MANUAL_REVIEW': 'Revisione richiesta manualmente',
}

CLOCK = re.compile(r'(?<![\d./])(?:[01]?\d|2[0-4]):[0-5]\d(?!\d)')


def _clock(target):
    evidence = target.get('evidence') or {}
    return bool(target.get('time') or evidence.get('time') or CLOCK.search(evidence.get('text') or ''))


def _classify(gap, target, blocking):
    status = gap['status']
    if status == 'MANUAL_CLOSED':
        return 'resolved', 'Chiusa manualmente, senza attestare una correzione della timbratura'
    if status in ('ACCEPTED','UNRESOLVABLE'):
        return 'resolved', 'Limitazione definitiva o accettata'
    if status == 'COVERED':
        return 'resolved', 'Coperto indirettamente da timbrature AI verificate'
    if status == 'RESOLVED':
        return 'resolved', 'Risolto nella generazione pubblicata'
    if gap.get('reviewable') is False or status in ('NOT_REVIEWABLE', 'REDUNDANT'):
        return 'info', 'Segnalazione non revisionabile o ridondante'
    if status == 'CONFLICTING' or (target.get('evidence') or {}).get('status') == 'conflict':
        return 'high', 'Sono presenti evidenze in conflitto'
    if gap['gap_id'] in blocking:
        return 'high', 'Blocca la risoluzione di una timbratura con orario'
    if gap['type'] == 'unresolved_event':
        if _clock(target):
            return 'high', 'Orario rilevato senza una timbratura risolta'
        if gap['reason'] == 'missing_event' and not gap.get('target_id'):
            return 'low', 'Riga senza un orario esplicito nelle evidenze del gap'
    if gap['type'] == 'page_review':
        return 'medium', 'Verifica complessiva della pagina'
    return 'medium', 'Associazione o dato ancora da verificare'


def annotate(items, targets, diagnostics=None):
    """Enrich response items only, never their shared canonical detail dictionaries."""
    gaps = {i['id']: i['detail'] for i in items if i['kind'] == 'semantic_gap'}
    blocking = set()
    for gap in gaps.values():
        target = targets.get(gap.get('integration_target'), {})
        if (gap['status'] in PENDING and gap.get('reviewable', True)
                and gap['type'] == 'unresolved_event' and _clock(target)):
            blocking.update(gap.get('depends_on', []))
    for item in items:
        entity = item['detail']
        if item['kind'] == 'semantic_gap':
            if diagnostics and item['id'] in diagnostics and (entity.get('reviewable', True) or diagnostics[item['id']][1] == 'critical'):
                category, priority, candidate = diagnostics[item['id']]
                item.update(diagnostic_category=category, priority=priority,
                            priority_reason=('Segnalazione euristica residua, non confermata come lacuna operativa'
                                             if category == 'MISSING_EVENT' and priority != 'critical'
                                             else LABELS[category]), candidate_id=candidate)
                continue
            target = targets.get(entity.get('integration_target'), {})
            item['priority'], item['priority_reason'] = _classify(entity, target, blocking)
        elif item['kind'] in {'semantic_event','semantic_date','semantic_period','semantic_daily_row'}:
            if item['kind']=='semantic_event':
                item['inferred_direction'] = inferred(entity)
            warning = spatial_warning(entity)
            if warning == 'unverified_bbox':
                item['warning'] = 'Posizione AI non verificata'
            elif warning == 'unanchored':
                item['warning'] = 'Posizione non disponibile'


def decision_priority(decision, residual=None):
    """A historical action is not evidence that a punch is still missing."""
    if residual is not None:
        return observation_priority(residual), residual['reason']
    if decision.get('input_index') is None and decision['action'] == 'skipped':
        return page_issue_priority('review_pending'), 'Revisione AI da completare'
    return None, None
