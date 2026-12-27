"""Filters backed by the compact Explorer projection, including older rows."""
import json


_REVIEW_STATUS = "coalesce(nullif(review_status,''), nullif(json_extract(payload,'$.event_coverage.review_status'),''), 'not_reviewed')"
_AI_FILTERS = {
    'reviewed': f"{_REVIEW_STATUS}!='not_reviewed'",
    'complete': f"{_REVIEW_STATUS}='ok'",
    'incomplete': f"{_REVIEW_STATUS} NOT IN ('ok','not_reviewed')",
    'unreviewed': f"{_REVIEW_STATUS}='not_reviewed'",
}


def ai_review_filter(value, stage):
    if not value:
        return None
    if stage != 'effective' or value not in _AI_FILTERS:
        raise ValueError('Invalid AI review filter')
    return _AI_FILTERS[value]


def gap_values(encoded):
    if not encoded:
        return []
    values = json.loads(encoded)
    if not isinstance(values, list) or len(values) > 250 or any(
        not isinstance(value, str) or len(value) > 256 or
        value.partition(':')[0] not in ('gap', 'ai') or not value.partition(':')[2]
        for value in values
    ):
        raise ValueError('Invalid gap types')
    return list(dict.fromkeys(values))


def gap_entries(scope):
    """Keep distinct reasons discoverable even when the queue is operational."""
    residual = "json_extract(gap.value,'$.reason')"
    source = "json_extract(issue.value,'$.source')"
    kind = "json_extract(issue.value,'$.kind')"
    return f"""
        SELECT 'gap:' || trim(reason.value) AS value, p.lot, p.ref
        FROM {scope} p, json_each(p.payload,'$.residual_gaps') gap,
             json_each('[' || replace(json_quote({residual}), ';', '","') || ']') reason
        WHERE trim(reason.value)!=''
        UNION ALL
        SELECT {source} || ':' || trim(reason.value), p.lot, p.ref
        FROM {scope} p, json_each(p.payload,'$.issues') issue,
             json_each('[' || replace(json_quote({kind}), ';', '","') || ']') reason
        WHERE trim(reason.value)!='' AND ({source}='ai' OR
            ({source}='gap' AND json_type(p.payload,'$.residual_gaps') IS NULL))
    """
