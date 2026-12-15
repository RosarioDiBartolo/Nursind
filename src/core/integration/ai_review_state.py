"""Versioned direct-AI input binding shared by publication and downstream readers."""
from core.drive.io_json import load_json
from core.pipeline.fingerprints import fingerprint
from core.integration.review_directions import POLICY

INPUT = 'integration/ai-observations.json'
ALGORITHM = 'ai-review-v2'


def review_metadata(root):
    path = root / INPUT
    if not path.exists():
        return None
    return dict(algorithm=ALGORITHM, direction_policy=POLICY, input_digest=fingerprint(load_json(str(path))))


def review_lock(root):
    return root / 'integration/.ai-review.lock'


def review_has_issues(report):
    counts = report.get('ai_review', {}).get('counts', {})
    return any(counts.get(k, 0) for k in ('ambiguous', 'unresolved', 'global_conflict', 'skipped', 'protected'))
