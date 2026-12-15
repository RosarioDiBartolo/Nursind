"""Reuse the verified operational projection across Explorer list and block views."""
from functools import lru_cache

from core.explorer.storage import file_version
from core.explorer.index_store import indexed_projection
from core.semantic.delivery_gaps import revision
from core.semantic.generation_storage import RECEIPT
from core.semantic.publication import generation, manifest, published_summary


def stamps(root, info):
    folder = generation(root, info['stage'], info)
    return (file_version(folder/'gap_summary.json'), file_version(folder/RECEIPT))


@lru_cache(maxsize=32)
def _load(root, stage, ident, policy_revision, versions):
    info = manifest(root, stage)
    if info['generation'] != ident:
        raise ValueError('Publication changed during overview')
    summary = published_summary(root, info)
    return {k:summary[k] for k in ('coverage', 'delivery', 'delivery_files', 'delivery_priorities')}


def operational_summary(root, info):
    indexed = indexed_projection(root, info)
    if indexed is not None:
        return indexed[1]
    stage, ident = info['stage'], info['generation']
    token, versions = revision(root, stage=stage), stamps(root, info)
    summary = _load(root, stage, ident, token, versions)
    if (revision(root, stage=stage) != token or stamps(root, info) != versions
            or manifest(root, stage)['generation'] != ident):
        raise ValueError('Publication or review changed during overview')
    return summary
