"""Exact predecessor compatibility for additive documentary-extension rollout.

Legacy and documentary v1 sources retain their original identities;
new source IDs invalidate only their document. Any subsequent code change disables
this compatibility until separately validated. Never relabel stored projections.
"""
PREVIOUS = '28025d083c238415eddd937788d6cba1d202c92b77a81d1a16569ca4f276e10c'
COMPOSITION = '7949c63a4fc86061e42a5c27d80b5da24662f7293332f2dfe9d31a3bf0391629'
PROJECTION = 'aac5c637cbd1328fdc7786506e28a30aeebc2f17c85c3daf4de31dcf7d97f573'

V1_POLICY = '94b8e7b3ce0f68387beb9bc54708e42622f158f78ccd9d2f4970a2271004fe25'
FULL_PROJECTION = '4b03af2c09ceb6ebd7c575d164d76b6213453418cd91065b8612c694be301ec5'
V1_COMPOSITION = 'c6475e88350a53a096608c9a85738bd6533c345a6dc56c6993ddf1347a81650a'
V1_PROJECTION = '6cd4895bafc2bc8fc6120e0548eff3dbd294301831342a3a3d6e8e9713ad9b0b'
