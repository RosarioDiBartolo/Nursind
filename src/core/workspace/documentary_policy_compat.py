"""Exact predecessor compatibility for additive documentary-extension rollout.

No preexisting source has this operation. Existing projection bytes remain valid;
new source IDs invalidate only their document. Any subsequent code change disables
this compatibility until separately validated. Never relabel stored projections.
"""
PREVIOUS = '28025d083c238415eddd937788d6cba1d202c92b77a81d1a16569ca4f276e10c'
COMPOSITION = 'c6475e88350a53a096608c9a85738bd6533c345a6dc56c6993ddf1347a81650a'
PROJECTION = '4489f603554122133d9101d95db5d1cba68bd7d70c4e6c78b74aa0cc6375ca0c'
