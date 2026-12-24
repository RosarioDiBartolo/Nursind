"""User-facing composition settings: one switch for both AI source contracts.

The engine retains separate source handlers and internal experimental flags.
The production composition and its cache identity are unchanged.
"""
from core.workspace.composition import Profile


SETTINGS = frozenset({'ai', 'manual', 'adjacent_recovery', 'period_recovery'})


def public_settings(values):
    """Expose one AI choice, including previously saved split profiles.

    If either old AI switch was disabled, keep AI disabled on conversion.
    Never silently enable a source in an experimental profile.
    """
    return dict(ai=values.get('ai', True) and values.get('historical_ai', True),
                manual=values.get('manual', True),
                adjacent_recovery=values.get('adjacent_recovery', True),
                period_recovery=values.get('period_recovery', True))


def profile_from_query(query):
    """Use a single choice for both AI engines on every Workspace read."""
    if any(key.startswith('profile_') for key in query):
        query={key.removeprefix('profile_'):value for key,value in query.items() if key.startswith('profile_')}
    values = public_settings(dict(ai=query.get('ai') != '0',
                                  historical_ai=query.get('historical_ai') != '0',
                                  manual=query.get('manual') != '0',
                                  adjacent_recovery=query.get('adjacent') != '0',
                                  period_recovery=query.get('period_recovery') != '0'))
    return Profile(**values, historical_ai=values['ai'])
