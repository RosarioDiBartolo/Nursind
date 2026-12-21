"""Shared CLI input for C5 group and filter selections."""
import argparse
import json


def _selection(value):
    try:
        selection = json.loads(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError('Selezione C5: JSON non valido') from exc
    if not isinstance(selection, dict) or selection.keys() - {'group_by', 'group', 'filters'}:
        raise argparse.ArgumentTypeError('Selezione C5: chiavi ammesse group_by, group, filters')
    if (not isinstance(selection.get('group_by', 'none'), str)
            or not isinstance(selection.get('filters', {}), dict)
            or 'group' in selection and not isinstance(selection['group'], dict)):
        raise argparse.ArgumentTypeError('Selezione C5: tipi di gruppo o filtri non validi')
    return selection


def add_selection_options(parser):
    parser.add_argument('--expected', type=int, help='Revisione Workspace attesa')
    parser.add_argument('--page', action='append', default=[])
    parser.add_argument('--selection', type=_selection, default={},
                        help='Selezione C5 in JSON con group_by, group e filters')
