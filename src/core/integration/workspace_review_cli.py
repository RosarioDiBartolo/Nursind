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


def add_selection_options(parser, *, allow_ready=False):
    parser.add_argument('--expected', type=int, help='Revisione Workspace attesa')
    parser.add_argument('--page', action='append', default=[])
    mode = parser.add_mutually_exclusive_group() if allow_ready else parser
    mode.add_argument('--selection', type=_selection, default={},
                      help='Selezione C5 in JSON con group_by, group e filters')
    if allow_ready:
        mode.add_argument('--ready', dest='selection', action='store_const', const={'ready': True},
                          help='Solo READY esplicite. Richiede --expected, un --lot e uno o più --page')
