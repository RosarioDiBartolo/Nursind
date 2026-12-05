"""Only three structural engines are eligible for routing."""
from functools import lru_cache

from .explicit_punches import ExplicitPunchesEngine
from .column_punches import ColumnPunchesEngine
from .movement_list import MovementListEngine


@lru_cache(maxsize=1)
def load_parsers():
    return (ExplicitPunchesEngine(), ColumnPunchesEngine(), MovementListEngine())
