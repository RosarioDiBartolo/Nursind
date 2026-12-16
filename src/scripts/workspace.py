"""Run the installed Workspace CLI directly from a checkout."""
from _bootstrap import bootstrap
bootstrap()

from core.workspace.cli import main

if __name__=='__main__':
    raise SystemExit(main())
