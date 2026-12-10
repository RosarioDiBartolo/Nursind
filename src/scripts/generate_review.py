"""Generate or extend the persistent review workspace."""
from _bootstrap import bootstrap
bootstrap()
import sys
from integration import main

if __name__ == '__main__':
    sys.exit(main(['create-review','--require-semantic',*sys.argv[1:]]))
