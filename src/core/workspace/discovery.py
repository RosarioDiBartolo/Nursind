"""Shared lot discovery for the API and explicit bulk migration."""
import os
from pathlib import Path


def discover_lots(runs, block=None):
    root=Path(runs).resolve()
    scope=(root/block).resolve() if block else root
    if not scope.is_relative_to(root):
        raise ValueError('Invalid block scope')
    lots={}
    for parent,directories,_ in os.walk(scope):
        base=Path(parent)
        if 'documents' in directories and (base/'documents/docs').is_dir():
            lots[base.relative_to(root).as_posix()]=base
            if base.name=='artifacts':
                directories.clear()
                continue
        directories[:]=[d for d in directories if not d.startswith('.') and
            d not in {'documents','generations','node_modules','docs','review','censimento','Consegna-v2'}]
    return lots
