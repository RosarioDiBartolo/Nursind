"""Explicit, resumable publication of managed binary files, preserving Drive IDs.

No remote writes are made by generation or status. A separate write token
keeps the normal read-only scanner/backend credentials unchanged.
"""
from dataclasses import replace
from pathlib import Path
import hashlib
import json
import mimetypes
import os
import re

from core.drive.io_json import write_json
from core.pipeline.fingerprints import file_digest
from core.workspace.delivery import MANIFEST, OUTPUTS

FOLDER='application/vnd.google-apps.folder'
FIELDS='id,name,mimeType,parents,trashed,md5Checksum,version,webViewLink'
ID=re.compile(r'^[A-Za-z0-9_-]+$')
CONFIG='delivery.json'


def folder_id(value):
    value=value.strip().rstrip('/')
    if value.startswith('https://drive.google.com/drive/'):
        value=value.split('?')[0].rstrip('/').rsplit('/',1)[-1]
    if not ID.fullmatch(value):
        raise ValueError('ID cartella Drive non valido')
    return value


def config(block):
    path=block/CONFIG
    if not path.is_file():
        return {}
    result=json.loads(path.read_text(encoding='utf-8-sig'))
    if result.get('drive_folder_id'):
        folder_id(result['drive_folder_id'])
    return result


def bind(block,value):
    ident=folder_id(value)
    current=config(block)
    current['drive_folder_id']=ident
    write_json(str(block/CONFIG),current)
    return dict(drive_folder_id=ident,drive_url=folder_url(ident))


def folder_url(ident):
    return 'https://drive.google.com/drive/folders/'+ident if ident else None


def drive_client():
    from core.drive.auth_service import load_creds
    from core.drive.config import load_google_drive_settings
    from core.drive.drive_client import get_drive_service
    settings=load_google_drive_settings()
    token=os.getenv('NURSIND_DELIVERY_GOOGLE_TOKEN_PATH','token_delivery.json')
    if Path(token).resolve()==Path(settings.token_path).resolve():
        raise ValueError('Il token di pubblicazione deve essere separato dal token di lettura')
    creds=load_creds(settings=replace(settings,token_path=token,
                  scopes=('https://www.googleapis.com/auth/drive',)))
    return get_drive_service(creds)


def children(drive,parent):
    result=[]
    token=None
    while True:
        response=drive.files().list(q=f"'{parent}' in parents and trashed=false",
            fields=f'nextPageToken,incompleteSearch,files({FIELDS})',pageSize=1000,pageToken=token,
            supportsAllDrives=True,includeItemsFromAllDrives=True).execute()
        if response.get('incompleteSearch'):
            raise RuntimeError('Inventario Drive incompleto')
        result.extend(response.get('files',[]))
        token=response.get('nextPageToken')
        if not token:
            return result


def unique(items,name):
    matches=[f for f in items if f['name']==name]
    if len(matches)>1:
        raise ValueError(f'Nome duplicato su Drive: {name}')
    return matches[0] if matches else None


def metadata(drive,ident):
    return drive.files().get(fileId=ident,fields=FIELDS,supportsAllDrives=True).execute()


def md5(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream,'md5').hexdigest()


def read_state(path):
    if not path.is_file():
        return {}
    return json.loads(path.read_text(encoding='utf-8'))


def publish_group(drive,block,group,folder,receipt,*,adopt=False):
    """Update existing IDs only after preflight. Journal each verified upload.

    Google Drive has no transaction covering all files. The remote manifest is
    uploaded last; a partial publication stays partial until retried.
    """
    from googleapiclient.http import MediaFileUpload
    root_id=folder_id(config(block).get('drive_folder_id',''))
    root=metadata(drive,root_id)
    if root.get('trashed') or root.get('mimeType')!=FOLDER:
        raise ValueError('Destinazione Drive non valida')
    found=unique(children(drive,root_id),group)
    if found is None:
        found=drive.files().create(body=dict(name=group,mimeType=FOLDER,parents=[root_id]),
                                  fields=FIELDS,supportsAllDrives=True).execute()
    if found.get('mimeType')!=FOLDER:
        raise ValueError('Destinazione gruppo non è una cartella')
    target=found['id']
    path=block/'.delivery-state'/group/'drive.json'
    state=read_state(path)
    if state and (state.get('root_id')!=root_id or state.get('folder_id')!=target):
        raise ValueError('Destinazione Drive cambiata; verificare il registro locale')
    state.setdefault('root_id',root_id)
    state.setdefault('folder_id',target)
    state.setdefault('files',{})
    known=state['files']
    remote=children(drive,target)
    desired={**receipt['files'],MANIFEST:file_digest(folder/MANIFEST)}
    # Refuse stale count files when the question has been suspended. Never
    # delete or move a remote file automatically.
    obsolete=(OUTPUTS-set(desired))&{f['name'] for f in remote}
    if obsolete:
        raise ValueError('File gestiti non più previsti su Drive: '+', '.join(sorted(obsolete))+
                         '. Archiviare esplicitamente prima di pubblicare.')
    plan=[]
    for name in sorted(desired,key=lambda n:(n==MANIFEST,n)):
        local=folder/name
        if file_digest(local)!=desired[name]:
            raise ValueError(f'File locale cambiato: {name}')
        checksum=md5(local)
        item=unique(remote,name)
        previous=known.get(name)
        if item:
            if not item.get('md5Checksum') or item.get('mimeType','').startswith('application/vnd.google-apps.'):
                raise ValueError(f'File Drive non binario o senza checksum: {name}')
            if previous and item['id']!=previous.get('id'):
                raise ValueError(f'ID Drive sostituito: {name}')
            if item['md5Checksum']!=checksum:
                if not previous and not adopt:
                    raise ValueError(f'Consegna Drive preesistente: usare --adopt-existing dopo verifica ({name})')
                if previous and item['md5Checksum'] not in (previous.get('md5'),previous.get('pending_md5')):
                    raise ValueError(f'File Drive modificato esternamente: {name}')
        elif previous and previous.get('id'):
            raise ValueError(f'File Drive gestito mancante: {name}')
        plan.append((name,local,checksum,item))
    state['status']='publishing'
    state['pending_fingerprint']=receipt['fingerprint']
    write_json(str(path),state)
    uploaded=unchanged=0
    for name,local,checksum,item in plan:
        if item and item['md5Checksum']==checksum:
            verified=metadata(drive,item['id'])
            unchanged+=1
        else:
            if item:
                fresh=metadata(drive,item['id'])
                if (fresh.get('version')!=item.get('version') or fresh.get('md5Checksum')!=item['md5Checksum']
                        or fresh.get('trashed') or target not in fresh.get('parents',[])):
                    raise ValueError(f'File Drive cambiato durante pubblicazione: {name}')
            known[name]=dict(id=item['id'] if item else None,md5=item['md5Checksum'] if item else None,
                             pending_md5=checksum)
            write_json(str(path),state)
            media=MediaFileUpload(str(local),mimetype=mimetypes.guess_type(name)[0] or 'application/octet-stream',
                                  resumable=True)
            if item:
                response=drive.files().update(fileId=item['id'],media_body=media,
                              fields=FIELDS,supportsAllDrives=True).execute()
            else:
                response=drive.files().create(body=dict(name=name,parents=[target]),media_body=media,
                              fields=FIELDS,supportsAllDrives=True).execute()
            verified=metadata(drive,response['id'])
            uploaded+=1
        if (verified.get('md5Checksum')!=checksum or verified.get('name')!=name
                or verified.get('trashed') or target not in verified.get('parents',[])):
            raise ValueError(f'Verifica caricamento Drive fallita: {name}')
        known[name]=dict(id=verified['id'],md5=checksum,sha256=desired[name],version=verified.get('version'))
        write_json(str(path),state)
    # Verify all IDs again, including earlier files. Never mark a partial
    # upload published just because the last request succeeded.
    for name,_,checksum,_ in plan:
        remote_file=metadata(drive,known[name]['id'])
        if (remote_file.get('md5Checksum')!=checksum or remote_file.get('name')!=name
                or remote_file.get('trashed') or target not in remote_file.get('parents',[])):
            raise ValueError(f'Verifica finale Drive fallita: {name}')
    state.update(status='published',fingerprint=receipt['fingerprint'],
                 manifest_sha256=desired[MANIFEST])
    state.pop('pending_fingerprint',None)
    write_json(str(path),state)
    return dict(status='published',uploaded=uploaded,unchanged_files=unchanged,drive_url=folder_url(target))
