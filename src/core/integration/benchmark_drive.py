"""Read-only acquisition of existing benchmark inputs using the Colab Drive client."""
from pathlib import Path

from core.drive.fs_utils import atomic_output
from core.pipeline.progress import progress_operation

def download_folder(service, folder_id, destination, suffix):
    from googleapiclient.http import MediaIoBaseDownload
    destination = Path(destination)
    paths, token = [], None
    with progress_operation('Benchmark | inventario e download Drive') as progress:
        while True:
            progress.set_activity('attesa elenco file Drive')
            response = service.files().list(q=f"'{folder_id}' in parents and trashed=false",
                fields='nextPageToken,files(id,name,size)', pageSize=1000,
                pageToken=token).execute()
            files = sorted(response.get('files', []), key=lambda f: f['name'])
            for entry in files:
                if not entry['name'].endswith(suffix):
                    continue
                # Remote names never determine a local directory.
                path = destination / entry['id'] / Path(entry['name']).name
                progress.set_activity(f'download file {len(paths)+1} | attesa Drive')
                with atomic_output(path, mode='w+b') as handle:
                    downloader = MediaIoBaseDownload(handle,
                        service.files().get_media(fileId=entry['id']), chunksize=4*1024*1024)
                    done = False
                    while not done:
                        _, done = downloader.next_chunk()
                paths.append(path)
                progress.advance()
            token = response.get('nextPageToken')
            if not token:
                break
        progress.finish(details=f'file={len(paths)} | output={destination}')
    return paths


def mounted_folder(service, folder_id, mount='/content/drive'):
    """Resolve the supplied My Drive folder ID, never guess its display path."""
    root = service.files().get(fileId='root', fields='id').execute()['id']
    names, seen = [], set()
    with progress_operation('Benchmark | risoluzione cartella output Drive'):
        while folder_id != root:
            if folder_id in seen:
                raise ValueError('Gerarchia Drive ciclica')
            seen.add(folder_id)
            item = service.files().get(fileId=folder_id, fields='name,parents,mimeType').execute()
            if item['mimeType'] != 'application/vnd.google-apps.folder' or len(item.get('parents', [])) != 1:
                raise ValueError('Serve una cartella montata in My Drive; verificare percorso output')
            if item['name'] in ('.', '..') or '/' in item['name']:
                raise ValueError('Nome cartella Drive non rappresentabile nel mount')
            names.append(item['name'])
            folder_id = item['parents'][0]
    path = Path(mount, 'MyDrive', *reversed(names))
    if not path.is_dir():
        raise ValueError('Cartella Drive non visibile nel mount')
    return path
