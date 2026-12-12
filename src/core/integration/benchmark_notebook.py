"""Build a self-contained CPU Colab notebook embedding the canonical read-only helpers."""
from pathlib import Path

from core.drive.io_json import write_json
from core.pipeline.progress import progress_operation


def build_notebook(destination):
    root = Path(__file__).resolve().parents[3]
    modules = [
        'drive/fs_utils', 'drive/io_json', 'drive/logging_utils',
        'pipeline/progress', 'pipeline/completion', 'pipeline/fingerprints',
        'semantic/anchors', 'semantic/models', 'integration/spatial_reconciliation',
        'integration/observation_contract', 'integration/observation_adapters',
        'integration/benchmark_input', 'integration/benchmark_drive',
        'integration/benchmark_comparison', 'integration/openai_diagnostics',
        'integration/openai_benchmark']
    with progress_operation('Build OpenAI CPU notebook', total=len(modules)) as progress:
        sources = {}
        for module in modules:
            name = 'core/' + module + '.py'
            sources[name] = (root / 'src' / name).read_text(encoding='utf-8')
            progress.advance()
        cells = []

        def add(kind, source):
            cell = dict(cell_type=kind, metadata={}, source=source.strip()+'\n')
            if kind == 'code':
                cell.update(execution_count=None, outputs=[])
            cells.append(cell)

        add('markdown', '''# Nursind — benchmark OpenAI GPT-5 mini (CPU)
Runtime Colab: **Python 3, CPU / nessun acceleratore**. Nessun modello locale o GPU.
Le chiamate API OpenAI sono a pagamento, separate dall'abbonamento ChatGPT.

Il modello vede **solo il PDF originale monopagina**: ora, verso e giorno,
senza coordinate, date complete, contesto del parser o CSV precedenti.
Il programma aggiunge identita, digest, revisione, modello e stato tecnico.
Le osservazioni non approvano correzioni e non modificano lo storico Nursind.

Input esistenti: cartelle `review_batches` e `ground_truth` gia indicate.
I CSV sono revisioni AI precedenti: **non sono una trascrizione completa certificata**.
Il confronto misura accordo sulle tuple (ora, verso, giorno), non accuratezza assoluta.
Il digest sorgente e quello del manifest ufficiale; SHA-256 del PDF esportato
e registrato separatamente. L'originale multipagina non viene riscaricato per riverificarlo.

I moduli canonici necessari sono incorporati: non serve clonare il repository.
Chiave in Colab Secrets `OPENAI_API_KEY` oppure inserimento nascosto.
Eseguire le celle in ordine. Il primo pilot limita l'inferenza a **5 pagine del batch 1**.''')
        add('code', '%pip -q install "openai>=2,<3" "google-api-python-client>=2,<3"')
        add('code', '''from pathlib import Path
import json, sys, logging
from google.colab import auth, drive, userdata
import google.auth
from googleapiclient.discovery import build
auth.authenticate_user()
drive.mount('/content/drive')
credentials, _ = google.auth.default()
service = build('drive', 'v3', credentials=credentials, cache_discovery=False)
logging.getLogger('httpx').setLevel(logging.WARNING)
logging.getLogger('httpcore').setLevel(logging.WARNING)''')
        add('code', 'SOURCES = '+repr(sources)+'''
runtime = Path('/content/nursind-openai-runtime')
for name, source in SOURCES.items():
    target = runtime / name
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(source, encoding='utf-8')
sys.path.insert(0, str(runtime))
from core.drive.logging_utils import setup_logging
from core.integration.benchmark_drive import download_folder, mounted_folder
from core.integration.benchmark_input import benchmark_pages
from core.integration.openai_benchmark import run_benchmark
from core.integration.openai_diagnostics import check_model_access
from core.integration.benchmark_comparison import compare_previous
setup_logging(False, force=True)''')
        add('code', '''# Configurazione: mantenere RUN_ID per riprendere la stessa prova.
MODEL = 'gpt-5-mini'
RUN_ID = 'openai-gpt5mini-time-direction-day-v1'
BATCH_FOLDER_ID = '1yY3EkVqm_qLzO9ptnfzcI5t5F7Ai3mVW'
REFERENCE_FOLDER_ID = '17sLnA1sM3xfYoryc55FcpLzPim_Yu23S'
DESTINATION_FOLDER_ID = '13bIdwpPblxneBpZWVmTdmvbjrk6ix9Hr'
BATCH_NAMES = ['batch_BENEVENTO_1']  # [] per tutti i batch
MAX_PAGES = 5  # None per tutte le pagine selezionate
MAX_OUTPUT_TOKENS = 8000
RETRY_FAILED = False  # True solo per ripetere esplicitamente errori/troncamenti/incerti
output = mounted_folder(service, DESTINATION_FOLDER_ID) / 'openai_benchmark' / RUN_ID
print('Output separato:', output)''')
        add('code', '''# Scarica solo copie locali: nessuna modifica alle due cartelle di input.
zip_paths = download_folder(service, BATCH_FOLDER_ID, '/content/nursind-inputs/batches', '.zip')
csv_paths = download_folder(service, REFERENCE_FOLDER_ID, '/content/nursind-inputs/references', '.csv')
selected = sorted([p for p in zip_paths if not BATCH_NAMES or p.stem in BATCH_NAMES])
if not selected or (BATCH_NAMES and set(BATCH_NAMES) - {p.stem for p in selected}):
    raise ValueError('Batch richiesti non trovati')
pages = benchmark_pages(selected)
if MAX_PAGES is not None:
    if MAX_PAGES < 1:
        raise ValueError('MAX_PAGES deve essere positivo o None')
    pages = pages[:MAX_PAGES]
if not pages:
    raise ValueError('Nessuna pagina disponibile')
print(f'Inventario pronto: batch={len(selected)}, pagine selezionate={len(pages)}, riferimenti={len(csv_paths)}')''')
        add('markdown', '''## Verifica accesso API (nessuna inferenza)
La prima cella controlla il modello tramite GET /models/gpt-5-mini: non invia PDF
e non avvia generazioni a pagamento. Se fallisce, fermarsi e leggere codice/HTTP.
Un 404 puo indicare modello inesistente o non accessibile alla chiave/progetto.
La chiave deve provenire da platform.openai.com; l'abbonamento ChatGPT non basta.

La cella successiva avvia l'inferenza sulle pagine selezionate.
Nessun CSV, testo OCR o evento del parser viene incluso nella richiesta.
Risposte complete gia salvate vengono riusate; errori e richieste interrotte
non sono reinviati con `RETRY_FAILED=False`. Non eseguire contemporaneamente
due notebook con lo stesso RUN_ID. Per una prova indipendente usare un nuovo RUN_ID.
Non mostrare ne salvare la chiave API nel notebook.''')
        add('code', '''import os
from getpass import getpass
from openai import OpenAI
try:
    api_key = userdata.get('OPENAI_API_KEY')
except Exception:
    api_key = os.environ.get('OPENAI_API_KEY')
if not api_key:
    api_key = getpass('OpenAI API key: ')
if not api_key.strip():
    raise ValueError('Chiave API mancante')
client = OpenAI(api_key=api_key.strip(), base_url='https://api.openai.com/v1',
                timeout=180, max_retries=0)
del api_key
access = check_model_access(client, MODEL)
print('Controllo modello:', access)
if access['status'] != 'ok':
    client.close()
    raise RuntimeError('Accesso modello fallito: nessun PDF inviato. Conservare il codice diagnostico qui sopra.')''')
        add('code', '''# Eseguire solo dopo il controllo modello riuscito.
if access['status'] != 'ok' or client.is_closed():
    raise RuntimeError('Eseguire prima la cella di verifica accesso API')
with client:
    report = run_benchmark(pages, output, client, run_id=RUN_ID, model=MODEL,
        max_output_tokens=MAX_OUTPUT_TOKENS, retry_failed=RETRY_FAILED)
print('Esito:', report['status'], '|', report['counts'])
print('Osservazioni:', output / 'observations.json')
print('Report tecnico e consumi:', output / 'report.json')''')
        add('code', '''payload = json.loads((output / 'observations.json').read_text(encoding='utf-8'))
comparison = compare_previous(payload, csv_paths, output / 'comparison.json')
comparable = [p for p in comparison['pages'] if p['comparable']]
print('Confronto con revisioni AI precedenti: pagine confrontabili', len(comparable))
print('Eventi di riferimento ritrovati:', sum(p['matched'] for p in comparable))
print('Dettagli:', output / 'comparison.json')
print('Nessuna integrazione importata e nessuna correzione approvata.')''')
        add('markdown', '''## Risultati e passaggio a Nursind
`observations.json` usa gia `nursind.observations.v2`. `pages/<checkpoint>/`
conserva richiesta (senza chiave/PDF base64), risposta originale, tentativi e osservazioni.
`report.json` conserva stato tecnico, ID risposta, modello risolto e token per pagina.
Un elenco vuoto e una lettura senza timbrature soltanto con stato `ok`;
troncamenti, rifiuti, risposte malformate ed errori non attestano pagine vuote.

Sul computer con il lotto corrente, copiare il risultato fuori dagli artefatti e
usare prima `review.py validate <observations.json> --run <run> --lot BENEVENTO`.
Solo dopo la verifica si puo usare `ingest` con gli stessi parametri, poi merge.
Per questi ZIP legacy, non sostituire i CSV attesi dai vecchi batch con JSON.
Le letture alimentano il confronto; le modifiche passano separatamente dal Revision Engine.
Le revisioni/PDF devono corrispondere al manifest: non sostituire gli identificativi
per adattarli a un lotto cambiato. Nessuna di queste operazioni viene eseguita qui.''')
        notebook = dict(nbformat=4, nbformat_minor=5, cells=cells,
            metadata={'colab': {'name': Path(destination).name, 'provenance': []},
                      'kernelspec': {'name': 'python3', 'display_name': 'Python 3'},
                      'language_info': {'name': 'python'}})
        for index, cell in enumerate(cells):
            cell['id'] = f'benchmark-{index:02d}'
        write_json(str(destination), notebook)
        progress.finish(details=f'celle={len(cells)} | output={destination}')
    return destination
