"""Local Jupyter presentation of the same benchmark; import live shared code."""


def local_cells(cells):
    """Replace Colab setup/I/O only; retain shared API, inference and comparison cells."""
    replacements = {
        0: '''# Nursind — OpenAI Batch API, GPT-6.1 Terra (CPU)
Aprire questo notebook in VS Code/Jupyter e selezionare il kernel Python `.venv`
del progetto. Nessuna GPU, autenticazione Google o cartella Drive richiesta.
Usa la vera OpenAI Batch API con sconto del 50% rispetto alle richieste Standard.
I file vengono inviati direttamente a OpenAI, senza upload a Colab o Drive.

Il modello legge solo il PDF monopagina originale: **periodo YYYY-MM della pagina,
giorno, ora, verso letto, data completa direttamente leggibile e bbox dell'orario**.
Il verso deriva da etichette, colonne o legenda, mai dall'alternanza. Campi
illeggibili o localizzazione incerta restano null. bbox normalizzato 0..1,
origine alto-sinistra: posizione dichiarata, non verificata. Nessun contesto
del parser viene inviato. Identita, revisione, digest e stato
tecnico vengono dal programma. Nessuna lettura approva o applica correzioni.
I CSV precedenti sono riferimenti AI potenzialmente parziali, non un gold standard.

Il codice condiviso viene importato direttamente da `src/core`, senza copie
incorporate. Legge direttamente `runs/review-blocco-2.zip`, senza caricamenti.
Una sola passata, output minimo e checkpoint locali. MAX_PAGES=None usa tutto
il pacchetto; impostare 5 per un pilot.
La chiave viene letta da `OPENAI_API_KEY`, dal `.env` del progetto oppure
richiesta con inserimento nascosto. Non scriverla nelle celle.
Eseguire le celle in ordine. La preparazione del piano e locale; solo la cella
**Invia e monitora Batch API** avvia job a pagamento. Finestra di completamento:
24 ore per job accettato. I limiti di coda possono richiedere piu ondate.
I job gia accettati continuano sul server anche se il notebook viene fermato;
quelli ancora pending richiedono che il monitoraggio venga ripreso.
La review usa lo stesso contratto della prova di 5 pagine in fondo al notebook.
Per la sola prova saltare le celle di preparazione/invio Batch: non usare Esegui tutto.
Il nuovo RUN_ID v6 richiede nuove letture; non riusa o cancella le risposte v5.''',
        1: '''# Installazione nel kernel selezionato (nessun pacchetto GPU).
%pip -q install "openai>=2,<3" "python-dotenv>=1,<2" "PyMuPDF>=1.24"''',
        2: '''from pathlib import Path
import json, sys, logging
# Se il kernel parte fuori dal progetto, impostare qui REPO_ROOT manualmente.
REPO_ROOT = next((p for p in (Path.cwd(), *Path.cwd().parents)
    if (p / 'src/core/integration/openai_benchmark.py').is_file()), None)
if REPO_ROOT is None:
    raise RuntimeError('Aprire il notebook dal progetto Nursind o impostare REPO_ROOT')
print('Progetto:', REPO_ROOT)
print('Kernel Python:', sys.executable)''',
        3: '''sys.path.insert(0, str(REPO_ROOT / 'src'))
from dotenv import load_dotenv
from core.drive.logging_utils import setup_logging
from core.integration.benchmark_input import benchmark_pages
from core.integration.openai_batch_plan import prepare_batch_run
from core.integration.openai_batch import advance_batches, wait_for_batches
from core.integration.openai_diagnostics import check_model_access
load_dotenv(REPO_ROOT / '.env', override=False)
setup_logging(False, force=True)
logging.getLogger('httpx').setLevel(logging.WARNING)
logging.getLogger('httpcore').setLevel(logging.WARNING)''',
        4: '''from core.integration.benchmark_extended_contract import CONTRACT as REVIEW_CONTRACT
MODEL = 'gpt-6.1-terra'
REASONING_EFFORT = 'low'
RUN_ID = 'openai-gpt61terra-local-batch-period-position-v6'
PACKAGE_PATH = REPO_ROOT / 'runs/review-blocco-2.zip'
MAX_PAGES = None  # tutte le pagine del pacchetto; 5 per un pilot
MAX_OUTPUT_TOKENS = 8000
MAX_REQUESTS_PER_BATCH = 100
MAX_INFLIGHT_BATCHES = 4  # ridurre se il limite token accodati dell'account e basso
POLL_SECONDS = 60
output = REPO_ROOT / 'runs/openai-benchmark-local' / RUN_ID
print('Output separato:', output)''',
        5: '''# Inventario locale: non esegue inferenze e non modifica il pacchetto.
if not PACKAGE_PATH.is_file():
    raise FileNotFoundError(f'Pacchetto ZIP non trovato: {PACKAGE_PATH}')
print(f'Pacchetto locale: {PACKAGE_PATH.name} ({PACKAGE_PATH.stat().st_size/1e9:.2f} GB)')
csv_paths = []  # il pacchetto semplice non richiede CSV precedenti
pages = benchmark_pages([PACKAGE_PATH])
if MAX_PAGES is not None:
    if MAX_PAGES < 1:
        raise ValueError('MAX_PAGES deve essere positivo o None')
    pages = pages[:MAX_PAGES]
if not pages:
    raise ValueError('Nessuna pagina disponibile')
print(f'Inventario pronto: pagine uniche selezionate={len(pages)}')
print('Nessun upload effettuato: solo la cella di invio Batch API inviera i job a OpenAI.')''',
    }
    for index, source in replacements.items():
        cells[index]['source'] = source.strip() + '\n'
    cells[7]['source'] = cells[7]['source'].replace(
        "try:\n    api_key = userdata.get('OPENAI_API_KEY')\nexcept Exception:\n    api_key = os.environ.get('OPENAI_API_KEY')",
        "api_key = os.environ.get('OPENAI_API_KEY')")
    cells[7]['source'] = cells[7]['source'].replace('timeout=180','timeout=300')
    cells[6]['source'] = '''## Controllo accesso (nessuna inferenza)
La cella seguente legge solo i metadati del modello e verifica la data di ritiro.
Non carica PDF e non crea job. Il successo non garantisce quota Batch disponibile.
'''
    cells[8]['source'] = '''# Preparazione locale: nessuna API di generazione o upload.
plan = prepare_batch_run(pages, output, run_id=RUN_ID, model=MODEL,
    reasoning_effort=REASONING_EFFORT, max_output_tokens=MAX_OUTPUT_TOKENS,
    max_requests=MAX_REQUESTS_PER_BATCH, contract=REVIEW_CONTRACT)
print('Piano Batch:', plan)
'''
    cells[9]['source'] = '''# INVIA E MONITORA BATCH API: questa cella crea job a pagamento scontati.
# Puo essere interrotta e rilanciata: non reinvia i job gia noti.
if access['status'] != 'ok' or client.is_closed():
    raise RuntimeError('Eseguire prima il controllo accesso API')
report = wait_for_batches(output, client, max_inflight=MAX_INFLIGHT_BATCHES,
                          poll_seconds=POLL_SECONDS)
print('Esito Batch:', report['status'], '|', report['counts'])
print('Risultato:', report['output'])
print('Report:', report['report'])
'''
    cells[10]['source'] = '''## Ripresa e risultati
Non cancellare `batch-state.json`: conserva file ID, Batch ID e assegnazioni.
Per un solo controllo senza nuovi invii:
`advance_batches(output, client, max_inflight=MAX_INFLIGHT_BATCHES, submit=False)`.
Per proseguire anche i job pending, rilanciare la cella di invio/monitoraggio.
Non e necessario tenere il PC acceso per i job gia inviati; quelli non ancora
inviati attendono il coordinatore locale. Ogni job ha una finestra di 24 ore.

L'output finale e `observations.json`, nel contratto pubblico v2 gia previsto.
Il periodo letto e una osservazione `type=period, value=YYYY-MM`; date e bbox
restano quelle dichiarate dal modello, senza completamenti automatici. Il profilo
period-position-v1 e salvato nel piano e nel report. Le run v5 restano separate.
Durante l'elaborazione viene salvato `observations.partial.json`, distinto dal
file finale. Errori, scadenze e pagine mancanti non diventano pagine senza timbrature.
Un invio con esito incerto viene cercato tramite metadata del job: mai reinviato
alla cieca. Se resta `needs_attention`, leggere il report prima di proseguire.
Gli errori di upload (prima della creazione job) possono essere ritentati
esplicitamente con `advance_batches(..., retry_uploads=True)` dopo averne risolto la causa.

Le richieste JSONL vengono create una per job e rimosse dopo la conferma del Batch ID;
restano il pacchetto sorgente, lo stato e i risultati necessari alla verifica.
Il notebook non approva correzioni e non importa automaticamente le letture.
Per generare gli Effective Documents usare `review.py apply observations.json
--package runs/review-blocco-2.zip --run "runs/Blocco 2-input"` dal terminale locale.
Aggiungere `--out-run runs/ai-review-pilot` per una prova separata. Il passo non
chiama API; da effective si prosegue con filter_events.py e la pipeline semantica.
`receive` resta disponibile solo per acquisire letture documentali nello storico.
'''
    cells.append(dict(cell_type='code', metadata={}, execution_count=None, outputs=[], source='''# TEST NUOVO CONTRATTO — SOLO 5 PAGINE (API STANDARD A PAGAMENTO)
# Eseguire setup, inventario e controllo accesso; saltare INVIA E MONITORA BATCH API.
# Questa cella non riprende il batch completo e non modifica il suo RUN_ID.
# Rilanciarla riusa le risposte salvate; nessun retry automatico degli errori.
from core.integration.openai_benchmark import run_benchmark
from core.integration.benchmark_extended_contract import CONTRACT, select_pilot_pages

if access['status'] != 'ok' or client.is_closed():
    raise RuntimeError('Eseguire prima setup, inventario e controllo accesso API')
PILOT_RUN_ID = 'openai-gpt61terra-five-pages-period-position-v1'
pilot_output = REPO_ROOT / 'runs/openai-benchmark-local' / PILOT_RUN_ID
previous_output = REPO_ROOT / 'runs/openai-benchmark-local/openai-gpt61terra-local-batch-minimal-v5'
pilot_pages = select_pilot_pages(pages, previous_output)
print('Prova: 5 pagine con timbrature, preferendo lotti diversi; una richiesta per pagina.')
print('Contratto: periodo YYYY-MM; giorno, ora, verso letto, data direttamente leggibile, bbox.')
print('bbox: [x0,y0,x1,y1] normalizzata, origine alto-sinistra; null se non localizzabile.')
print('Le posizioni dichiarate non sono verificate; nessuna alternanza dei versi nel modello.')
print('Output separato:', pilot_output)
pilot_report = run_benchmark(pilot_pages, pilot_output, client, run_id=PILOT_RUN_ID,
    model=MODEL, reasoning_effort=REASONING_EFFORT, max_output_tokens=MAX_OUTPUT_TOKENS,
    contract=CONTRACT)
print('Esito prova:', pilot_report['status'], '|', pilot_report['counts'])
print('Letture:', pilot_output / 'observations.json')
print('Report e consumi:', pilot_output / 'report.json')
print('Nessuna importazione, correzione approvata o aggiornamento dei conteggi.')
'''))
    return cells
