# Recupero OCR e lacune gerarchico (D11)

## Contratto

Il testo estratto rimane immutato. Un token OCR con confidenza < 65, una
lettura esplicita impossibile o una lettura graficamente ambigua è candidato
alla rilettura anche quando il parser non lo considera una timbratura. La
priorità distingue orari, date/numeri rilevanti e altro testo; una confidenza
alta non esclude un carattere ambiguo. Nessuna sostituzione è automatica solo
perché due letture della stessa immagine concordano.

Il parser 1.1.6 aggiunge evidenze per token ambigui e lacune OCR contestuali
nelle fasce di timbratura, senza creare eventi dalle sole ipotesi lessicali.
Il caso Catanzaro `|el955` produce una candidatura vincolata al token e alla
riga; ora resta visibile anche dopo una review generica. Nell'Inspector si può
confermare la lettura esatta senza correggerla, oppure ricostruire la timbratura
con data verificata, orario e direzione esplicitamente scelti. Il singolo gap
si chiude con prova esatta, e torna aperto se viene revocata la revisione.

Il piano gerarchico aggrega tentativi per pagina/riga/regione/token, evita
riletture figlie se un tentativo padre copre esattamente la regione, e mantiene
le singole lacune come obblighi indipendenti. Il piano non è una prova di
copertura. I probe regionali sono proposte; non avviano automaticamente
l'intera riestrazione, non applicano correzioni e non chiudono lacune.

## Sequenza per Blocco 2-input e Blocco 1

1. Completare il lavoro di diagnostica in corso; conservare PDF, OCR, parser,
   integrazioni AI/manuali e revisione Workspace di riferimento. Prima di ogni
   operazione verificare source digest, policy, checkpoint e assenza di writer
   concorrenti.
2. Contare i candidati senza OCR né modifiche: `py src/scripts/recover_ocr.py --run "runs/Blocco 2-input" --plan-only --json`.
   Ripetere per `runs/Blocco 1`. Il piano conta anche le pagine dichiarate
   complete e non è una misura del numero di errori veri. Il comando
   `plan_gap_recovery.py --run "runs/Blocco 2-input" --out runs/diagnostics/gap-plan-b2.json`
   legge le lacune effettive della revisione Workspace corrente; ripetere sul
   primo blocco dopo il relativo aggiornamento.
3. Pilot locale sul lotto Catanzaro: `py src/scripts/recover_ocr.py --run "runs/Blocco 2-input" --lot CATANZARO --reason ambiguous_clock --limit 20 --max-cells 12`.
   Nessuna pubblicazione automatica; verificare i crop originali e i casi
   contrari. Misurare errori reali, letture recuperate e costo/token. Estendere
   prima agli orari ambigui/invalidi, poi alle altre letture a bassa confidenza.
   I checkpoint dei token consentono di ampliare il budget senza ripetere i
   tentativi completati. Il limite di pagine è **per lotto**.
4. Solo con dichiarazione esatta della patch D11 (stesso anno/config e
   fingerprint parser di origine e destinazione, selettore
   `d11_uncertain_ocr_tokens.v1`, scope `page`), calcolare gli elementi da
   riprocessare o riusare prima del parse. Includere pagine incomplete o con
   precedenza non verificata; non falsificare la versione dei risultati riusati.
   Se l'overlay OCR approvato cambia l'input del documento, riparsare quel
   documento con le evidenze conservate. Non forzare un parse integrale per
   una patch. La dichiarazione si configura in `steps.extract_events.parser_patches`.
   I fingerprint dipendono dai byte del checkout: verificare con
   `py src/scripts/parser_compatibility.py --describe-current`.
5. Sincronizzare soltanto le proiezioni interessate, preservando gli ID di
   tutte le fonti attive e misurando READY, gap indipendenti, copertura e
   stati consegna prima/dopo. Da una release vecchia non compatibile,
   ricomporre i documenti non verificabili; non modificare l'indice dietro un
   backend in uso senza coordinare il riavvio. Ripetere su Blocco 1 solo
   dopo aver validato gli esiti di Blocco 2. Nessuna nuova review AI generale.

La data di attivazione dipende dall'esito del pilot e dalla stima dei token,
non dal numero di gap già visibili. Le pagine prive di un token OCR, o con
letture sbagliate ma plausibili, richiedono anche un controllo visivo/strutturale
indipendente. La prima scansione delle righe mancanti non misura queste classi.
