# Verifica fisica delle pagine senza testo né immagini

Il tool legge soltanto i record `no_text_no_image` del source_scope verificato
del journal, massimo 105. Consulta prima le ricevute raster esistenti per
lot/ref e confronta SHA e pagina; non interpreta l'assenza di candidati come
bianco. Un frame non verificato resta evidenza storica insufficiente.

```powershell
.venv\Scripts\python.exe src/scripts/audit_attendance_blank_pages.py --journal runs/diagnostics/attendance-discovery/3541/9e9e50c640ade54f74d356effba18be2d8f920eb2907c21f4d66a8c21a7098ce/journal.sqlite --sources runs/sources --visual runs/diagnostics/visual-coverage-v1-rev3505/all.sqlite --output runs/diagnostics/attendance-discovery/3541/9e9e50c640ade54f74d356effba18be2d8f920eb2907c21f4d66a8c21a7098ce/blank-audit-v1 --revision 3541 --policy 9e9e50c640ade54f74d356effba18be2d8f920eb2907c21f4d66a8c21a7098ce
```

Verifica l'hash PDF tramite `PDFSources`; un solo worker renderizza il frame PDF
orientato a 144 dpi, annotazioni incluse, senza OCR. Registra hash del raster,
dimensioni/cropbox/rotazione, numero di pixel non bianchi e conteggi di testo,
vettori, immagini, annotazioni e widget. Non salva testo né immagini raster.

- `WHITE_RASTER`: tutti i pixel sono 255 e nessun testo/vettore/annotazione/widget.
- `VISIBLE_CONTENT`: raster con pixel non bianchi, senza tali oggetti PDF.
- `VECTOR_TEXT_OR_ANNOTATIONS`: presenza di almeno uno di tali oggetti; il
  campo `raster_status` distingue comunque pixel bianchi/visibili.
- `RENDER_FAILURE`: fonte assente, hash errato o rendering non disponibile.

Sono osservazioni fisiche alla risoluzione dichiarata, non attestazioni di
completezza. Tutte le pagine mantengono `status=HOLD`. Nessuna revisione, evento,
consegna, classificazione LIVE o dato AI/manuale viene scritto.

Una seconda esecuzione riusa ricevute proprie solo se identità del journal,
SHA della fonte nuovamente verificato, producer e fingerprint della ricevuta
corrispondono. Le ricevute non verificabili vengono ricostruite.

INFO con heartbeat durante attese su stderr; una riga di esito per default
e con `--verbose`. Solo `--json` emette il report completo, con dettagli per
pagina. Exit 0: controllo concluso; 2: fallimenti parziali mantenuti HOLD;
1: contratto di input non verificato o errore globale. Il report locale è
`summary.json` nella directory separata indicata, mai nel journal originale.

Esecuzione verificata rev3541: 105/105 render in 27 secondi, zero errori.
Il censimento precedente corrispondeva a tutti gli SHA/pagina ma aveva zero
frame verificati. Il nuovo controllo rileva 75 raster con pixel visibili e
30 interamente bianchi; 25 di questi ultimi hanno comunque tracciati vettoriali.
In totale 100 pagine contengono vettori, 5 risultano WHITE_RASTER senza gli
oggetti controllati; nessuna contiene testo estratto, immagini, annotazioni o
widget. I 105 HOLD sono preservati, comprese le cinque osservazioni bianche.

Per Explorer, `core.workspace.attendance_blank_summary.summary(workspace,
revision,lot,ref,page)` verifica producer, ricevuta, identità del journal e
binding SHA/pagina prima di esporre `visible_content` e
`vectors_on_white_raster`. Un risultato non verificato restituisce `null`,
mai `false` come supposizione di bianco. `frame_pdf` è distinto dal frame OCR;
`operational_state_unchanged=true` e `status=HOLD` restano sempre espliciti.
