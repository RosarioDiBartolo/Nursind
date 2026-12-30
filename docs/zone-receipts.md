# Controlli delle zone in Inspector

Consegna preparatoria su fixture. Le patch sono da applicare separatamente nel
backend e nel submodule Explorer dopo il coordinamento del writer. Nessuna
migrazione. Conservare i checkpoint originali e il catalogo sigillato. Questo
indice ricostruibile non è una copia di sicurezza.

* E2-W usa il documento già verificato da storage.read e selected. Le decisioni
  del parser rimangono diagnostiche.
* A2-night usa la chiave fisica in checkpoint.sqlite e i receipt regionali per
  le letture locali. I negativi storici e prior_overlap non soddisfano richieste.
  regional accetta anche ricevute identity singole già individuate dal chiamante.
* INK legge solo manifest, shard e pagina compressa del catalogo ink-3759-v4.
  Configurare CATALOG in inspector_zones.py con il digest indipendentemente
  verificato dopo la pubblicazione finale. Un file non valido lascia disponibili
  le altre fonti. File UTC indica la modifica dell'archivio. L'ora originale e
  l'evento restano assenti se non attestati dalla fonte.
* ZoneIndex.partition separa richieste già risolte e pendenti senza eseguire OCR.
  Passare frame, zone, stage, versions e inputs della richiesta corrente. Il
  digest Effective e le versioni aggregate delle policy restano dipendenze
  conservative dove manca un'impronta locale. Nessuna revisione globale.
  Riutilizzare un controllo non attesta la copertura della cella. Nessun
  collegamento automatico per sola prossimità a un evento.

Le patch non avviano worker e non cambiano gli stati di revisione. Il chiamante
operativo dovrà ancora collegare partition al pianificatore prima dei lavori.
La verifica usa una directory temporanea esterna al checkout con Python, Git,
Node e submodule disponibile. Eseguire pytest sui file test_zone_receipts.py e
test_inspector_evidence.py. La prova passa dal display del backend a pageEvidence
senza avviare un server o un browser.
