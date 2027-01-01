# Confronto diagnostico dei movimenti già attivi

`core.workspace.medium_compare.diagnose_movements` cerca tra i movimenti del parser privi
di collegamento AI una seconda tupla già attiva nella stessa posizione. L'analisi usa
soltanto le prove locali di una selezione autorizzata. Non apre PDF, non consulta altre
pagine, non effettua OCR e non modifica ricevute, eventi, conteggi o stati.

## Perimetro e sigilli

Partire esclusivamente da ricevute originali già ritirate, verificate e ammesse allo studio
complementare. Escludere copie, prenotazioni, sospesi, prove precedenti e qualunque chiave
non autorizzata prima di fornire la selezione. Conservare separatamente i due sigilli
del perimetro approvato. Calcolarli dalla lista da verificare durante il controllo
renderebbe inefficace la verifica.

- `receipts` associa ogni chiave fisica `sha256-pagina` (pagina da 1) al suo
  `receipt_sha256` già verificato. Includere solo pagine con eventi attivi
  `parser_id=movement_list` in `ready_projection`.
- `expected_scope` è lo SHA-256 delle chiavi intere in ordine lessicografico,
  codifica UTF-8, separatore LF senza LF finale.
- `expected_receipts` è il risultato di `core.pipeline.fingerprints.fingerprint`
  sul dizionario approvato. Le due revisioni attese sono obbligatorie.

```python
from core.workspace.medium_compare import diagnose_movements

report = diagnose_movements(
    receipts=approved_receipts, expected_scope=scope_digest,
    expected_receipts=receipt_digest, workspace=workspace_path,
    medium=medium_root, archive=archive_pages_csv,
    expected_revision=workspace_revision, expected_archive_revision=archive_revision,
)
```

La funzione controlla la selezione intera prima di caricare i layout. Rifiuta
alias, pagine archiviate o in revisione, blind, studi precedenti, riserve, errori,
sospesi, storia incerta, interventi manuali anche inattivi e riferimenti ambigui.
La consultazione di materiale già verificato è limitata alla finalità complementare
autorizzata. Il controllo si interrompe anche se variano revisioni, prove o parser.
Il risultato resta in RAM. `digest` è il fingerprint del risultato privo di quel campo.

## Lettura del risultato

Ogni pagina riporta i controlli concordi e gli ID privi di collegamento AI.
`alternative` identifica un altro ID già attivo, con la stessa direzione esplicita,
valore differente e posizione verificata. Serve almeno un movimento concorde sulla
stessa pagina. `summary` distingue alternative e sospesi e contiene i sigilli LF
degli ID. Il sigillo delle coppie usa `id_parser + ":" + id_ai` completi.
`conflicting_id` segnala la coincidenza di posizione con una discordanza oraria
comune alle due letture. Evitare doppi conteggi.

Si richiedono le tre celle esplicite di data completa, ora con separatore e verso
intero, su entrambi i layout a orientamento zero. La data è a sinistra. La riga
è entro 0,005 in verticale dal centro dell'ancora storica. L'impaginazione in linea
ha il verso a destra entro 0,080 e prevale sull'ipotesi verticale. Le due letture
devono concordare sul modello. Nel modello verticale il verso è sotto l'ora a
distanza fra 0,007 e 0,020 e scarto orizzontale sotto 0,070, con controllo inverso.
Le distanze sono fra centri in coordinate normalizzate. Ulteriori parole a meno
di 0,015 in orizzontale e 0,0055 in verticale rendono ambigua la cella.

Il confronto esige centri reciproci biunivoci per ciascuna cella e per il legame
dell'orario con la posizione AI. La tupla storica deve coincidere con quella
del parser. Quella di Medium deve coincidere con una sola osservazione AI e con
un unico evento attivo di origine AI privo di altra ancora. Si escludono versi
dedotti, terze ancore e molteplicità ambigue nel foglio.

`parser_counts` contiene le frequenze delle due tuple, prima quella del parser e
poi quella alternativa, prima sul layout storico e poi su Medium. Un valore
`[1, 0, 0, 1]` registra il passaggio completo. Il controllo geometrico e la
riproduzione del parser restano distinti. `context` segnala il numero di altre date
dello stesso anno e mese nella colonna e gli scarti rispetto alle date leggibili
vicine. Uno scarto negativo richiede cautela. Nessuna data mancante viene
integrata per continuità. Un'alternativa richiede ancora verifica dell'impatto,
delle ripetizioni fra pagine e delle autorizzazioni prima di una decisione.
