# Registro operativo dei recuperi

### Salti interni nel calendario e verifica delle pagine READY

- Ogni pagina fisica si conta una sola volta per impronta del PDF e numero di pagina. Il controllo comprende tutti i riferimenti in Explorer, anche quando rimandano a lotti diversi.
- Un giorno assente dalla griglia può avere timbrature già presenti in Effective. Il riscontro riguarda l’intera pagina e confronta ogni occorrenza per identità, data, ora, verso e provenienza. Due timbrature allo stesso minuto richiedono posizioni distinte sul documento.
- Il controllo ha distinto le conferme già registrate dalle transizioni di stato. Le segnalazioni prive di autorizzazione restano sospese. Le prove per pagina sono conservate localmente.

### Stato READY per una lettura AI salvata

- La decisione esplicita sullo stato operativo conserva il risultato originale, anche quando la lettura è parziale. Le prove di copertura integrale restano distinte.
- La pubblicazione controlla la revisione e le impronte di pagina, fonti, dettagli e timbrature. Se cambiano i dati, la vecchia decisione non è trasferibile. Il registro delle modifiche collega ogni decisione alla pagina interessata.
- La verifica confronta tutte le timbrature osservate con le occorrenze effettive e mantiene separate le correzioni manuali e le segnalazioni ancora da risolvere.
