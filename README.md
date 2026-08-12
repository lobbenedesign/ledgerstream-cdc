# LedgerStream CDC v2.1

**Piattaforma didattica in Python che implementa, in locale e senza Docker obbligatorio, i concetti di Change Data Capture (CDC), streaming di eventi, architettura Medallion (Bronze/Silver/Gold) e un catalogo dati ispirato ad Apache Iceberg.**

*by Lobbene Giuseppe Design — Copyright © 2025. Rilasciato sotto licenza MIT (vedi [LICENSE](LICENSE)).*

Questo documento spiega, in modo onesto e senza enfasi commerciale, cosa è realmente questo software, cosa fa per davvero e cosa invece è illustrativo/simulato, come si installa, come si configura e cosa ci si può fare. Non è un prodotto commerciale né un servizio gestito: è un progetto software completo, gratuito, pensato per essere letto, eseguito, modificato e usato come base di studio o come dimostrazione tecnica.

---

## Indice

1. [A cosa serve questo progetto](#1-a-cosa-serve-questo-progetto)
2. [Cosa fa davvero e cosa è simulato (onestà tecnica)](#2-cosa-fa-davvero-e-cosa-è-simulato-onestà-tecnica)
3. [Architettura e flusso dei dati](#3-architettura-e-flusso-dei-dati)
4. [Struttura del repository](#4-struttura-del-repository)
5. [Requisiti](#5-requisiti)
6. [Installazione e avvio](#6-installazione-e-avvio)
7. [Configurazione](#7-configurazione)
8. [Guida all'uso della dashboard](#8-guida-alluso-della-dashboard)
9. [Uso da riga di comando](#9-uso-da-riga-di-comando)
10. [Test automatici](#10-test-automatici)
11. [Deployment con Docker](#11-deployment-con-docker)
12. [Limiti noti e cose da sapere prima di usarlo](#12-limiti-noti-e-cose-da-sapere-prima-di-usarlo)
13. [Cosa ci si può fare con questo progetto](#13-cosa-ci-si-può-fare-con-questo-progetto)
14. [Licenza](#14-licenza)

---

## 1. A cosa serve questo progetto

**LedgerStream CDC** è un ambiente di lavoro in Python che permette di vedere e manipolare, dal vivo e su un solo computer, l'intera catena di trasformazione dati che nel mondo enterprise viene normalmente costruita con strumenti come Debezium, Apache Kafka, Apache Spark e Apache Iceberg su cluster Docker/Kubernetes pesanti.

In pratica il software:

- mantiene un piccolo database operativo locale (SQLite) con una tabella `orders` (ordini);
- cattura ogni `INSERT`/`UPDATE`/`DELETE` fatto su quella tabella tramite trigger SQL, producendo eventi nel formato standard usato da Debezium (`op`, `before`, `after`, `source`);
- instrada questi eventi verso un broker di streaming interno (in memoria), che valida lo schema di ogni evento, isola i messaggi malformati in una Dead-Letter Queue (DLQ) e prova a "auto-riparare" gli errori più comuni;
- elabora gli eventi validati attraverso tre livelli di maturità dei dati (Bronze grezzo, Silver deduplicato, Gold aggregato per il business), scrivendo file Parquet columnar tramite DuckDB;
- registra ogni elaborazione Silver come uno "snapshot" versionato in un catalogo dati ispirato ad Apache Iceberg, permettendo di confrontare lo stato dei dati in due momenti diversi (una forma semplificata di *time travel*);
- espone tutto questo attraverso una dashboard web (Streamlit) pensata come una "control tower": metriche in tempo reale, esplorazione delle tabelle, editor SQL, ispezione dei livelli Bronze/Silver/Gold, gestione della DLQ e un catalogo di connettori (alcuni realmente funzionanti in locale, altri puramente illustrativi — vedi sezione 2).

**Perché è stato costruito così.** L'obiettivo dichiarato del progetto (si veda il file `richieste.md`, non incluso nel repository pubblico) era prepararsi e fare pratica su un insieme di tecnologie richieste in un ruolo di Data Engineer (CDC, Kafka, Medallion, Apache Iceberg, Spark/DuckDB). Installare e mantenere in funzione uno stack reale — PostgreSQL con replica logica abilitata, un cluster Kafka/Zookeeper, un metastore Iceberg — richiede Docker, diversi container Java e diversi GB di RAM solo per fare pratica. Questo progetto reimplementa gli stessi *concetti* e lo stesso *flusso logico* in Python nativo, così da poter essere eseguito, letto e modificato su qualunque portatile in pochi secondi, senza infrastruttura esterna.

Non è quindi un prodotto pensato per sostituire Kafka, Debezium o Apache Iceberg in produzione: è un simulatore didattico fedele ai concetti, con alcune parti (l'ingestione via SQLite, il broker in memoria, il catalogo Iceberg-like) costruite da zero apposta per essere leggibili e ispezionabili, e altre parti (connettori enterprise verso SAP, mainframe bancari, Snowflake, ecc.) presenti solo come interfaccia illustrativa, per mostrare come si integrerebbero concettualmente in un'architettura più ampia.

---

## 2. Cosa fa davvero e cosa è simulato (onestà tecnica)

Per evitare fraintendimenti, ogni categoria della dashboard ("Configuration Studio") è etichettata **LIVE** o **SIMULATO**. Questa tabella riassume la situazione reale modulo per modulo:

| Componente | Cosa fa realmente | Limiti onesti |
| :--- | :--- | :--- |
| **CDC su SQLite** (`real_cdc.py`) | Trigger SQL reali su una tabella `orders` in SQLite, con modalità WAL attiva. Ogni INSERT/UPDATE/DELETE genera davvero una riga in una tabella di log (`_ledgerstream_cdc_log`), che viene poi letta e trasformata in un evento in stile Debezium. | Non è un parser del formato binario del Write-Ahead Log di SQLite/PostgreSQL: è un'emulazione del comportamento del CDC ottenuta con trigger applicativi, un approccio realistico e usato anche in produzione (trigger-based CDC), ma diverso dal logical decoding di PostgreSQL. |
| **Connettore PostgreSQL reale** (`PostgresCDCConnector` in `real_cdc.py`) | La classe esiste, con firma e commento che documentano come si scriverebbe l'integrazione reale con `psycopg2` e la replica logica (`pg_create_logical_replication_slot`, `pgoutput`). | **Non è implementata**: il metodo `connect_and_stream_wal()` è un metodo vuoto (`pass`) con solo il codice di esempio come commento. Non è collegata alla dashboard. Per usarla davvero occorre completarla e installare `psycopg2-binary` (non incluso in `requirements.txt` di default). |
| **Event Broker & DLQ** (`event_broker.py`) | Vera validazione di schema, vero routing in Dead-Letter Queue, vero circuit breaker che isola un connettore dopo 5 errori consecutivi, vera logica di auto-healing con ri-validazione prima del re-inserimento. I messaggi in DLQ sono persistiti su disco (`data/dlq/*.json`) e ricaricati all'avvio. | Il broker "raw" (i messaggi validi, non la DLQ) vive **solo in memoria per processo**: se riavvii la dashboard, il conteggio degli eventi pubblicati riparte da zero (i file Parquet già scritti su Bronze/Silver/Gold restano invece su disco). Non è un vero cluster Kafka con partizioni, replica o persistenza degli offset tra processi diversi. |
| **Medallion (Bronze/Silver/Gold)** (`medallion_processor.py`) | Scrittura e lettura reali di file Parquet tramite DuckDB, deduplica reale via SQL (`ROW_NUMBER()` per `order_id`), aggregazioni reali (`COUNT`, `SUM`, `AVG`). Include anche una compattazione reale dei tanti piccoli file Bronze in un unico file, con verifica del conteggio righe prima di cancellare gli originali. | Gira su un singolo nodo con DuckDB in-process: non è un cluster Spark distribuito, anche se il linguaggio SQL e il formato Parquet sono compatibili con l'ecosistema reale (potresti aprire questi stessi file con Spark o Trino). |
| **Catalogo "Iceberg"** (`iceberg_storage.py`) | Un vero file di metadata JSON con lista di snapshot, un vero meccanismo di copia fisica dei file Parquet ad ogni commit (quindi il "time travel" è autentico: legge davvero il file Parquet fisico salvato in quel momento), e una vera evoluzione di schema che aggiunge campi ai metadati. | **Non usa la libreria Apache Iceberg** (né `pyiceberg` né un vero REST catalog): è un'implementazione custom che riproduce lo stesso *modello concettuale* (snapshot, schema evolution, time travel) con un JSON e copie di file Parquet, non con il formato di specifica Iceberg (manifest list, manifest file, avro). Non è quindi apribile da Spark/Trino come una vera tabella Iceberg. |
| **Sherlock AI (rilevazione anomalie)** (`sherlock_ai.py`) | Il modello "Isolation Forest" usa realmente `scikit-learn` se disponibile (con fallback statistico se non installato). Il modello "Z-Score" è un vero calcolo statistico. Il modello "Autoencoder" **non è una vera rete neurale**: è un proxy semplificato basato sull'errore quadratico rispetto alla media storica, presentato con terminologia da deep learning per motivi didattici. L'"Ensemble" è una media pesata reale dei tre punteggi. | Il nome "Autoencoder Deep Neural Network" nell'interfaccia è fuorviante rispetto all'implementazione reale (nessuna rete neurale, nessun training, nessun framework ML coinvolto per quel modello specifico). Tienilo presente se lo presenti come feature tecnica. |
| **Security Shield** (`security.py`) | Rate limiting reale (finestra mobile di 1 secondo), verifica reale di firme HMAC-SHA256 a tempo costante, calcolo reale di checksum SHA-256. Il sanitizzatore anti-SQL-injection è reale ma **basato su una lista di parole chiave** (`DROP TABLE`, `UNION SELECT`, ecc.), non su un parser SQL: è un livello di difesa dimostrativo, non un sostituto delle query parametrizzate. | Non usare questo modulo come unica difesa di sicurezza in un sistema reale esposto a Internet: è pensato per mostrare il concetto (rilevazione di pattern pericolosi), non per essere una libreria di sicurezza production-grade. |
| **Ingestione REST esterna** (`external_api.py`, tab "REST API Esterna") | La funzione `ingest_external_api_event()` converte realmente un payload esterno (es. stile Stripe/HubSpot/Zendesk) in un evento CDC valido, e il pulsante di test nella dashboard la richiama davvero. | **Non esiste un vero endpoint HTTP** in ascolto su `/api/v1/cdc/events`: Streamlit non espone rotte REST custom. Il comando `curl` mostrato in dashboard e nella guida documenta solo la *forma del payload* atteso; per renderlo davvero raggiungibile via rete occorre montare questa stessa funzione dietro un web server separato (es. FastAPI). Questo è dichiarato esplicitamente nell'interfaccia. |
| **OpenMetadata / Data Governance** (`external_api.py`, tab "OpenMetadata Governance") | Costruisce un payload reale di lineage e lo "invia" nella logica applicativa. | La chiamata HTTP vera e propria è commentata nel codice (`# res = requests.post(...)`) e non viene mai eseguita: la funzione restituisce sempre un esito positivo simulato. La dashboard lo dichiara con una nota "chiamata simulata". |
| **Legacy Banking/Mainframe, SAP HANA, Snowflake, Singer/Airbyte, Kafka esterno, Slack Alerting** | Interfacce di configurazione con campi di input, esempi di codice/SQL realistici e pulsanti "Test connessione" che rispondono sempre con un messaggio di simulazione. | Nessuna di queste sezioni si connette a un servizio esterno reale. Sono pensate per mostrare *come si configurerebbe* l'integrazione (quali parametri servono, che comandi SQL/DDL sono coinvolti), non per eseguirla. Nell'interfaccia sono etichettate **SIMULATO**. |
| **Generatore DAG Airflow** | Genera e permette di scaricare per davvero un file `.py` con un DAG Airflow minimale che lancia `python main.py`. | Il file scaricato è un punto di partenza, non un DAG di produzione: non ha retry, alerting, sensori né dipendenze da altri task. |

In sintesi: **la pipeline dati (CDC → broker → DLQ → Bronze/Silver/Gold → catalogo snapshot) è reale, esegue codice vero e produce file reali su disco**; il "catalogo enterprise" nella sezione Configuration Studio è in gran parte un **mockup di interfaccia** utile per capire come si presenterebbe la configurazione di un sistema più ampio, e va presentato come tale.

---

## 3. Architettura e flusso dei dati

```
┌─────────────────────────┐
│ Database Operazionale   │  SQLite in modalità WAL, tabella "orders"
└────────────┬────────────┘
             │ trigger SQL su INSERT/UPDATE/DELETE
             ▼
┌─────────────────────────┐
│ Real CDC Engine          │  src/ledgerstream_cdc/real_cdc.py
│ (RealCDCEngine)          │  legge _ledgerstream_cdc_log, emette eventi
└────────────┬─────────────┘  in stile Debezium (op, before, after, source)
             │
             ▼
┌─────────────────────────┐
│ Event Broker              │  src/ledgerstream_cdc/event_broker.py
│ (EventBroker)              │  valida schema, instrada in DLQ se invalido,
└────────────┬─────────────┘  circuit breaker dopo 5 errori consecutivi
             │ eventi validi
             ▼
┌─────────────────────────┐
│ Medallion Processor        │  src/ledgerstream_cdc/medallion_processor.py
│  Bronze → Silver → Gold    │  Parquet via DuckDB, dedup, aggregazioni
└────────────┬─────────────┘
             │ ogni volta che Silver viene ricalcolato
             ▼
┌─────────────────────────┐
│ Iceberg-style Catalog       │  src/ledgerstream_cdc/iceberg_storage.py
│ (IcebergTableManager)       │  snapshot JSON + copia fisica del Parquet
└────────────┬─────────────┘
             │
             ▼
┌─────────────────────────┐
│ Streamlit Control Tower      │  dashboard.py + ledgerstream_ui/
│ (interfaccia web)             │  monitoraggio, esplorazione, editor SQL
└─────────────────────────┘
```

Un evento CDC segue quindi sempre lo stesso percorso: transazione SQL → trigger → riga di log → evento Debezium-like → validazione nel broker → (se valido) Bronze → Silver → Gold → snapshot nel catalogo. Se un evento non passa la validazione dello schema (es. `order_id` mancante, importo negativo, stato non ammesso), finisce nella Dead-Letter Queue invece che nel Bronze, e resta lì finché non viene riparato manualmente dalla dashboard ("Auto-Healing Replay").

---

## 4. Struttura del repository

```
CHANGE DATA CAPTURE/
├── Avvia LedgerStream CDC.command   # Lanciatore macOS a doppio click
├── Avvia LedgerStream CDC.bat       # Lanciatore Windows a doppio click
├── main.py                        # Entrypoint CLI: esegue la pipeline una volta e stampa un report
├── dashboard.py                   # Entrypoint Streamlit (bootstrap sessione + routing viste)
├── requirements.txt                # Dipendenze runtime
├── requirements-dev.txt            # + pytest, per lo sviluppo/test
├── config.json                     # Configurazione persistita (creata/aggiornata dalla dashboard)
├── Dockerfile / docker-compose.yml # Containerizzazione opzionale
├── LICENSE                          # Licenza MIT
├── README.md                        # Questo file — l'unico Markdown pensato per il repository pubblico
│                                     # (le note di sviluppo/ricerca interne restano locali, escluse da .gitignore)
│
├── src/ledgerstream_cdc/                 # Motore, senza dipendenze da Streamlit
│   ├── config.py                    # Percorsi dati e configurazione (default + config.json)
│   ├── real_cdc.py                  # RealCDCEngine (SQLite/WAL) + PostgresCDCConnector (stub)
│   ├── event_broker.py              # EventBroker: validazione, DLQ, circuit breaker, auto-healing
│   ├── medallion_processor.py       # MedallionProcessor: Bronze/Silver/Gold, compattazione, riconciliazione
│   ├── iceberg_storage.py           # IcebergTableManager: catalogo snapshot in stile Iceberg
│   ├── external_api.py              # ExternalAPIConnector: ingestione payload esterni, template SaaS
│   ├── sherlock_ai.py               # SherlockAIEngine: rilevazione anomalie (vedi limiti in sezione 2)
│   └── security.py                  # SecurityShieldEngine: rate limit, HMAC, sanitizzazione, checksum
│
├── ledgerstream_ui/                     # UI toolkit per la dashboard Streamlit
│   ├── brand.py                     # Nome prodotto, tagline, versione (fonte unica di verità)
│   ├── theme.py                     # Design token + CSS iniettato (tema dark/light)
│   ├── components.py                # Badge, card, KPI, topbar, empty state
│   ├── charts.py                    # Grafici Altair a tema
│   ├── context.py                   # Bundle "Ctx" con i riferimenti a engine/broker/ecc. per le viste
│   └── views/                       # Una vista per ogni sezione della dashboard
│       ├── overview.py              # Control Tower: KPI, riconciliazione, Gold layer
│       ├── cdc_stream.py            # Real CDC Stream: log before/after filtrabile
│       ├── db_studio.py             # DB Studio: esploratore tabelle + editor SQL
│       ├── medallion.py             # Medallion Layers: ispezione Bronze/Silver/Gold
│       ├── iceberg.py               # Iceberg & Time Travel: storico snapshot, diff, DDL
│       ├── dlq.py                   # Smart DLQ: simulazione errori, auto-healing
│       ├── config.py                # Configuration Studio: catalogo connettori (LIVE/SIMULATO)
│       └── guide.py                 # Guida rapida integrata
│
├── tests/                           # Suite pytest (51 test alla data di stesura)
│   ├── conftest.py                  # Fixture per isolare i test dalla cartella data/ reale
│   ├── test_config.py
│   ├── test_event_broker.py
│   ├── test_external_api.py
│   ├── test_medallion_compaction.py
│   ├── test_pipeline_integration.py # Test end-to-end dell'intera pipeline
│   ├── test_security.py
│   └── test_sherlock_ai.py
│
└── data/                            # Storage su disco (creato automaticamente, ignorato da git)
    ├── operational_db.sqlite        # Database operativo + log CDC
    ├── bronze/                      # File Parquet grezzi, uno o più per batch
    ├── silver/                      # orders_silver.parquet (stato deduplicato)
    ├── gold/                        # kpi_revenue_summary.parquet (aggregati)
    ├── iceberg_catalog/             # catalog_metadata.json + snapshots/*.parquet
    └── dlq/                         # Messaggi in quarantena, uno per file JSON
```

---

## 5. Requisiti

- **Python 3.10 o superiore** (progetto testato anche con Python 3.14).
- Nessuna dipendenza da Docker per l'uso quotidiano: le dipendenze Python (`duckdb`, `pandas`, `pyarrow`, `streamlit`, `altair`, `rich`) sono elencate in `requirements.txt` e vengono installate in un ambiente virtuale locale (`venv`) al primo avvio.
- Circa 200 MB di RAM in uso tipico (molto meno di uno stack Kafka/Zookeeper/Spark containerizzato).
- Docker è **opzionale** e serve solo se si vuole containerizzare l'app o affiancarle un broker Kafka/Redpanda reale (vedi sezione 11).

---

## 6. Installazione e avvio

### 6.1 Avvio in un click (consigliato per chi non vuole usare il terminale)

| Sistema | File da aprire con doppio click | Cosa fa |
| :--- | :--- | :--- |
| macOS | `Avvia LedgerStream CDC.command` | Crea (o riusa) l'ambiente virtuale, installa le dipendenze alla prima esecuzione, avvia la dashboard su `http://localhost:8501` |
| Windows | `Avvia LedgerStream CDC.bat` | Stesso comportamento, versione Windows |

Alla prima esecuzione l'installazione delle dipendenze richiede qualche minuto; le esecuzioni successive sono quasi istantanee perché un file marcatore (`venv/.requirements_installed`) evita di reinstallare tutto ogni volta. Per chiudere l'app, torna sulla finestra di terminale che si è aperta e premi `CTRL+C`, oppure chiudi la finestra.

Entrambi gli script controllano anche che l'ambiente virtuale esistente **funzioni davvero** (non solo che la cartella `venv/` esista): se il progetto è stato spostato o rinominato dopo aver creato l'ambiente virtuale (gli eseguibili generati da `venv` contengono un percorso assoluto fisso all'interprete Python), lo script se ne accorge e ricrea l'ambiente da zero automaticamente, invece di fallire con un errore poco chiaro come "No such file or directory".

Requisito unico: Python 3.10+ installato sul sistema (su Windows, durante l'installazione di Python, spuntare "Add python.exe to PATH"). Lo script segnala chiaramente se Python non viene trovato.

### 6.2 Avvio manuale da terminale

```bash
# 1. Installa le dipendenze (idealmente in un virtualenv)
pip install -r requirements.txt

# 2. Esegui la pipeline una volta da riga di comando (facoltativo, vedi sezione 9)
python main.py

# 3. Avvia la dashboard web
streamlit run dashboard.py
```

Il browser si apre automaticamente su `http://localhost:8501`. Se non si apre da solo, visita l'indirizzo manualmente.

---

## 7. Configurazione

La configurazione persistita vive in `config.json` (creato automaticamente al primo avvio con valori di default se non esiste). Viene letta da `src/ledgerstream_cdc/config.py`, che effettua un *deep merge* tra i valori di default e quelli salvati, così un `config.json` parziale non cancella le chiavi mancanti.

Struttura principale del file:

```json
{
  "db_type": "SQLITE_EMBEDDED",
  "postgres": { "host": "localhost", "port": 5432, "database": "operational_db",
                "user": "ledgerstream_admin", "password": "change_me_in_prod",
                "replication_slot": "ledgerstream_cdc_slot", "publication": "ledgerstream_pub" },
  "mysql": { "host": "localhost", "port": 3306, "database": "operational_db",
             "user": "ledgerstream_admin", "password": "change_me_in_prod", "server_id": 100 },
  "kafka": { "use_external_broker": false, "bootstrap_servers": "localhost:9092",
             "security_protocol": "PLAINTEXT",
             "topic_raw": "ledgerstream.cdc.operational_db",
             "topic_dlq": "ledgerstream.dlq.poisoned_messages" },
  "iceberg": { "storage_mode": "LOCAL_PARQUET",
               "s3_endpoint": "http://localhost:9000",
               "s3_bucket": "ledgerstream-iceberg-lakehouse" },
  "alerts": { "slack_webhook_url": "", "email_alerts_enabled": false, "alert_on_dlq": true }
}
```

**Cosa si può realmente cambiare da qui:**
- `db_type`: quale motore la dashboard *dichiara* come sorgente CDC. Solo `SQLITE_EMBEDDED` è effettivamente collegato al motore CDC funzionante; gli altri valori vengono salvati e mostrati in UI ma non attivano un connettore reale (vedi sezione 2).
- `kafka.topic_raw` / `kafka.topic_dlq`: nomi dei topic logici usati dal broker in memoria. Modificarli richiede un riavvio dell'app per avere effetto (i nomi in uso nella sessione corrente restano quelli con cui l'`EventBroker` è stato creato).
- `alerts.slack_webhook_url`: salvato e mostrato in UI, ma l'invio effettivo della richiesta HTTP a Slack non è implementato (vedi sezione 2 e tab "Slack Alerting").

Le password contenute nei valori di default (`change_me_in_prod`) sono placeholder didattici: se colleghi davvero un PostgreSQL/MySQL, **cambiale** e non committare mai credenziali reali in `config.json` (il file è tracciato da Git in questo repository: valuta di aggiungerlo a `.gitignore` se inizi a mettere segreti reali).

### 7.1 Collegare un database reale (PostgreSQL/MySQL)

Per abilitare la logical replication su PostgreSQL serve, sul database sorgente:

```sql
-- Superutente, postgresql.conf: wal_level = logical, poi riavvio del servizio
CREATE USER ledgerstream_admin WITH REPLICATION PASSWORD 'usa_una_password_reale';
CREATE PUBLICATION ledgerstream_pub FOR ALL TABLES;
SELECT pg_create_logical_replication_slot('ledgerstream_cdc_slot', 'pgoutput');
```

Per MySQL, l'equivalente è abilitare il binary log (`log_bin`, `binlog_format = ROW` in `my.cnf`) e creare un utente con privilegi `REPLICATION SLAVE, REPLICATION CLIENT`.

È importante sapere che, allo stato attuale del codice, **collegare questi valori in `config.json` non è sufficiente**: il connettore PostgreSQL reale (`PostgresCDCConnector`) è uno stub non completato (vedi sezione 2) e va implementato per davvero (installando `psycopg2-binary` e completando `connect_and_stream_wal()`) prima che l'ingestione da un database esterno funzioni.

---

## 8. Guida all'uso della dashboard

All'avvio la dashboard mostra una barra laterale con selezione tema (dark/light), navigazione tra le sezioni e tre pannelli di azione (Simulazione guidata, Background Monitor, Transazione SQL manuale). Le sezioni principali sono:

### 8.1 Guida rapida
Spiegazione sintetica di cosa fa ogni sezione, utile come promemoria interno all'app.

### 8.2 Control Tower
Vista principale: contatori in tempo reale (eventi catturati, offset processato, messaggi in DLQ, bot isolati, latenza media di ingestion), grafico di throughput, stato del motore, e il **Data Reconciliation & Parity Verifier**: confronta riga per riga (conteggio + somma degli importi) il database operativo con la tabella Silver, per verificare che non ci sia stata perdita di dati durante l'elaborazione. Se viene rilevata una discrepanza, il pulsante "Auto-Riconcilia Data Drift" ricostruisce Silver e Gold direttamente dallo stato attuale del database operativo. In fondo, i KPI di business calcolati dal layer Gold (fatturato e distribuzione ordini per stato).

### 8.3 Real CDC Stream (WAL)
Elenco filtrabile e paginato degli eventi catturati, con vista `before`/`after` in stile Debezium per ogni transazione, filtro per operazione (INSERT/UPDATE/DELETE), per tabella e per ricerca testuale su Order ID / Transaction ID.

### 8.4 DB Studio & SQL Console
Esploratore delle tabelle (`orders`, `_ledgerstream_cdc_log`) ed editor SQL libero con alcuni "Quick Snippet" precompilati (SELECT/INSERT/UPDATE/DELETE). Le query potenzialmente distruttive (`DROP`, `DELETE`, `TRUNCATE`, `ALTER`) richiedono una spunta di conferma esplicita prima di poter essere eseguite. Ogni comando DML eseguito da qui genera immediatamente un evento CDC reale, visibile subito dopo nella sezione Real CDC Stream.

### 8.5 Medallion Layers
Ispezione dei tre livelli: Bronze (log grezzo, uno o più file Parquet non ancora compattati), Silver (tabella deduplicata) e Gold (aggregati). Include un pulsante per ricalcolare Silver/Gold dal Bronze corrente e uno per compattare i molti piccoli file Bronze in un unico file (con verifica del conteggio righe prima di cancellare gli originali, per evitare perdite silenziose).

### 8.6 Iceberg & Time Travel
Storico di tutti gli snapshot committati, con possibilità di selezionare due snapshot (A e B) e vederne il diff: righe aggiunte, righe rimosse, variazione di fatturato. Include anche una sezione di "Schema Evolution" che permette di aggiungere una nuova colonna ai metadati del catalogo (solo a livello di metadati, non riscrive i file Parquet esistenti).

### 8.7 Smart DLQ & Auto-Healing
Permette di iniettare un evento volutamente corrotto (per testare la validazione), vedere come viene isolato in DLQ con il relativo codice di errore, e poi eseguire l'"Auto-Healing Replay": applica regole di riparazione automatica (es. importo negativo → valore assoluto, order_id mancante → generato, stato non valido → `PENDING`), ri-valida ogni messaggio con lo stesso controllo usato per gli eventi normali, e solo se la riparazione è sufficiente lo re-inserisce nel flusso principale.

### 8.8 Configuration Studio
Catalogo di 12 categorie di connettori (Database, Kafka, REST API, SaaS, Sherlock AI, Legacy Banking, SAP/Snowflake, Singer/Airbyte, Airflow, OpenMetadata, Slack, Security). Ogni categoria è etichettata **LIVE** o **SIMULATO** — vedi la tabella completa nella sezione 2 per sapere esattamente cosa succede dietro le quinte di ciascun pulsante. Nella categoria "Database (CDC)" è presente anche un pannello **"Reset ambiente demo"**: cancella in modo permanente tutto lo stato locale (database operativo, Bronze/Silver/Gold, DLQ, catalogo Iceberg) per permettere di ripartire da zero prima di una nuova demo, senza dover chiudere l'app e cancellare manualmente la cartella `data/`.

---

## 9. Uso da riga di comando

`main.py` esegue una volta l'intera pipeline (due INSERT e un UPDATE di esempio, cattura CDC, pubblicazione sul broker, Bronze → Silver → Gold, commit dello snapshot Iceberg) e stampa un report leggibile a schermo:

```bash
python main.py
```

Utile per verificare rapidamente che l'installazione funzioni, per l'uso in script/CI, o per capire il flusso dati leggendo un output lineare invece di navigare la UI.

---

## 10. Test automatici

Il progetto include una suite di 51 test (`pytest`), che copre configurazione, event broker (validazione, DLQ, circuit breaker, auto-healing), compattazione Bronze, integrazione end-to-end dell'intera pipeline, sicurezza e Sherlock AI. I test usano una fixture (`isolated_dirs` in `tests/conftest.py`) che reindirizza tutti i percorsi su disco verso una cartella temporanea, così l'esecuzione dei test non tocca mai la cartella `data/` reale del progetto.

```bash
pip install -r requirements.txt -r requirements-dev.txt
pytest -q
```

---

## 11. Deployment con Docker

Docker **non è necessario** per l'uso normale del progetto, ma è disponibile per chi vuole containerizzarlo (es. per un deploy su una VM) o affiancargli un broker Kafka/Redpanda reale:

```bash
docker-compose up --build -d
```

`docker-compose.yml` avvia due servizi: `ledgerstream-cdc` (la dashboard Streamlit sulla porta 8501, con `./data` montato come volume) e, opzionalmente, `redpanda-kafka` (un broker Kafka-compatibile, non collegato di default al codice applicativo — il broker in `event_broker.py` resta in memoria indipendentemente da questo container, che è presente come base di partenza per chi vuole estendere il progetto con uno streaming broker reale).

---

## 12. Limiti noti e cose da sapere prima di usarlo

Questa sezione riassume in un unico posto i limiti già descritti in dettaglio nella sezione 2, per chi vuole solo la lista veloce:

- **Il broker eventi vive in memoria**: riavviare il processo Streamlit azzera i contatori di eventi/DLQ (ma non i file Parquet già scritti su disco, che restano).
- **Il catalogo "Iceberg" è un'implementazione custom**, non la libreria/formato Apache Iceberg reale: non è leggibile da Spark/Trino come una vera tabella Iceberg.
- **Il connettore PostgreSQL reale non è completato**: è presente come traccia/documentazione di come si scriverebbe, non come funzionalità pronta all'uso.
- **Il modello "Autoencoder" in Sherlock AI non è una rete neurale**: è un calcolo statistico semplificato con un nome preso in prestito dal deep learning.
- **Non esiste un endpoint HTTP reale** per l'ingestione REST esterna: il pulsante di test nella dashboard chiama la funzione Python direttamente, senza rete.
- **La sincronizzazione con OpenMetadata non esegue una vera chiamata HTTP** (il codice della richiesta è commentato).
- **Le sezioni "Legacy Banking", "SAP HANA & Snowflake", "Singer/Airbyte", "Slack Alerting" sono mockup di interfaccia**: mostrano campi di configurazione ed esempi realistici, ma nessun pulsante "Test connessione" in queste sezioni contatta davvero un servizio esterno.
- **Il sanitizzatore anti-SQL-injection è basato su parole chiave**, non su un vero parser SQL: è dimostrativo, non va usato come unica difesa in un sistema esposto pubblicamente.
- **`config.json` è tracciato dal repository**: se lo usi con credenziali reali, valuta di escluderlo dal controllo versione.

Nessuno di questi punti impedisce al progetto di funzionare per lo scopo per cui è stato costruito (vedere in azione, dal vivo e in locale, il flusso CDC → streaming → Medallion → catalogo). Sono limiti da conoscere prima di descriverlo come "production-ready" o di usarlo come base per un sistema che gestisce dati reali.

---

## 13. Cosa ci si può fare con questo progetto

Essendo rilasciato gratuitamente con licenza MIT, il codice può essere:

- **Studiato**: ogni modulo in `src/ledgerstream_cdc/` è pensato per essere leggibile in isolamento e mostra un pattern specifico (validazione di schema, circuit breaker, deduplica via window function SQL, versionamento di snapshot, ecc.) che si ritrova identico in sistemi di produzione reali, solo implementato con strumenti più leggeri.
- **Eseguito e modificato liberamente**: si può cambiare lo schema della tabella `orders`, aggiungere nuove tabelle operative, cambiare le regole di validazione o di auto-healing, aggiungere nuovi livelli Medallion, cambiare il tema grafico.
- **Usato come base per completare le parti indicate come "non implementate"**: ad esempio completando davvero il connettore PostgreSQL (`PostgresCDCConnector`), oppure montando `ExternalAPIConnector` (in `src/ledgerstream_cdc/external_api.py`) dietro un vero server FastAPI per rendere raggiungibile via rete l'endpoint REST descritto nella sezione 2.
- **Usato come portfolio tecnico o materiale di colloquio**: il codice dimostra familiarità pratica con i concetti di CDC, event streaming, architettura Medallion e versionamento dati stile Iceberg — a condizione di descriverne onestamente, come fatto in questo README, cosa è realmente implementato e cosa è illustrativo.
- **Esteso con un broker reale**: sostituendo `EventBroker` con un client Kafka/Redpanda vero (il `docker-compose.yml` include già un container Redpanda pronto all'uso come punto di partenza).

Non è, ad oggi, un prodotto pronto per gestire dati di produzione reali senza modifiche: è un ambiente di apprendimento e dimostrazione completo, con una parte importante del motore (CDC su SQLite, validazione, DLQ, Medallion, catalogo snapshot) realmente funzionante e ispezionabile, e una parte di interfaccia (i connettori enterprise) volutamente illustrativa.

---

## 14. Licenza

Distribuito sotto licenza **MIT** — vedi il file [LICENSE](LICENSE) per il testo completo. In sintesi: puoi usare, copiare, modificare, distribuire e persino vendere questo software, anche a scopo commerciale, a condizione di mantenere l'avviso di copyright originale. Il software è fornito "così com'è", senza garanzie di alcun tipo.

*LedgerStream CDC — by Lobbene Giuseppe Design — Copyright © 2025. All rights reserved (nel senso della licenza MIT sopra riportata).*
