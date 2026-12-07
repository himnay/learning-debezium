# <span style="color:hsl(25,80%,58%)">learning-debezium</span>

**Change Data Capture (CDC) end-to-end**: a Spring Boot service writes orders to PostgreSQL
over JDBC, Debezium tails the database write-ahead log and publishes every row change to
Kafka, and a second Spring Boot service consumes those change events in near real time.

```mermaid
flowchart TD
    OS[OrderService] -- JDBC --> PG[(PostgreSQL)]
    PG -- "Change Events (WAL)" --> DBZ[Debezium]
    DBZ -- JDBC --> PG
    DBZ -- Change Events --> K[(Kafka)]
    K -- Change Events --> OEL[OrderEventListener]
```

---

<a id="table-of-contents"></a>
## <span style="color:hsl(163,80%,58%)"><a name="h-00-table-of-contents"><img src="images/icons/heading/README/00-table-of-contents.svg" height="36" align="middle" alt="Table of contents"></a></span>

1. 🔄 [What is Change Data Capture?](#1-what-is-change-data-capture)
2. 🔄 [The problem CDC solves: dual writes](#2-the-problem-cdc-solves-dual-writes)
3. 🔄 [Why Debezium?](#3-why-debezium)
4. 🗄️ [How Debezium captures changes from PostgreSQL](#4-how-debezium-captures-changes-from-postgresql)
5. 🔬 [Internals: Debezium 3.6 PostgreSQL connector](#debezium-internals)
    - 5.1 [Module map](#debezium-internals-1)
    - 5.2 [Design](#debezium-internals-2)
    - 5.3 [Startup, snapshot, streaming — sequence](#debezium-internals-3)
    - 5.4 [From a WAL message to a Kafka record](#debezium-internals-4)
    - 5.5 [Design patterns and principles in Debezium](#debezium-internals-5)
6. 🏗️ [Project architecture](#5-project-architecture)
7. 💡 [Anatomy of a change event](#6-anatomy-of-a-change-event)
8. 🏗️ [Design decisions in this repo](#7-design-decisions-in-this-repo)
9. 🚀 [Running the project](#8-running-the-project)
10. ⚙️ [Configuration profiles](#9-configuration-profiles)
11. 🧪 [Testing](#10-testing)
12. 🔹 [Operating the connector](#11-operating-the-connector)
13. ⚠️ [Production considerations & pitfalls](#12-production-considerations--pitfalls)
14. 📚 [Further reading](#13-further-reading)

---

<a id="1-what-is-change-data-capture"></a>
## <span style="color:hsl(300,80%,58%)">1. 🔄 <a name="h-01-what-is-change-data-capture"><img src="images/icons/heading/README/01-what-is-change-data-capture.svg" height="36" align="middle" alt="What is Change Data Capture?"></a></span>

Change Data Capture is a pattern for observing every insert, update, and delete committed
to a database and turning each one into an **event** that other systems can consume. Instead
of asking the database "what changed?" on a schedule, CDC lets the database *tell you* the
moment something changes.

There are four common ways to implement it ([comparison adapted from DataCamp's CDC guide](https://www.datacamp.com/blog/change-data-capture)):

|                          | **Log-based** (what Debezium does)                      | **Trigger-based**                                          | **Polling-based**                                    | **Timestamp-based**                                  |
|--------------------------|---------------------------------------------------------|------------------------------------------------------------|------------------------------------------------------|------------------------------------------------------|
| **How it works**         | Reads the DB transaction log (WAL, binlog, redo log)    | DB triggers write every change to an audit table           | Periodically queries for changes by version/criteria | Compares an `updated_at` column against the last run |
| **Latency**              | Near real-time                                          | Immediate (fires in the transaction)                       | Poll interval                                        | Poll interval                                        |
| **Source DB overhead**   | Low — never queries the tables                          | High — trigger runs on every write                         | Moderate — repeated scan queries                     | Low–moderate                                         |
| **Complexity**           | High — needs log access, slots, connector infra         | Medium-high — triggers + audit table to maintain           | Low — plain SQL                                      | Low — if timestamps are auto-managed                 |
| **Access needed**        | Replication privilege on the log                        | DDL to create triggers                                     | Standard SQL                                         | Standard SQL                                         |
| **Captures deletes?**    | ✅ Yes, from the log                                     | ✅ Yes, if trigger logs them                                | ❌ Needs separate tracking                            | ❌ Only with soft deletes                             |
| **Intermediate states?** | ✅ Every committed change                                | ✅                                                          | ❌ Only latest state per poll                         | ❌ Only latest state per poll                         |
| **Best for**             | High-volume real-time replication, event-driven systems | Small workloads needing instant capture without log access | When neither log nor trigger access exists           | Simple batch syncs with managed timestamps           |
| **Typical tools**        | **Debezium**, AWS DMS, Striim, HVR                      | Native DB triggers                                         | Airflow + ETL scripts                                | Batch ETL jobs                                       |

Log-based CDC is the most powerful of the four: the transaction log is the database's own source
of truth for durability, so reading it guarantees you see **every committed change exactly
as it happened** — including deletes and every intermediate update — with sub-second latency
and zero impact on the tables being observed.

Typical CDC use cases:

<ul>

- **Microservice data exchange** — propagate changes from one service's database to others without tight coupling
- **Transactional outbox** — publish domain events reliably (see next section)
- **Cache invalidation** — evict/update caches the instant source rows change
- **Search index sync** — keep Elasticsearch/OpenSearch in step with the primary store
- **Data warehouse / lake feeds** — stream OLTP changes into analytics systems continuously instead of nightly batch ETL
- **Audit trails** — an immutable history of every row change, for free
- **Legacy modernization (strangler fig)** — mirror a legacy database into new services without touching legacy code

</ul>

<a id="2-the-problem-cdc-solves-dual-writes"></a>
## <span style="color:hsl(78,80%,58%)">2. 🔄 <a name="h-02-the-problem-cdc-solves-dual-writes"><img src="images/icons/heading/README/02-the-problem-cdc-solves-dual-writes.svg" height="36" align="middle" alt="The problem CDC solves: dual writes"></a></span>

The naive way to "save data and tell others about it" is to do both from application code:

```mermaid
sequenceDiagram
    participant App as OrderService
    participant DB as PostgreSQL
    participant K as Kafka

    App->>DB: INSERT order ✅
    App--xK: publish OrderCreated ❌ (broker down / app crashes)
    Note over DB,K: DB has the order, Kafka never heard about it.<br/>Downstream systems are now permanently inconsistent.
```

This is the **dual-write problem**: a database and a message broker cannot be updated in one
atomic transaction. Whichever order you write them in, a crash between the two writes leaves
the system inconsistent — and no amount of retry logic fully fixes it (retries introduce
duplicates or still lose events on crash).

CDC dissolves the problem: the application performs **only one write — to its own database**.
The event stream is *derived from* the database's transaction log after commit, so it is
impossible for the data and the events to disagree:

```mermaid
sequenceDiagram
    participant App as OrderService
    participant DB as PostgreSQL
    participant DBZ as Debezium
    participant K as Kafka
    participant P as OrderEventListener

    App->>DB: INSERT order (single atomic write) ✅
    DB-->>DBZ: WAL entry (after commit)
    DBZ->>K: change event
    K-->>P: consume
    Note over DB,K: Event exists if and only if the commit happened.
```

Studies of production systems report ~99.999% transactional integrity for CDC/outbox-based
event publishing versus ~99.8% for naive dual writes — that difference is thousands of lost
or phantom events per billion transactions.

> **Related: the transactional outbox pattern.** When you want to publish *domain events*
> (rich, intentionally-designed messages) rather than raw table rows, you write the event to
> an `outbox` table in the same transaction as the business data, and let Debezium stream the
> outbox table. Debezium even ships a built-in outbox event router SMT. This repo streams the
> `orders` table directly for simplicity; the mechanics are identical.

<a id="3-why-debezium"></a>
## <span style="color:hsl(215,80%,58%)">3. 🔄 <a name="h-03-why-debezium"><img src="images/icons/heading/README/03-why-debezium.svg" height="36" align="middle" alt="Why Debezium?"></a></span>

[Debezium](https://debezium.io) is the de-facto standard open-source CDC platform, started
at Red Hat, now used at massive scale (Shopify, Vimeo, and many others). As of **September 2026
the current release series is 3.6** (3.6.3.Final; 3.7 in CR) ([release notes](https://debezium.io/blog/2026/07/01/debezium-3-6-final-release/)),
with new connectors (YashanDB), core-wide quantile metrics, and a growing Debezium Platform
UI for pipeline monitoring.

The canonical deployment — Debezium source connectors feeding Kafka, sink connectors fanning
out to search, caches, and warehouses:

![Debezium source connectors streaming into Kafka, with sink connectors feeding Elasticsearch, Infinispan and a data warehouse](image/debezium-kafka-connect-pipeline.png)

What you get over rolling your own log reader:

<ul>

- **Battle-tested connectors** for PostgreSQL, MySQL/MariaDB, MongoDB, SQL Server, Oracle, Db2, Cassandra, Spanner, Vitess, Informix — one consistent event format across all of them
- **Initial snapshot + streaming**: consistent snapshot of existing data, then seamless switch to live log streaming; *incremental snapshots* let you re-snapshot tables without stopping the stream
- **At-least-once delivery** with precise offset tracking; resumes exactly where it left off after restarts
- **Rich, self-describing events**: before/after row images, operation type, source metadata (LSN, transaction id, timestamp)
- **Schema evolution handling**: DDL changes are detected and propagated
- **Single Message Transforms (SMTs)**: outbox event routing, content filtering, field renaming — declaratively in connector config
- **Runs on Kafka Connect**: scaling, fault tolerance, offset management, and a REST API come from the platform, not your code
- **Deployment flexibility**: Kafka Connect (this repo), standalone **Debezium Server** (targets Kinesis, Pub/Sub, Redis Streams, etc. — no Kafka needed), or embedded engine inside a JVM app

</ul>

Alternatives and where they fit:

| Tool                       | Notes                                                                              |
|----------------------------|------------------------------------------------------------------------------------|
| **Debezium**               | Open source, richest connector set, Kafka-native. The default choice.              |
| Kafka Connect JDBC source  | Query-based polling — misses deletes, higher latency                               |
| AWS DMS                    | Managed, good for migrations into AWS; less flexible eventing                      |
| Fivetran / Airbyte         | ELT-oriented, batch-leaning; analytics pipelines rather than event-driven services |
| Native logical replication | Postgres→Postgres only; no Kafka, no event fan-out                                 |

<a id="4-how-debezium-captures-changes-from-postgresql"></a>
## <span style="color:hsl(353,80%,58%)">4. 🗄️ <a name="h-04-how-debezium-captures-changes-from-postgresql"><img src="images/icons/heading/README/04-how-debezium-captures-changes-from-postgresql.svg" height="36" align="middle" alt="How Debezium captures changes from PostgreSQL"></a></span>

PostgreSQL writes every change to its **Write-Ahead Log (WAL)** before applying it — that is
how it guarantees durability. With `wal_level=logical`, Postgres additionally writes enough
information to reconstruct *logical* row changes, and exposes them through **logical
replication slots**.

```mermaid
flowchart LR
    subgraph PostgreSQL
        T[(orders table)] --> WAL[Write-Ahead Log]
        WAL --> SLOT[Replication slot: orders_slot]
        PUB[Publication] --> SLOT
    end
    subgraph Kafka Connect
        SLOT -- pgoutput plugin --> DBZ[Debezium Postgres connector]
    end
    DBZ --> TOPIC[orders-db.public.orders]
    subgraph Kafka
        TOPIC
    end
```

The moving parts:

<ul>

- **`wal_level=logical`** — our compose file starts Postgres with this (`command: postgres -c wal_level=logical`)
- **Replication slot** (`orders_slot`) — the server-side cursor that remembers how far the consumer has read; Postgres retains WAL until the slot has consumed it
- **Publication** — declares which tables' changes are exposed (we use `publication.autocreate.mode=all_tables`)
- **`pgoutput`** — Postgres's built-in logical decoding plugin (no extension install needed, unlike the older `wal2json`/`decoderbufs`)
- **Snapshot** — on first start (`snapshot.mode=initial`) Debezium reads all existing rows as `op: "r"` events, then switches to streaming the WAL

</ul>

Lifecycle on `docker compose up`:

1. `connect-init` registers `orders-connector.json` with the Kafka Connect REST API
2. The connector creates the replication slot and publication, snapshots (empty at first — Flyway hasn't run), and starts streaming
3. `order-service` boots, Flyway creates the `orders` table — because the publication covers *all tables*, changes flow immediately with no connector restart
4. Every committed change to `orders` appears on the Kafka topic `orders-db.public.orders` within milliseconds

<a id="debezium-internals"></a>

<a id="5--internals-debezium-36-postgresql-connector"></a>
## <span style="color:hsl(270,70%,62%)">5. 🔬 <a name="h-05-internals-debezium-3-6-postgresql-connector"><img src="images/icons/heading/README/05-internals-debezium-3-6-postgresql-connector.svg" height="36" align="middle" alt="Internals: Debezium 3.6 PostgreSQL connector"></a></span>

Read from `debezium-connector-postgres` and `debezium-connector-common` 3.6.4.Final, the line the
`quay.io/debezium/connect:3.6` image runs. The previous section is the database side; this is what happens inside
the Kafka Connect worker.

<a id="debezium-internals-1"></a>

### <span style="color:hsl(20,80%,58%)">5.1 Module map</span>

| Module / package | Key types | Job |
|---|---|---|
| `connector.postgresql` | `PostgresConnector` (Kafka Connect `SourceConnector`), `PostgresConnectorTask` (`BaseSourceTask`), `PostgresConnectorConfig`, `PostgresSchema`, `PostgresOffsetContext`, `SourceInfo` | the connector Kafka Connect instantiates; config, table schemas, offsets |
| `connector.postgresql` (sources) | `PostgresSnapshotChangeEventSource`, `PostgresStreamingChangeEventSource`, `PostgresChangeEventSourceCoordinator`, `PostgresChangeRecordEmitter` | snapshot phase, streaming phase, and turning one row change into a Connect record |
| `connector.postgresql.connection` | `PostgresReplicationConnection`, `ReplicationStream`, `Lsn`, `WalPositionLocator`, `MessageDecoder` | the replication protocol connection, slot and publication management |
| `connector.postgresql.connection.pgoutput` | `PgOutputMessageDecoder`, `PgOutputReplicationMessage` | decodes the binary `pgoutput` messages |
| `pipeline` (common) | `ChangeEventSourceCoordinator`, `EventDispatcher`, `DataChangeEvent`, `ErrorHandler`, `txmetadata.TransactionMonitor`, `signal.SignalProcessor` | the connector-independent pipeline every Debezium connector shares |
| `connector.base` (common) | `ChangeEventQueue` | bounded hand-off between the capture thread and Kafka Connect's `poll()` |
| `data` / `heartbeat` (common) | `Envelope` (`before`, `after`, `source`, `op`, `ts_ms`, `transaction`), `Heartbeat` | the event format and keep-alive records |

<a id="debezium-internals-2"></a>

### <span style="color:hsl(80,80%,50%)">5.2 Design</span>

```mermaid
classDiagram
    direction LR
    class SourceTask {
        <<Kafka Connect>>
        start(config) / poll() List~SourceRecord~ / commit()
    }
    class PostgresConnectorTask {
        -ChangeEventQueue queue
        -ReplicationConnection replicationConnection
        start(config) → coordinator
        doPoll() → queue.poll()
    }
    class ChangeEventSourceCoordinator {
        +start(taskContext, queue, metadataProvider)
        #executeChangeEventSources(...)
        +commitOffset(partition, offset)
    }
    class PostgresSnapshotChangeEventSource {
        snapshot in REPEATABLE READ on the slot's exported snapshot
    }
    class PostgresStreamingChangeEventSource {
        execute(context, partition, offset)
        processMessages(...)
        commitOffset(...) → flushLsn
    }
    class PostgresReplicationConnection {
        createReplicationSlot() / initPublication()
        startStreaming(lsn, walPosition) ReplicationStream
    }
    class PgOutputMessageDecoder {
        B C R I U D T Y O M messages
    }
    class EventDispatcher {
        dispatchDataChangeEvent(...)
        filter · transaction monitor · heartbeat
    }
    class ChangeEventQueue {
        maxQueueSize 8192
        maxBatchSize 2048
        pollInterval 500 ms
        doEnqueue() blocks when full
    }
    SourceTask <|-- PostgresConnectorTask
    PostgresConnectorTask --> ChangeEventSourceCoordinator
    PostgresConnectorTask --> ChangeEventQueue : poll()
    ChangeEventSourceCoordinator --> PostgresSnapshotChangeEventSource
    ChangeEventSourceCoordinator --> PostgresStreamingChangeEventSource
    PostgresStreamingChangeEventSource --> PostgresReplicationConnection
    PostgresReplicationConnection --> PgOutputMessageDecoder
    PostgresSnapshotChangeEventSource --> EventDispatcher
    PostgresStreamingChangeEventSource --> EventDispatcher
    EventDispatcher --> ChangeEventQueue : enqueue
```

- ***Two threads, one queue*** — the coordinator's thread reads the database (snapshot, then WAL) and pushes
  `DataChangeEvent`s into `ChangeEventQueue`; Kafka Connect's worker thread calls `task.poll()`, which drains up to
  `max.batch.size` (2048) records every `poll.interval.ms` (500 ms). A full queue (`max.queue.size` 8192) blocks the
  reader — backpressure all the way to the replication stream, so Postgres keeps the WAL instead of Debezium
  buffering it in memory.

<a id="debezium-internals-3"></a>

### <span style="color:hsl(300,70%,60%)">5.3 Startup, snapshot, streaming — sequence</span>

```mermaid
sequenceDiagram
    autonumber
    participant KC as Kafka Connect worker
    participant T as PostgresConnectorTask
    participant RC as PostgresReplicationConnection
    participant PG as PostgreSQL
    participant CO as ChangeEventSourceCoordinator
    participant SN as SnapshotChangeEventSource
    participant ST as StreamingChangeEventSource
    participant Q as ChangeEventQueue

    KC->>T: start(config) (orders-connector.json)
    T->>T: read last offset (LSN, txId) from the connect-offsets topic
    T->>PG: check wal_level = logical
    T->>RC: create slot if missing: CREATE_REPLICATION_SLOT "orders_slot" LOGICAL pgoutput (exports a snapshot)
    RC->>PG: CREATE PUBLICATION … FOR ALL TABLES (publication.autocreate.mode=all_tables)
    T->>CO: start coordinator thread
    CO->>SN: snapshot needed? (snapshot.mode=initial and no offset yet)
    SN->>PG: BEGIN · SET TRANSACTION ISOLATION LEVEL REPEATABLE READ · SET TRANSACTION SNAPSHOT '<exported>'
    SN->>PG: SELECT * FROM public.orders
    SN->>Q: one op=r event per row, offset marks snapshot progress
    CO->>ST: execute(): startStreaming(from the slot's consistent point / stored LSN)
    loop forever
        ST->>PG: read replication stream (readPending)
        PG-->>ST: pgoutput B (begin) · R (relation) · I/U/D (row) · C (commit)
        ST->>ST: decode → PostgresChangeRecordEmitter → EventDispatcher (table filter, envelope, tx metadata)
        ST->>Q: op=c / u / d (+ tombstone on delete: tombstones.on.delete=true)
    end
    KC->>T: poll() → batch of SourceRecords → topic orders-db.public.orders
    KC->>T: commit() after Kafka acked the batch and offsets were written
    T->>ST: commitOffset(offset) → replicationStream.flushLsn(commit LSN)
    ST->>PG: standby status update: flushed LSN → slot's confirmed_flush_lsn advances, old WAL can be recycled
```

- ***Snapshot and stream meet without gaps*** — creating the slot ***exports a snapshot***; the snapshot transaction
  reads the tables `AS OF` exactly that point (`SET TRANSACTION SNAPSHOT`, `REPEATABLE READ`), and streaming starts
  from the slot's consistent point. Every row is seen once: either as `op=r` or as a later change.
- ***Offsets are LSNs*** — `SourceInfo` records `lsn`, `txId`, `ts_usec`; the Connect offset stores
  `lsn_commit` / `lsn_proc` (last commit LSN / last completely processed LSN). On restart Debezium skips WAL up to
  the stored position (`WalPositionLocator` / `searchWalPosition`).
- ***Postgres only forgets what Kafka has*** — the slot's `confirmed_flush_lsn` moves only in `commitOffset`, i.e.
  after Kafka Connect committed the offsets for records Kafka acknowledged. Delivery is therefore
  ***at-least-once***: a crash between the Kafka write and the LSN flush replays those changes, which is why
  consumers (`order-processor`) must be idempotent.

<a id="debezium-internals-4"></a>

### <span style="color:hsl(165,80%,45%)">5.4 From a WAL message to a Kafka record</span>

| `pgoutput` message | Byte | What Debezium does |
|---|---|---|
| Begin | `B` | starts a transaction context (`txId`, commit time) |
| Relation | `R` | caches column names/types for a table OID (`PgOutputRelationMetaData`) |
| Insert / Update / Delete | `I` / `U` / `D` | builds `before`/`after` from the cached relation; `op` = `c` / `u` / `d` |
| Truncate | `T` | `op=t` — but skipped by default (`skipped.operations` defaults to `t`) |
| Commit | `C` | closes the transaction; its LSN is the offset that gets flushed |
| Type / Origin / Message | `Y` / `O` / `M` | type metadata, replication origin, `pg_logical_emit_message` payloads |

- ***`before` on updates/deletes needs `REPLICA IDENTITY`*** — with the default (primary key only) `before` holds
  just the key columns; `REPLICA IDENTITY FULL` makes Postgres log the whole old row.
- ***The record*** — key = primary key struct; value = `Envelope` (`before`, `after`, `source`, `op`, `ts_ms`,
  optional `transaction`); with `value.converter.schemas.enable=false` (this repo) the JSON is just that payload,
  which is what `OrderChangeEvent` maps.

<a id="debezium-internals-5"></a>

### <span style="color:hsl(45,80%,50%)">5.5 Design patterns and principles in Debezium</span>

| Pattern / principle | Where | What it buys |
|---|---|---|
| ***Change Data Capture via log tailing*** | logical replication slot + `pgoutput` | changes captured from the commit log, no triggers, no polling queries, no dual writes |
| ***Template Method*** | `ChangeEventSourceCoordinator.executeChangeEventSources` (snapshot then stream), `AbstractSnapshotChangeEventSource`, `AbstractChangeRecordEmitter` | every connector (Postgres, MySQL, Oracle, …) reuses one lifecycle and fills in DB-specific steps |
| ***Abstract Factory*** | `ChangeEventSourceFactory` (`PostgresChangeEventSourceFactory`) creating the snapshot/streaming/incremental sources | the coordinator stays database-agnostic |
| ***Strategy*** | `MessageDecoder` (`pgoutput`, `decoderbufs`), `Snapshotter` / snapshot modes, `TopicNamingStrategy`, value converters | swap decoding plugin, snapshot policy or topic names by config |
| ***Producer–consumer with a bounded buffer*** | `ChangeEventQueue` between capture thread and `poll()` | decouples DB reading from Kafka writing; a full queue applies backpressure to the WAL reader |
| ***Mediator / dispatcher*** | `EventDispatcher` (filtering, schema changes, transaction metadata, heartbeats, signals) | one place routes every event to the queue |
| ***Envelope (event-carried state transfer)*** | `Envelope` with `before`/`after`/`source`/`op` | consumers get full state, not just "something changed" |
| ***Checkpointing / offsets*** | `OffsetContext` + Kafka Connect offset storage + `flushLsn` | resume exactly where processing stopped; WAL retention tied to progress |
| ***Observer*** | `DataChangeEventListener`, snapshot/streaming metrics MXBeans, notifications | JMX metrics and progress without coupling |
| ***Heartbeat*** | `heartbeat.interval.ms` (`Heartbeat`) | keeps the slot moving when captured tables are idle but others aren't, so WAL doesn't pile up |
| ***Signals (command channel)*** | `SignalProcessor` (`signal.data.collection`, Kafka, JMX) | ad-hoc and incremental snapshots on a running connector |
| ***At-least-once + idempotent consumer*** | LSN flushed after Kafka commit | no lost changes; duplicates possible on crash, handled downstream |

<a id="5-project-architecture"></a>
## <span style="color:hsl(130,80%,58%)">6. 🏗️ <a name="h-06-project-architecture"><img src="images/icons/heading/README/06-project-architecture.svg" height="36" align="middle" alt="Project architecture"></a></span>

### <span style="color:hsl(268,80%,58%)">Modules</span>

| Module            | Port | Role                                                                                    |
|-------------------|------|-----------------------------------------------------------------------------------------|
| `order-service`   | 8080 | REST API for orders; owns the schema via Flyway; the CDC **source**                     |
| `order-processor` | 8081 | Kafka consumer that deserializes and processes Debezium change events; the CDC **sink** |

Both are Spring Boot 4 / Java 27 modules under a root POM that inherits the shared
`super-pom` (BOM-managed versions, enforcer, surefire/failsafe, git-commit-id, pitest and
OWASP profiles) — same conventions as the sibling `learning-*` projects.

### <span style="color:hsl(45,80%,50%)">Infrastructure (`docker-compose.yml`)</span>

| Service        | Container               | Port | Notes                                                                                          |
|----------------|-------------------------|------|------------------------------------------------------------------------------------------------|
| `postgres`     | `debezium-postgres`     | 5432 | Postgres 19beta3 (still beta as of Sep 2026 — use 18 for anything stable), `wal_level=logical` |
| `kafka`        | `debezium-kafka`        | 9092 | `cp-kafka:8.3.2` (Kafka 4.2), KRaft only                                                       |
| `connect`      | `debezium-connect`      | 8083 | Debezium Kafka Connect worker (`connect:3.6` → 3.6.3.Final)                                    |
| `connect-init` | `debezium-connect-init` | —    | One-shot curl: registers the connector                                                         |
| `kafdrop`      | `debezium-kafdrop`      | 9000 | Kafka web UI (`kafdrop:4.3.0`) — browse the topic                                              |

### <span style="color:hsl(183,80%,58%)">End-to-end flow</span>

```mermaid
sequenceDiagram
    autonumber
    participant C as Client (Insomnia/curl)
    participant OS as order-service :8080
    participant PG as PostgreSQL :5432
    participant DBZ as Debezium Connect :8083
    participant K as Kafka :9092
    participant OP as order-processor :8081

    C->>OS: POST /api/v1/orders
    OS->>PG: INSERT INTO orders (one transaction)
    OS-->>C: 201 Created
    PG-->>DBZ: WAL: INSERT committed
    DBZ->>K: {"op":"c","after":{...}} → orders-db.public.orders
    K-->>OP: @KafkaListener
    OP->>OP: deserialize envelope, dispatch on op code
```

<a id="6-anatomy-of-a-change-event"></a>
## <span style="color:hsl(320,80%,58%)">7. 💡 <a name="h-07-anatomy-of-a-change-event"><img src="images/icons/heading/README/07-anatomy-of-a-change-event.svg" height="36" align="middle" alt="Anatomy of a change event"></a></span>

The connector runs with `value.converter.schemas.enable=false` (no verbose inline schema)
and `decimal.handling.mode=string` (NUMERIC arrives as `"1299.99"` instead of base64-encoded
binary), so messages on `orders-db.public.orders` are the plain Debezium envelope:

```json
{
  "before": null,
  "after": {
    "id": 1,
    "customer_id": "customer-1",
    "product": "laptop",
    "quantity": 2,
    "price": "1299.99",
    "status": "NEW",
    "created_at": "2026-07-11T10:15:30.123456Z",
    "updated_at": "2026-07-11T10:15:30.123456Z"
  },
  "source": { "db": "orders_db", "schema": "public", "table": "orders", "lsn": "24023928" },
  "op": "c",
  "ts_ms": 1783937730456
}
```

| `op` | Meaning       | `before` | `after`      |
|------|---------------|----------|--------------|
| `c`  | insert        | `null`   | new row      |
| `u`  | update        | old row¹ | new row      |
| `d`  | delete        | old row¹ | `null`       |
| `r`  | snapshot read | `null`   | existing row |

¹ Only because the migration sets `ALTER TABLE orders REPLICA IDENTITY FULL` — by default
Postgres logs just the primary key of the old row, so `before` would contain only `id`.
Full before-images are what make diff-based consumers (audit, cache patching) possible.

**Tombstones**: after every delete event Debezium emits a second record with the same key
and a `null` value. This is for Kafka **log compaction** — a compacted topic drops all
records for a key once it sees the tombstone. `OrderEventListener` handles them explicitly.

The message **key** is the primary key (`{"id": 1}`), which puts all events for one order on
the same partition — Kafka then guarantees consumers see that order's changes **in order**.

<a id="7-design-decisions-in-this-repo"></a>
## <span style="color:hsl(98,80%,58%)">8. 🏗️ <a name="h-08-design-decisions-in-this-repo"><img src="images/icons/heading/README/08-design-decisions-in-this-repo.svg" height="36" align="middle" alt="Design decisions in this repo"></a></span>

| Decision                                                         | Why                                                                                                                                                                                                                                                             |
|------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Flyway owns the schema**, Hibernate `ddl-auto: validate`       | Deterministic, versioned DDL; the CDC-critical `REPLICA IDENTITY FULL` lives in `V1__create_orders_table.sql` where it can't be forgotten                                                                                                                       |
| `publication.autocreate.mode=all_tables`                         | The connector registers at compose-up, *before* Flyway has created the table. A filtered publication would fail on the missing table; an all-tables publication tolerates tables appearing later (`table.include.list` still filters what's published to Kafka) |
| `decimal.handling.mode=string`                                   | Default emits NUMERIC as base64 bytes (exact but unreadable); `string` keeps precision and stays human-readable                                                                                                                                                 |
| Converter schemas disabled                                       | Envelope-only JSON, ~5× smaller messages; use Avro + Schema Registry in production instead                                                                                                                                                                      |
| `tombstones.on.delete=true`                                      | Keeps the topic compaction-ready                                                                                                                                                                                                                                |
| [`DefaultErrorHandler`][DefaultErrorHandler] with backoff + skip | A poison message must not block the CDC stream — retry twice, log, move on (use a dead-letter topic in production)                                                                                                                                              |
| Container names prefixed `debezium-`                             | Bare names like `kafka` collide with the other `learning-*` project stacks on the same machine                                                                                                                                                                  |
| `OrderRequest` limits mirror the `orders` columns                | `NUMERIC(10,2)` would silently round a price of `9.999` to `10.00` while the API echoes `9.999`, and over-long strings would fail as a 500 instead of a 400                                                                                                     |
| One-shot `connect-init` service                                  | `docker compose up -d` yields a fully wired pipeline, no manual REST call                                                                                                                                                                                       |

<a id="8-running-the-project"></a>
## <span style="color:hsl(235,80%,58%)">9. 🚀 <a name="h-09-running-the-project"><img src="images/icons/heading/README/09-running-the-project.svg" height="36" align="middle" alt="Running the project"></a></span>

```bash
# 1. Infrastructure (connector registers automatically)
docker compose up -d

# 2. Services (separate terminals)
mvn spring-boot:run -pl order-service
mvn spring-boot:run -pl order-processor
```

### <span style="color:hsl(13,80%,58%)">Try it</span>

Import `learning-debezium-cdc.insomnia.json` into Insomnia (folders for Orders CRUD,
Debezium Connect admin, and actuator health; `insomnia-collection.json` holds just the
order-service requests), or use curl:

```bash
# Create — watch order-processor log the CREATE event
curl -s -X POST localhost:8080/api/v1/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId":"customer-1","product":"laptop","quantity":2,"price":1299.99}'

# Update status — UPDATE event with full before/after images
curl -s -X PATCH localhost:8080/api/v1/orders/1/status \
  -H 'Content-Type: application/json' -d '{"status":"CONFIRMED"}'

# Delete — DELETE event followed by a tombstone
curl -s -X DELETE localhost:8080/api/v1/orders/1
```

UIs:

<ul>

- Swagger: <http://localhost:8080/swagger-ui.html>
- Kafdrop (topic browser): <http://localhost:9000> → topic `orders-db.public.orders`
- Connect REST: <http://localhost:8083/connectors/orders-connector/status>

</ul>

<a id="9-configuration-profiles"></a>
## <span style="color:hsl(150,80%,58%)">10. ⚙️ <a name="h-10-configuration-profiles"><img src="images/icons/heading/README/10-configuration-profiles.svg" height="36" align="middle" alt="Configuration profiles"></a></span>

`application.yml` holds one complete section per profile, separated by `---` and selected with
`spring.config.activate.on-profile` (there are no shared defaults):

```
src/main/resources/
├── application.yml   # local: localhost infra, DEBUG logging
│                     # prod:  prod hosts, credentials from env vars, INFO logging
└── banner.txt
```

`local` is the fallback (`spring.profiles.default` set in each main class). Pick another
profile the usual way:

```bash
mvn spring-boot:run -pl order-service -Dspring-boot.run.profiles=prod
# or: SPRING_PROFILES_ACTIVE=prod java -jar order-service.jar
```

<a id="10-testing"></a>
## <span style="color:hsl(288,80%,58%)">11. 🧪 <a name="h-11-testing"><img src="images/icons/heading/README/11-testing.svg" height="36" align="middle" alt="Testing"></a></span>

```bash
mvn test
```

| Test                                  | Kind                      | Proves                                                       |
|---------------------------------------|---------------------------|--------------------------------------------------------------|
| `OrderControllerUnitTest`             | [`@WebMvcTest`][WebMvcTest]             | validation, status codes, error advice                       |
| `OrderControllerIntegrationTest`      | Testcontainers 2 PostgreSQL (`postgres:18-alpine`) | Flyway migration + full CRUD against real Postgres |
| `OrderChangeEventDeserializationTest` | plain JUnit               | Debezium envelope → records mapping (create + delete shapes) |
| `OrderEventListenerIntegrationTest`   | [`@EmbeddedKafka`][EmbeddedKafka]          | listener consumes and parses events end-to-end               |

Test sources follow the house convention: `src/test/java/unit` and `src/test/java/intg`,
wired via `build-helper-maven-plugin`. Integration tests need Docker.

<a id="11-operating-the-connector"></a>
## <span style="color:hsl(65,80%,50%)">12. 🔹 <a name="h-12-operating-the-connector"><img src="images/icons/heading/README/12-operating-the-connector.svg" height="36" align="middle" alt="Operating the connector"></a></span>

Everything is driven through the Kafka Connect REST API (also available in the Insomnia
collection):

```bash
curl -s localhost:8083/connectors                                  # list
curl -s localhost:8083/connectors/orders-connector/status          # health
curl -s -X POST localhost:8083/connectors/orders-connector/restart # restart
curl -s -X DELETE localhost:8083/connectors/orders-connector       # remove
./register-connector.sh                                    # (re)register manually
```

Removing the connector does **not** remove what it created in Postgres. The replication slot
`orders_slot` stays, and keeps holding WAL from its last confirmed position, and so does the
publication (`dbz_publication`, Debezium's default name). Re-registering with the same slot
name resumes from there. To retire the pipeline for good, drop both:

```sql
SELECT pg_drop_replication_slot('orders_slot');   -- fails while a connector still uses it
DROP PUBLICATION dbz_publication;
```

Useful Postgres-side checks:

```sql
SELECT slot_name, active, confirmed_flush_lsn FROM pg_replication_slots;
SELECT * FROM pg_publication;
SELECT pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn))
  AS retained_wal FROM pg_replication_slots;   -- how much WAL the slot is holding back
```

<a id="12-production-considerations--pitfalls"></a>
## <span style="color:hsl(203,80%,58%)">13. ⚠️ <a name="h-13-production-considerations-pitfalls"><img src="images/icons/heading/README/13-production-considerations-pitfalls.svg" height="36" align="middle" alt="Production considerations &amp; pitfalls"></a></span>

<ul>

- **Replication slot ↔ disk growth.** Postgres retains WAL until the slot consumes it. If
  the connector is down for a long weekend, WAL piles up and can fill the disk. Monitor
  `retained_wal` (query above) and set `max_slot_wal_keep_size` as a circuit breaker.
- **Quiet tables still hold WAL.** The slot only advances when Debezium confirms a position,
  and it confirms after processing captured changes. If `orders` sees no writes while other
  tables on the server are busy, WAL keeps piling up. Set `heartbeat.interval.ms` (plus
  `heartbeat.action.query` for a database with no other traffic) so the connector confirms
  progress regularly.
- **Delivery is at-least-once.** After a crash the connector may re-emit events it already
  sent. Consumers must be **idempotent** (upserts keyed on primary key + LSN work well).
- **Ordering is per key, not global.** Events for one order are ordered (same partition);
  events across orders are not.
- **Snapshots of big tables block.** `snapshot.mode=initial` reads whole tables; for large
  databases use *incremental snapshots* (`signal` table) to backfill without stopping the stream.
- **Schema evolution.** Adding nullable columns is seamless. Renames/drops ripple into every
  consumer — in production use Avro + Schema Registry and compatibility rules instead of
  schemaless JSON.
- **Don't leak your table model.** Streaming raw tables couples consumers to your schema.
  For service-to-service contracts, prefer the **outbox pattern** (Debezium's outbox SMT)
  so events are deliberately designed messages.
- **Secure the pipeline.** This repo uses superuser `postgres` for simplicity; production
  wants a dedicated user with only `REPLICATION` + `SELECT` on captured tables, TLS to both
  Postgres and Kafka, and secrets from a vault (Connect supports config providers).
- **Version note (as of Sep 2026).** Compose pins `quay.io/debezium/connect:3.6` (3.6.3.Final;
  3.7 is at CR). Verified end-to-end against Postgres 19beta3 and `cp-kafka:8.3.2`: create,
  update (with `before`), delete and tombstone all arrive. Upgrades are usually drop-in —
  offsets and slot survive — but read the [release notes](https://debezium.io/releases/)
  before bumping majors.

</ul>

<a id="13-further-reading"></a>
## <span style="color:hsl(340,80%,58%)">14. 📚 <a name="h-14-further-reading"><img src="images/icons/heading/README/14-further-reading.svg" height="36" align="middle" alt="Further reading"></a></span>

<ul>

- [Debezium documentation](https://debezium.io/documentation/) · [PostgreSQL connector reference](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- [Debezium releases overview](https://debezium.io/releases/) · [Debezium 3.6 release announcement](https://debezium.io/blog/2026/07/01/debezium-3-6-final-release/)
- [Transactional outbox — AWS Prescriptive Guidance](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html)
- [CDC for microservices & event-driven architectures — Conduktor](https://www.conduktor.io/glossary/cdc-for-microservices-event-driven-architectures)
- [Solving dual writes with CDC and outbox](https://medium.com/@mohantyshyama/designing-fault-tolerant-systems-solving-dual-writes-with-cdc-and-outbox-dd9a4ee727bb)
- [Outbox pattern explained — Streamkap](https://streamkap.com/resources-and-guides/outbox-pattern-explained)
- [PostgreSQL logical decoding docs](https://www.postgresql.org/docs/current/logicaldecoding.html)

</ul>

<!-- Library classes mentioned above, linked to their source at the versions this project builds with. -->

[DefaultErrorHandler]: https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultErrorHandler.java
[EmbeddedKafka]: https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka-test/src/main/java/org/springframework/kafka/test/context/EmbeddedKafka.java
[WebMvcTest]: https://github.com/spring-projects/spring-boot/blob/v4.1.1/module/spring-boot-webmvc-test/src/main/java/org/springframework/boot/webmvc/test/autoconfigure/WebMvcTest.java
