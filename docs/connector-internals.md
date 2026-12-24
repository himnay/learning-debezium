# <span style="color:hsl(270,70%,62%)">Inside the Debezium PostgreSQL connector</span>

The [README](../README.md#how-does-debezium-read-postgresql) explains what Debezium does with PostgreSQL. This page shows how its code does it, for readers who want to follow a stack trace, read the source, or learn from its design. You don't need it to use Debezium.

It describes `debezium-connector-postgres` and `debezium-connector-common` 3.6.3.Final, the version in the `quay.io/debezium/connect:3.6` image of this project (as of 2026).

<a id="table-of-contents"></a>
## <span style="color:hsl(163,80%,58%)"><a name="h-00-table-of-contents"><img src="images/icons/heading/connector-internals/00-table-of-contents.svg" height="36" align="middle" alt="Table of contents"></a></span>

1. 🧵 [Two threads and a queue](#two-threads-and-a-queue)
2. 🚀 [Start and snapshot](#start-and-snapshot)
3. 🔁 [Streaming and confirming](#streaming-and-confirming)
4. 📦 [From log message to event](#from-log-message-to-event)
5. 🧩 [The main classes](#the-main-classes)
6. 🏛️ [Design patterns to learn from](#design-patterns)

<a id="two-threads-and-a-queue"></a>
## <span style="color:hsl(20,80%,58%)">1. 🧵 <a name="h-01-two-threads-and-a-queue"><img src="images/icons/heading/connector-internals/01-two-threads-and-a-queue.svg" height="36" align="middle" alt="Two threads and a queue"></a></span>

Kafka Connect runs a connector as a *task* and calls its `poll()` method again and again to get records. Debezium can't read the database inside `poll()`, because reading the log means waiting on a connection that stays open. So it uses a second thread:

- The **coordinator's thread** reads the database, first the snapshot and then the log, and puts events into a queue.
- **Kafka Connect's thread** takes them out in `poll()`, up to `max.batch.size` (2048) at a time.

```mermaid
flowchart LR
    PG[(PostgreSQL)] -->|"rows, then log"| CO["ChangeEventSourceCoordinator<br/>own thread"]
    CO -->|"events"| Q[["ChangeEventQueue<br/>at most 8192"]]
    Q -->|"poll()"| T["PostgresConnectorTask<br/>Kafka Connect's thread"]
    T --> K[(Kafka)]
```

The queue has a limit, `max.queue.size` (8192). If Kafka is slow, the queue fills up, and the reading thread has to wait. The backlog then stays in PostgreSQL's log on disk, instead of in Debezium's memory.

<a id="start-and-snapshot"></a>
## <span style="color:hsl(80,80%,45%)">2. 🚀 <a name="h-02-start-and-snapshot"><img src="images/icons/heading/connector-internals/02-start-and-snapshot.svg" height="36" align="middle" alt="Start and snapshot"></a></span>

This is the first start, when neither a slot nor a stored position exists:

```mermaid
sequenceDiagram
    participant T as PostgresConnectorTask
    participant RC as PostgresReplicationConnection
    participant PG as PostgreSQL
    participant SN as SnapshotChangeEventSource
    T->>T: look for a stored position: none
    T->>PG: is wal_level = logical?
    T->>RC: create the slot
    RC->>PG: CREATE PUBLICATION ... FOR ALL TABLES
    RC->>PG: CREATE_REPLICATION_SLOT "orders_slot"
    PG-->>RC: position + name of an exported snapshot
    T->>SN: start (in the coordinator's thread)
    SN->>PG: SET TRANSACTION SNAPSHOT 'name'
    SN->>PG: SELECT from each captured table
    SN->>SN: one event per row (op = r)
```

The difficult part is the change from reading tables to reading the log. If the two didn't meet exactly, rows would be missing or counted twice. PostgreSQL solves it: together with the new slot it *exports a snapshot*, a view of the database at the very position where the slot begins. The snapshot reads the tables through that view. So every change is either already in the rows it reads, or comes later in the log, and never both.

<a id="streaming-and-confirming"></a>
## <span style="color:hsl(300,70%,60%)">3. 🔁 <a name="h-03-streaming-and-confirming"><img src="images/icons/heading/connector-internals/03-streaming-and-confirming.svg" height="36" align="middle" alt="Streaming and confirming"></a></span>

```mermaid
sequenceDiagram
    participant PG as PostgreSQL
    participant ST as StreamingChangeEventSource
    participant T as PostgresConnectorTask
    participant KC as Kafka Connect
    loop for each committed transaction
        PG->>ST: begin, changed rows, commit
        ST->>T: events, through the queue
    end
    KC->>T: poll()
    T-->>KC: a batch of records
    KC->>KC: write records to Kafka, then store the position
    KC->>T: commit: the position is stored
    T->>ST: commitOffset(position)
    ST->>PG: flushed up to this LSN
```

The stored position contains two LSNs: `lsn_commit`, the last transaction that was read to its end, and `lsn_proc`, the last change that was processed. After a restart Debezium uses them to skip what it has already sent.

Look at the order at the end: first Kafka has the records, then the position is stored, and only then does PostgreSQL hear about it. That order is the reason for *at-least-once* delivery, and it's also why a slot stands still when no record is sent ([README, section 8](../README.md#what-happens-when-debezium-stops)). The code even warns about it: after 10,000 changes that were all filtered out, and without heartbeats, it logs that the log on the server is growing.

<a id="from-log-message-to-event"></a>
## <span style="color:hsl(165,80%,45%)">4. 📦 <a name="h-04-from-log-message-to-event"><img src="images/icons/heading/connector-internals/04-from-log-message-to-event.svg" height="36" align="middle" alt="From log message to event"></a></span>

`PgOutputMessageDecoder` reads the messages of the `pgoutput` decoder. Each starts with one letter:

| `pgoutput` message | Byte | What Debezium does |
|---|---|---|
| Begin | `B` | starts a transaction context (`txId`, commit time) |
| Relation | `R` | caches column names/types for a table OID (`PgOutputRelationMetaData`) |
| Insert / Update / Delete | `I` / `U` / `D` | builds `before`/`after` from the cached relation; `op` = `c` / `u` / `d` |
| Truncate | `T` | `op` = `t`, but skipped by default (`skipped.operations` is `t`) |
| Commit | `C` | closes the transaction; its LSN is the offset that gets flushed |
| Type / Origin / Message | `Y` / `O` / `M` | type metadata, replication origin, `pg_logical_emit_message` payloads |

The relation message explains how Debezium notices a changed table: PostgreSQL sends it again before the first change with the new columns.

`EventDispatcher` then drops the tables that aren't in `table.include.list`, and wraps the row in the envelope with `before`, `after`, `source`, `op` and `ts_ms`.

<a id="the-main-classes"></a>
## <span style="color:hsl(215,80%,58%)">5. 🧩 <a name="h-05-the-main-classes"><img src="images/icons/heading/connector-internals/05-the-main-classes.svg" height="36" align="middle" alt="The main classes"></a></span>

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

Where to find them:

| Module / package | Key types | Job |
|---|---|---|
| `connector.postgresql` | `PostgresConnector` (Kafka Connect `SourceConnector`), `PostgresConnectorTask` (`BaseSourceTask`), `PostgresConnectorConfig`, `PostgresSchema`, `PostgresOffsetContext`, `SourceInfo` | the connector Kafka Connect instantiates; config, table schemas, offsets |
| `connector.postgresql` (sources) | `PostgresSnapshotChangeEventSource`, `PostgresStreamingChangeEventSource`, `PostgresChangeEventSourceCoordinator`, `PostgresChangeRecordEmitter` | snapshot phase, streaming phase, and turning one row change into a Connect record |
| `connector.postgresql.connection` | `PostgresReplicationConnection`, `ReplicationStream`, `Lsn`, `WalPositionLocator`, `MessageDecoder` | the replication protocol connection, slot and publication management |
| `connector.postgresql.connection.pgoutput` | `PgOutputMessageDecoder`, `PgOutputReplicationMessage` | decodes the binary `pgoutput` messages |
| `pipeline` (common) | `ChangeEventSourceCoordinator`, `EventDispatcher`, `DataChangeEvent`, `ErrorHandler`, `txmetadata.TransactionMonitor`, `signal.SignalProcessor` | the connector-independent pipeline every Debezium connector shares |
| `connector.base` (common) | `ChangeEventQueue` | bounded hand-off between the capture thread and Kafka Connect's `poll()` |
| `data` / `heartbeat` (common) | `Envelope` (`before`, `after`, `source`, `op`, `ts_ms`, `transaction`), `Heartbeat` | the event format and keep-alive records |

<a id="design-patterns"></a>
## <span style="color:hsl(45,80%,50%)">6. 🏛️ <a name="h-06-design-patterns-to-learn-from"><img src="images/icons/heading/connector-internals/06-design-patterns-to-learn-from.svg" height="36" align="middle" alt="Design patterns to learn from"></a></span>

Debezium has to do the same job for many databases that all work differently. Most of its design follows from that: the common part exists once, and each database fills in its own steps.

| Pattern / principle | Where | What it buys |
|---|---|---|
| **Template Method** | `ChangeEventSourceCoordinator.executeChangeEventSources` (snapshot then stream), `AbstractSnapshotChangeEventSource`, `AbstractChangeRecordEmitter` | every connector (Postgres, MySQL, Oracle, …) reuses one lifecycle and fills in DB-specific steps |
| **Abstract Factory** | `ChangeEventSourceFactory` (`PostgresChangeEventSourceFactory`) creating the snapshot/streaming/incremental sources | the coordinator stays database-agnostic |
| **Strategy** | `MessageDecoder` (`pgoutput`, `decoderbufs`), `Snapshotter` / snapshot modes, `TopicNamingStrategy`, value converters | swap decoding plugin, snapshot policy or topic names by config |
| **Producer–consumer with a bounded buffer** | `ChangeEventQueue` between capture thread and `poll()` | decouples DB reading from Kafka writing; a full queue applies backpressure to the WAL reader |
| **Mediator / dispatcher** | `EventDispatcher` (filtering, schema changes, transaction metadata, heartbeats, signals) | one place routes every event to the queue |
| **Envelope (event-carried state transfer)** | `Envelope` with `before`/`after`/`source`/`op` | consumers get the row itself, not just "something changed" |
| **Checkpointing / offsets** | `OffsetContext` + Kafka Connect offset storage + `flushLsn` | continue from the last stored position; PostgreSQL keeps the log only as long as needed |
| **Observer** | `DataChangeEventListener`, snapshot/streaming metrics MXBeans, notifications | JMX metrics and progress without coupling |
| **Heartbeat** | `heartbeat.interval.ms` (`Heartbeat`) | keeps the slot moving when the captured tables are quiet but others aren't |
| **Signals (command channel)** | `SignalProcessor` (`signal.data.collection`, Kafka, JMX) | ad-hoc and incremental snapshots on a running connector |
