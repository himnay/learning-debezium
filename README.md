# <span style="color:hsl(25,80%,58%)">learning-debezium-cdc</span>

A working example of **Change Data Capture (CDC)**. One Spring Boot service saves orders in PostgreSQL and knows nothing about Kafka. Debezium reads PostgreSQL's log and turns every saved change into a Kafka message. A second Spring Boot service receives those messages a moment later.

<img src="images/diagrams/readme-01-learning-debezium-cdc.jpg" width="259" alt="learning-debezium-cdc">

This page explains why you would do that, shows it running, and then follows the questions that come up in practice: what is in an event, what if one arrives twice, what if Debezium stops, and what if the table changes.

<a id="table-of-contents"></a>
## <span style="color:hsl(163,80%,58%)"><a name="h-00-table-of-contents"><img src="images/icons/heading/README/00-table-of-contents.svg" height="36" align="middle" alt="Table of contents"></a></span>

**The idea**

1. ❗ [Which problem does CDC solve?](#which-problem-does-cdc-solve)
2. 🔄 [What is Change Data Capture?](#what-is-change-data-capture)
3. 🗄️ [How does Debezium read PostgreSQL?](#how-does-debezium-read-postgresql)

**The project**

4. 🏗️ [What is in this project?](#what-is-in-this-project)
5. 🚀 [Running it](#running-it)
6. 💡 [What is in a change event?](#what-is-in-a-change-event)
7. 📥 [What does the consumer have to handle?](#what-does-the-consumer-have-to-handle)

**Living with it**

8. 💾 [What happens when Debezium stops?](#what-happens-when-debezium-stops)
9. 📸 [How do existing rows get into Kafka?](#how-do-existing-rows-get-into-kafka)
10. 🧬 [What happens when the table changes?](#what-happens-when-the-table-changes)
11. 📨 [Should you stream the table or an outbox?](#should-you-stream-the-table-or-an-outbox)
12. 🔧 [Operating the connector](#operating-the-connector)

**Reference**

13. ⚙️ [Configuration and why it is this way](#configuration)
14. 🧪 [Tests](#tests)
15. ⚠️ [Before you use this in production](#before-production)
16. 📚 [Alternatives and further reading](#alternatives-and-further-reading)

How the connector works inside, with its classes and patterns, has its own page: [Inside the Debezium PostgreSQL connector](docs/connector-internals.md).

---

<a id="which-problem-does-cdc-solve"></a>
## <span style="color:hsl(78,80%,58%)">1. ❗ <a name="h-01-which-problem-does-cdc-solve"><img src="images/icons/heading/README/01-which-problem-does-cdc-solve.svg" height="36" align="middle" alt="Which problem does CDC solve?"></a></span>

A service often has to do two things: save an order, and tell other services about it. The obvious solution is to write to the database and then send a message to Kafka. But these are two separate systems, and no transaction covers both. If the service crashes between the two steps, they disagree:

<img src="images/diagrams/readme-02-which-problem-does-cdc-solve.jpg" width="722" alt="Which problem does CDC solve?">

The order exists, but nobody hears about it. Sending the message first doesn't help: then a failed insert leaves a message about an order that doesn't exist. This is called the **dual-write problem**. Retrying makes it rarer, but doesn't remove it, because the retry can be lost in the crash too.

CDC removes one of the two writes. The service writes *only* to its database. The message is made from the database's own log of committed changes, so there is a message for every commit, and none for a change that was rolled back.

<a id="what-is-change-data-capture"></a>
## <span style="color:hsl(300,80%,58%)">2. 🔄 <a name="h-02-what-is-change-data-capture"><img src="images/icons/heading/README/02-what-is-change-data-capture.svg" height="36" align="middle" alt="What is Change Data Capture?"></a></span>

Change Data Capture means noticing every insert, update and delete in a database and passing it on as an event. There are three ways to do it:

<img src="images/tables/README/what-is-change-data-capture.webp" width="700" alt="Table: What is Change Data Capture? (How it works, Sees every change, Sees deletes, Delay, Extra work for the database, Effort for you)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: What is Change Data Capture? -->
|                            | Read the database's log (Debezium)            | Ask the table regularly (polling)        | Triggers                                |
|----------------------------|-----------------------------------------------|------------------------------------------|-----------------------------------------|
| How it works               | Follow the log that the database writes anyway | Query for rows with a newer `updated_at` | A trigger copies each change to a table |
| Sees every change          | Yes                                           | No, only the latest state at each query  | Yes                                     |
| Sees deletes               | Yes                                           | No                                       | Yes                                     |
| Delay                      | Usually under a second                        | The polling interval                     | None                                    |
| Extra work for the database | Little                                       | A query each time                        | More work for every write               |
| Effort for you             | Most: Kafka Connect, log access, monitoring   | Least                                    | An extra table to maintain              |

</details>

Polling is fine if some delay is acceptable, rows are never deleted, and it doesn't matter if you miss a state in between. Otherwise, reading the log is the better choice.

Besides telling other services about changes, people use CDC to keep a search index or a cache up to date, to feed a data warehouse without nightly jobs, to keep a history of every change, or to build a new system next to an old one without touching the old code.

**Debezium** is an open-source tool that reads the logs of PostgreSQL, MySQL, MongoDB, Oracle, SQL Server and others, and produces nearly the same events for all of them. It usually runs inside **Kafka Connect**, a server that runs such **connectors**, restarts them, and remembers how far they got.

![Debezium connectors read from databases into Kafka, and other connectors write from Kafka to Elasticsearch, Infinispan and a data warehouse](image/debezium-kafka-connect-pipeline.png)

<a id="how-does-debezium-read-postgresql"></a>
## <span style="color:hsl(353,80%,58%)">3. 🗄️ <a name="h-03-how-does-debezium-read-postgresql"><img src="images/icons/heading/README/03-how-does-debezium-read-postgresql.svg" height="36" align="middle" alt="How does Debezium read PostgreSQL?"></a></span>

PostgreSQL writes every change to its **write-ahead log (WAL)** before it changes the table files, so that it can recover after a crash. Replicas follow the same log to stay up to date. Debezium connects in the same way as a replica.

Five terms are enough to follow the rest of this page:

- **`wal_level=logical`** is a server setting. It makes PostgreSQL write enough into the log to rebuild the changed *rows*, and not only the changed disk pages. It is set in `postgresql.conf`.
- **`pgoutput`** is the decoder that turns the log back into row changes. It is part of PostgreSQL.
- A **publication** says which tables are included.
- An **LSN** (log sequence number) is a position in the log.
- A **replication slot** is a bookmark in the log that PostgreSQL keeps for one reader. It doesn't delete anything after the bookmark.

The log holds only recent changes. So on its first start the connector reads the rows that already exist, which is called the **snapshot**, and then follows the log from exactly that point:

<img src="images/diagrams/readme-03-how-does-debezium-read-postgresql.jpg" width="934" alt="How does Debezium read PostgreSQL?">

The last three steps are the important ones. The position is stored twice: in Kafka, so that Debezium knows where to continue, and in the slot, so that PostgreSQL knows what it may delete. Because the confirmation comes last, a crash at any moment can repeat an event but not lose one.

---

<a id="what-is-in-this-project"></a>
## <span style="color:hsl(130,80%,58%)">4. 🏗️ <a name="h-04-what-is-in-this-project"><img src="images/icons/heading/README/04-what-is-in-this-project.svg" height="36" align="middle" alt="What is in this project?"></a></span>

<img src="images/tables/README/what-is-in-this-project.webp" width="700" alt="Table: What is in this project? (order-service, order-processor)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: What is in this project? -->
| Module            | Port | What it does                                                              |
|-------------------|------|---------------------------------------------------------------------------|
| `order-service`   | 8080 | REST API that creates, changes and deletes orders in PostgreSQL           |
| `order-processor` | 8081 | Kafka consumer that reads the change events and logs what happened        |

</details>

PostgreSQL 19 is installed on the machine itself, on port 5432, and `docker-compose.yml` starts the rest. All ports are open on `127.0.0.1` only. The containers reach PostgreSQL as `host.docker.internal`, a name that Docker Desktop provides.

<img src="images/tables/README/service-port-what-it-is.webp" width="700" alt="Table: Service, Port, What it is (publication-init, kafka, connect, connect-init, kafdrop)">

<details><summary>Table as text (to search, copy and use the links)</summary>

| Service        | Port | What it is                                                                       |
|----------------|------|----------------------------------------------------------------------------------|
| `publication-init` |  | Creates the schema `cdc` and the publication for its tables once, and stops         |
| `kafka`        | 9092 | A single Kafka 4.2 broker (`cp-kafka:8.3.2`)                                     |
| `connect`      | 8083 | Kafka Connect with Debezium (`debezium/connect:3.6`, which is 3.6.3.Final)       |
| `connect-init` |      | Sends `orders-connector.json` to Kafka Connect once, and stops                   |
| `kafdrop`      | 9000 | Web page for looking into Kafka topics                                           |

</details>

The connector is ready before `order-service` has ever run, so at that moment the `orders` table doesn't exist. That's no problem: the publication covers every table of the schema `cdc`, including future ones. When `order-service` starts, Flyway creates the table, and its first row is captured like any other.

<a id="running-it"></a>
## <span style="color:hsl(235,80%,58%)">5. 🚀 <a name="h-05-running-it"><img src="images/icons/heading/README/05-running-it.svg" height="36" align="middle" alt="Running it"></a></span>

You need Java 27, Maven and Docker.

```bash
# 1. Kafka and Debezium; PostgreSQL has to run already. The connector registers itself.
docker compose up -d

# 2. The two services, each in its own terminal
mvn spring-boot:run -pl order-service
mvn spring-boot:run -pl order-processor
```

The database is the PostgreSQL 19 installed on the machine itself: `localhost:5432`, database `postgres`, user and password `admin`. All my projects share it, and the tables of this one are in the schema `cdc`. On a new machine, [install PostgreSQL](https://www.postgresql.org/download/), set `wal_level = logical` in its `postgresql.conf` and create the user with `sudo -u postgres psql -c "create role admin superuser login password 'admin'"`.

Then change some data and watch the log of `order-processor`:

```bash
# logs "Order created"
curl -s -X POST localhost:8080/api/v1/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId":"customer-1","product":"laptop","quantity":2,"price":1299.99}'

# logs "Order updated", with the old and the new row
curl -s -X PATCH localhost:8080/api/v1/orders/1/status \
  -H 'Content-Type: application/json' -d '{"status":"CONFIRMED"}'

# logs "Order deleted", then "Tombstone received"
curl -s -X DELETE localhost:8080/api/v1/orders/1
```

Useful pages while it runs:

- API description: <http://localhost:8080/swagger-ui.html>
- The raw events: <http://localhost:9000>, topic `orders-db.cdc.orders`
- State of the connector: <http://localhost:8083/connectors/orders-connector/status>

For Insomnia, `learning-debezium-cdc.insomnia.json` has all requests, including those for the connector. `insomnia-collection.json` has only the ones for orders.

<a id="logs-in-splunk"></a>
### <span style="color:hsl(100,80%,45%)">Logs in Splunk</span>

Every application writes its log to the console as text, and as JSON to its own file in the folder `logs`, for example `logs/order-processor.log`. Splunk can collect these files and make them searchable. The code doesn't know about Splunk.

Splunk starts only when you accept its [General Terms](https://www.splunk.com/en_us/legal/splunk-general-terms.html). If you do, copy `.env.example` to `.env` and remove the `#` before the two settings. Then:

```bash
docker compose up -d splunk        # the first start takes a minute or two
docker compose rm -sfv splunk      # stop it and delete what it has collected
```

Open http://localhost:8000 (`admin` / `observability`), choose "Search & Reporting" and search for `index=services`, or for one application with `index=services service=order-processor`. `index=services level=ERROR` shows only the errors.

Splunk reads the folder `logs` of this repo. `mvn spring-boot:run` always writes there; in all other cases, start the applications in the main folder of the repo, or set `LOG_DIR`. All `learning-*` projects use port 8000 for Splunk, so run it for one project at a time. [learning-observability](https://github.com/himnay/learning-observability#9-logs-in-splunk) explains how it works, and how it is done in production.

<a id="what-is-in-a-change-event"></a>
## <span style="color:hsl(320,80%,58%)">6. 💡 <a name="h-06-what-is-in-a-change-event"><img src="images/icons/heading/README/06-what-is-in-a-change-event.svg" height="36" align="middle" alt="What is in a change event?"></a></span>

An event holds the row before and after the change, and says where the change came from. This is the event for a new order, slightly shortened:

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
  "source": { "db": "postgres", "schema": "public", "table": "orders", "lsn": 24023928 },
  "op": "c",
  "ts_ms": 1783937730456
}
```

`op` says what happened:

<img src="images/tables/README/op-says-what-happened.webp" width="700" alt="Table: What the field op says (c, u, d, r)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: What the field op says -->
| `op` | Meaning                 | `before`    | `after`     |
|------|-------------------------|-------------|-------------|
| `c`  | Insert (create)         | null        | the new row |
| `u`  | Update                  | the old row | the new row |
| `d`  | Delete                  | the old row | null        |
| `r`  | Read by a snapshot      | null        | the row     |

</details>

Debezium leaves out `TRUNCATE` by default. If somebody empties the table that way, consumers don't notice.

**The message key** is the primary key, `{"id":1}`. Kafka puts messages with the same key into the same partition, and keeps them in order there. So the events of *one* order always arrive in the right order. Events of different orders may not.

### <span style="color:hsl(45,80%,50%)">Why is the old row complete?</span>

It isn't by default. What PostgreSQL writes to the log about the old row depends on the table's **replica identity**:

<img src="images/tables/README/why-is-the-old-row-complete.webp" width="700" alt="Table: Why is the old row complete? (DEFAULT, FULL (this project))">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Why is the old row complete? -->
| Replica identity      | `before` of an update        | `before` of a delete                |
|-----------------------|------------------------------|-------------------------------------|
| `DEFAULT`             | null, unless the key changed | only the key is real                |
| `FULL` (this project) | the complete old row         | the complete old row                |

</details>

"Only the key is real" is a trap. For the other columns PostgreSQL sends nothing, so Debezium writes null. But where a column is `NOT NULL`, it writes a placeholder: `""`, `0` or `1970-01-01T00:00:00Z`. A deleted order then looks as if its quantity had been 0.

The migration `V1__create_orders_table.sql` therefore contains this line:

```sql
ALTER TABLE orders REPLICA IDENTITY FULL;
```

With it a consumer can see *what* changed, for example from `NEW` to `CONFIRMED`. The price is a larger log, because every update writes the whole old row as well.

**A table without a primary key is a trap.** With the default identity PostgreSQL can't describe which row was changed. Once the table is in a publication, PostgreSQL rejects every `UPDATE` and `DELETE` on it, so the *application* fails. A publication for all tables, as in this project, affects every such table in the database.

### <span style="color:hsl(200,80%,58%)">Why does a delete send two messages?</span>

After the delete event comes a second message with the same key and no value, called a **tombstone**. It is meant for Kafka, not for you. In a topic with *log compaction*, Kafka keeps only the latest message for each key, and a tombstone tells it to forget the key completely. A consumer has to expect the empty value and ignore it.

<a id="what-does-the-consumer-have-to-handle"></a>
## <span style="color:hsl(98,80%,58%)">7. 📥 <a name="h-07-what-does-the-consumer-have-to-handle"><img src="images/icons/heading/README/07-what-does-the-consumer-have-to-handle.svg" height="36" align="middle" alt="What does the consumer have to handle?"></a></span>

`OrderEventListener` in `order-processor` does three things: it ignores tombstones, turns the JSON into an `OrderChangeEvent`, and logs a line depending on `op`. A real consumer has two more questions to answer.

### <span style="color:hsl(268,80%,58%)">What if an event arrives twice?</span>

It will, sooner or later. If Kafka Connect crashes after sending events but before storing its position, it sends them again after the restart. When we created 30 orders and killed Kafka Connect two seconds later, the topic ended up with 60 events. The Kafka consumer has the same gap on its side. This is **at-least-once** delivery: nothing is lost, but events can repeat.

So handling an event twice must give the same result as handling it once. For a consumer that keeps its own copy of the orders, that means *insert or update*, and only if the event is newer than what it has. The LSN tells you, because it always grows for changes to the same row:

```sql
INSERT INTO order_copy (id, status, lsn) VALUES (?, ?, ?)
ON CONFLICT (id) DO UPDATE SET status = excluded.status, lsn = excluded.lsn
WHERE order_copy.lsn < excluded.lsn;
```

This project's consumer only writes to its log, so a repeated event does no harm here, and nothing filters it.

### <span style="color:hsl(13,80%,58%)">What if an event can't be processed?</span>

Kafka delivers a partition strictly in order, so one unreadable message would block all that follow. `KafkaConsumerConfig` tries a failing message three times, one second apart, then logs it and moves on.

For a demo that's fine. In a real system a skipped change means that your copy is wrong from then on, and only the log knows. Send such messages to a dead-letter topic, where somebody can repair and replay them.

---

<a id="what-happens-when-debezium-stops"></a>
## <span style="color:hsl(203,80%,58%)">8. 💾 <a name="h-08-what-happens-when-debezium-stops"><img src="images/icons/heading/README/08-what-happens-when-debezium-stops.svg" height="36" align="middle" alt="What happens when Debezium stops?"></a></span>

No change is lost. The slot stays in PostgreSQL, PostgreSQL keeps the log from the bookmark on, and Debezium continues there when it comes back.

This is also the biggest danger. While nobody moves the bookmark, PostgreSQL can't delete any log, and **the disk of your database fills up**. A forgotten slot can bring down the application that has nothing to do with CDC. Three situations lead there:

<img src="images/tables/README/what-happens-when-debezium-stops.webp" width="700" alt="Table: What happens when Debezium stops? (The connector is stopped or keeps failing, The connector was deleted, but its slot wasn't, The connector is fine, but its tables are quiet)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: What happens when Debezium stops? -->
| Situation                                      | What to do                                                                     |
|------------------------------------------------|--------------------------------------------------------------------------------|
| The connector is stopped or keeps failing      | Watch its state and the size of the kept log, and raise an alert early         |
| The connector was deleted, but its slot wasn't | Delete the slot as well ([section 12](#operating-the-connector))               |
| The connector is fine, but its tables are quiet | Switch on heartbeats                                                          |

</details>

The third one is surprising. Debezium confirms a position only together with an event it has sent. If nobody changes `orders` while other tables are busy, there is no event, no confirmation, and the bookmark stays where it is. With `heartbeat.interval.ms`, set to 10 seconds in `orders-connector.json`, Debezium regularly sends a small message to a topic of its own and confirms its position with it.

A heartbeat can only confirm what Debezium has seen, and it sees nothing of other databases on the same server, or of tables outside the publication. Here the publication covers all tables of the schema `cdc`, so the setting is enough for a busy table next to `orders`. In the other cases also set `heartbeat.action.query`, a small SQL statement such as an update of a one-row table. Debezium runs it with every heartbeat and so creates a change for itself. That table must be in the publication, and Debezium's database user must be allowed to write to it.

This query shows how much log each slot holds back:

```sql
SELECT slot_name, active, wal_status,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS kept_log
FROM pg_replication_slots;
```

The number follows the confirmed position with some delay. It's normal that it goes up and down. It must not keep growing.

As an emergency brake, PostgreSQL's `max_slot_wal_keep_size` limits the kept log. When the limit is reached, PostgreSQL gives up the slot to save the disk. The changes in it are then lost for Debezium, and you need a new snapshot. So use the limit *and* an alert that fires long before it.

<a id="how-do-existing-rows-get-into-kafka"></a>
## <span style="color:hsl(151,80%,50%)">9. 📸 <a name="h-09-how-do-existing-rows-get-into-kafka"><img src="images/icons/heading/README/09-how-do-existing-rows-get-into-kafka.svg" height="36" align="middle" alt="How do existing rows get into Kafka?"></a></span>

Through the snapshot from [section 3](#how-does-debezium-read-postgresql). `snapshot.mode` decides when there is one:

<img src="images/tables/README/through-the-snapshot-from-section-3-snapshot-mode.webp" width="700" alt="Table: When does snapshot.mode take a snapshot? (initial (default, and used here), no_data, when_needed, initial_only, always)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: When does snapshot.mode take a snapshot? -->
| `snapshot.mode`                     | What it does                                                         | Use it when                                                   |
|-------------------------------------|----------------------------------------------------------------------|---------------------------------------------------------------|
| `initial` (default, and used here)  | Snapshot at the first start, then follow the log                     | Normally                                                      |
| `no_data`                           | Only new changes                                                     | You don't need the old rows                                   |
| `when_needed`                       | Snapshot if there is no stored position, or the log no longer reaches back to it | It should repair itself after a long stop         |
| `initial_only`                      | Snapshot, then stop                                                  | You copy the data once                                        |
| `always`                            | Snapshot at every start                                              | The tables are small and consumers want everything each time  |

</details>

In this project the first snapshot finds nothing, because the table doesn't exist yet. To see `op = r`, register a second connector with a different `name`, `slot.name` and `topic.prefix` after you have created some orders.

A snapshot of a very large table takes hours, and until it is finished no new changes are sent. An **incremental snapshot** avoids that. It reads the table in small pieces while the connector keeps following the log. You start one by inserting a row into a signal table, as described in the [wiki note](https://github.com/himnay/learning/blob/main/learning-messaging-debezium.md#7-which-snapshot-modes-exist-and-when-do-you-use-incremental-snapshots).

<a id="what-happens-when-the-table-changes"></a>
## <span style="color:hsl(60,80%,45%)">10. 🧬 <a name="h-10-what-happens-when-the-table-changes"><img src="images/icons/heading/README/10-what-happens-when-the-table-changes.svg" height="36" align="middle" alt="What happens when the table changes?"></a></span>

There is no event for `ALTER TABLE`. PostgreSQL describes the table's new columns to Debezium before the next changed row, and from then on the events simply have the new shape. Nothing has to be restarted. The question is what the consumers make of it:

<img src="images/tables/README/what-happens-when-the-table-changes.webp" width="700" alt="Table: What happens when the table changes? (A new column, A removed column, A renamed column, Another type)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: What happens when the table changes? -->
| Change                  | What `order-processor` does                                                                   |
|-------------------------|-----------------------------------------------------------------------------------------------|
| A new column            | Nothing. `OrderSnapshot` ignores fields it doesn't know                                       |
| A removed column        | The field becomes null, without any error                                                     |
| A renamed column        | The same: the old name is null, and the new one is ignored                                    |
| Another type            | If it can't be converted, the event fails and is skipped after three attempts                 |

</details>

The two silent cases are the dangerous ones. That is the weakness of plain JSON: no one checks whether old consumers still understand the new events. Avro with a **schema registry** does check, and refuses an incompatible change before it reaches anyone.

Either way, change a captured table in small steps. Add the new column, fill both for a while, move the consumers, and only then remove the old one.

<a id="should-you-stream-the-table-or-an-outbox"></a>
## <span style="color:hsl(183,80%,50%)">11. 📨 <a name="h-11-should-you-stream-the-table-or-an-outbox"><img src="images/icons/heading/README/11-should-you-stream-the-table-or-an-outbox.svg" height="36" align="middle" alt="Should you stream the table or an outbox?"></a></span>

This project streams the `orders` table itself, because that shows the mechanism with the least code. It has a price: the columns of the table become a contract with every consumer, as the previous section shows. An event also says only that a row changed, not *why*.

Between services, an **outbox** is usually better. In the same transaction in which it saves the order, the service inserts an event into a table called `outbox`, such as "order 4711 was cancelled by the customer". Debezium streams only that table, and its *outbox event router* sends each row to the right topic. The rest works exactly as described here, but you design the events yourself, and the `orders` table is free to change.

For a complete example with an outbox, see [learning-kafka](https://github.com/himnay/learning-kafka/blob/main/kafka-core/README.md).

<a id="operating-the-connector"></a>
## <span style="color:hsl(65,80%,45%)">12. 🔧 <a name="h-12-operating-the-connector"><img src="images/icons/heading/README/12-operating-the-connector.svg" height="36" align="middle" alt="Operating the connector"></a></span>

Kafka Connect has a REST API:

```bash
curl -s localhost:8083/connectors/orders-connector/status           # is it running?
curl -s -X POST localhost:8083/connectors/orders-connector/restart  # restart it
curl -s -X PUT localhost:8083/connectors/orders-connector/stop      # stop it, keep its position
curl -s -X PUT localhost:8083/connectors/orders-connector/resume    # start it again
curl -s -X DELETE localhost:8083/connectors/orders-connector        # delete it
./register-connector.sh                                             # register it again
```

If you change `orders-connector.json`, run `docker compose up -d connect-init` again. It updates the connector, which continues from its stored position.

**Deleting the connector doesn't delete what it created in PostgreSQL.** The slot keeps holding back the log, and the publication stays too. When you don't need them any more, remove both:

```sql
SELECT pg_drop_replication_slot('orders_slot');   -- fails while a connector still uses it
DROP PUBLICATION orders_publication;
```

---

<a id="configuration"></a>
## <span style="color:hsl(150,80%,45%)">13. ⚙️ <a name="h-13-configuration-and-why-it-is-this-way"><img src="images/icons/heading/README/13-configuration-and-why-it-is-this-way.svg" height="36" align="middle" alt="Configuration and why it is this way"></a></span>

The connector, in `orders-connector.json`:

<img src="images/tables/README/the-connector-in-orders-connector-json.webp" width="860" alt="Table: The connector, in orders-connector.json (topic.prefix=orders-db, table.include.list=cdc.orders, slot.name=orders_slot, publication.name=orders_publication, heartbeat.interval.ms=10000, …)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: The connector, in orders-connector.json -->
| Setting                                      | Why                                                                                                                       |
|----------------------------------------------|---------------------------------------------------------------------------------------------------------------------------|
| `topic.prefix=orders-db`                     | Topics are called `<prefix>.<schema>.<table>`, here `orders-db.cdc.orders`                                             |
| `table.include.list=cdc.orders`           | Only this table goes to Kafka                                                                                             |
| `slot.name=orders_slot`                      | Every connector needs its own slot                                                                                        |
| `publication.name=orders_publication`        | `publication-init` creates it before the connector starts, for every table of the schema `cdc`. The table `orders` doesn't exist at that moment, but joins as soon as Flyway creates it |
| `publication.autocreate.mode=disabled`       | Debezium must not create a publication for all tables: the database also holds the tables of my other projects |
| `heartbeat.interval.ms=10000`                | Confirms the position while `orders` is quiet but other tables are busy ([section 8](#what-happens-when-debezium-stops))                          |
| `decimal.handling.mode=string`               | `"1299.99"` instead of encoded bytes, without losing precision                                                            |
| `*.converter.schemas.enable=false`           | Otherwise every message repeats the description of all its fields                                                         |
| `tombstones.on.delete=true`                  | The default, written down because the consumer relies on it                                                               |

</details>

The services:

- **Flyway creates the table,** and Hibernate only checks it (`ddl-auto: validate`). That keeps `REPLICA IDENTITY FULL` in the migration, where it can't be forgotten.
- **`OrderRequest` has the same limits as the columns.** Without them, a text that is too long would end as a `500`. A price of `9.999` would be stored as `10.00`, while the response still says `9.999`.
- **Each `application.yml` has a complete `local` and a complete `prod` section.** `local` is used unless you choose another, for example with `SPRING_PROFILES_ACTIVE=prod`. In `prod`, the database login comes from `DB_USER` and `DB_PASSWORD`.

<a id="tests"></a>
## <span style="color:hsl(288,80%,58%)">14. 🧪 <a name="h-14-tests"><img src="images/icons/heading/README/14-tests.svg" height="36" align="middle" alt="Tests"></a></span>

```bash
mvn verify   # needs Docker for PostgreSQL
```

<img src="images/tables/README/tests.webp" width="700" alt="Table: Tests (OrderControllerUnitTest, OrderControllerIntegrationTest, OrderChangeEventDeserializationTest, OrderEventListenerIntegrationTest)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Tests -->
| Test                                  | Runs with                  | Checks                                                                                      |
|---------------------------------------|----------------------------|---------------------------------------------------------------------------------------------|
| `OrderControllerUnitTest`             | [`@WebMvcTest`][WebMvcTest] | Validation and status codes                                                                |
| `OrderControllerIntegrationTest`      | PostgreSQL in Testcontainers | Create, read, change and delete an order, and the table's replica identity                |
| `OrderChangeEventDeserializationTest` | plain JUnit                | Debezium's JSON becomes the right Java object                                               |
| `OrderEventListenerIntegrationTest`   | [`@EmbeddedKafka`][EmbeddedKafka] | Create, delete and tombstone are handled, and an unreadable message doesn't block the next |

</details>

No test covers Debezium itself. The way from the table to the topic is what you see when you run the project.

Unit tests are in `src/test/java/unit` and integration tests in `src/test/java/intg`.

<a id="before-production"></a>
## <span style="color:hsl(5,80%,58%)">15. ⚠️ <a name="h-15-before-you-use-this-in-production"><img src="images/icons/heading/README/15-before-you-use-this-in-production.svg" height="36" align="middle" alt="Before you use this in production"></a></span>

The sections above already name the main points: monitor the slot (8), make consumers idempotent and keep failed events (7), and prefer Avro and an outbox (10, 11). Beyond those:

- **Use a database user of its own** with only the `REPLICATION` right and `SELECT` on the captured tables, and let an administrator create the publication. This project uses the superuser `postgres`, which a publication for all tables requires.
- **Encrypt** the connections to PostgreSQL and Kafka, and keep passwords out of the connector's JSON. Kafka Connect can read them from a file or a vault.
- **Think about failover.** A slot exists only on the primary server. After a switch to a standby it is missing, and changes can get lost without an error. PostgreSQL 17 and later can copy slots to the standby. The [wiki note](https://github.com/himnay/learning/blob/main/learning-messaging-debezium.md#10-4-primary-failover-slot-gap) explains how.
- **Stay current.** This project uses Debezium 3.6. The newest stable series is 3.8 (as of Dec 2026).

<a id="alternatives-and-further-reading"></a>
## <span style="color:hsl(340,80%,58%)">16. 📚 <a name="h-16-alternatives-and-further-reading"><img src="images/icons/heading/README/16-alternatives-and-further-reading.svg" height="36" align="middle" alt="Alternatives and further reading"></a></span>

Debezium also runs without Kafka Connect: as **Debezium Server**, which sends to systems such as Kinesis, Pub/Sub or Redis Streams, or as a library inside a Java application.

<img src="images/tables/README/alternatives-and-further-reading.webp" width="700" alt="Table: Alternatives and further reading (Kafka Connect JDBC source, PostgreSQL logical replication, AWS DMS, Fivetran, Airbyte)">

<details><summary>Table as text (to search, copy and use the links)</summary>

<!-- title: Alternatives and further reading -->
| Alternative                    | Difference                                                                  |
|--------------------------------|-----------------------------------------------------------------------------|
| Kafka Connect JDBC source      | Polls the tables, so it misses deletes and states in between                |
| PostgreSQL logical replication | Copies from PostgreSQL to PostgreSQL only                                   |
| AWS DMS                        | A managed service, mainly for migrating databases to AWS                    |
| Fivetran, Airbyte              | Made for loading data into a warehouse, not for events between services     |

</details>

- [Debezium: PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html), the reference for every setting
- [Debezium releases](https://debezium.io/releases/)
- [PostgreSQL: logical decoding](https://www.postgresql.org/docs/current/logicaldecoding.html)
- [Transactional outbox, AWS Prescriptive Guidance](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html)
- [Change data capture methods compared, DataCamp](https://www.datacamp.com/blog/change-data-capture)
- [Wiki note: Debezium](https://github.com/himnay/learning/blob/main/learning-messaging-debezium.md), with interview questions

<!-- Library classes mentioned above, linked to their source at the versions this project builds with. -->

[EmbeddedKafka]: https://github.com/spring-projects/spring-kafka/blob/v4.1.2/spring-kafka-test/src/main/java/org/springframework/kafka/test/context/EmbeddedKafka.java
[WebMvcTest]: https://github.com/spring-projects/spring-boot/blob/v4.1.2/module/spring-boot-webmvc-test/src/main/java/org/springframework/boot/webmvc/test/autoconfigure/WebMvcTest.java
