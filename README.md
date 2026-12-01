# Smart Energy Streaming Platform

A real-time data pipeline for smart electricity meters. Simulated meters publish
readings over MQTT, the readings flow through Kafka into PostgreSQL, and a
separate consumer raises alarms when the voltage leaves the 207-253 V band.
The whole pipeline is monitored with Prometheus alerts and a Grafana dashboard.

This is a learning and portfolio project (Data Engineering / Backend). Its
focus is not only that the pipeline works, but that its failure behaviour was
**measured**: broker restarts, database outages, and consumer lag.

## Architecture

```
Simulator --MQTT (QoS 1)--> Mosquitto --> Gateway (:8000)
                                              |
                                              v
                          Kafka topic "meter-data" (3 partitions, key = meter_id)
                              |                                  |
                              v                                  v
                 db_writer (:8001, group "db-writer")   alarm_service (:8002, group "alarm")
                              |                                  |
                              v                                  v
                   PostgreSQL: meter_readings            PostgreSQL: alarms
                                                         (START / REMINDER / END)

Prometheus (:9090) scrapes :8000-:8003  -->  Grafana (:3000)
kafka_lag_exporter (:8003) publishes consumer lag for both groups
```

| Component | Role |
|---|---|
| Simulator | Generates meter readings, can inject faults (e.g. low voltage) |
| Mosquitto | MQTT broker, QoS 1 delivery from the meters |
| Gateway | Receives MQTT messages and publishes them to Kafka |
| Kafka | Durable buffer between ingestion and consumers |
| db_writer | Writes readings to PostgreSQL (at-least-once, idempotent) |
| alarm_service | Detects out-of-band voltage and tracks alarm lifecycle |
| kafka_lag_exporter | Exposes consumer lag as Prometheus metrics |
| Prometheus + Grafana | Metrics, alert rules, dashboard |

## Technology Stack

| Layer | Technology |
|---|---|
| Language | Python 3.14 |
| Python libraries | paho-mqtt, confluent-kafka, psycopg, prometheus-client |
| Messaging | Eclipse Mosquitto 2.1.2 (MQTT, QoS 1), Apache Kafka 4.3.1 (KRaft mode) |
| Storage | PostgreSQL 18 |
| Monitoring | Prometheus 3.16, Grafana 13.1 |
| Platform | Windows 11, every service runs natively (no containers yet) |

## Alarm Mechanism

The voltage limits follow EN 50160 (nominal 230 V, plus or minus 10 %):
below **207 V** is `LOW_VOLTAGE`, above **253 V** is `HIGH_VOLTAGE`.

Writing one row per bad reading would flood the table, so `alarm_service`
records the **lifecycle** of a fault instead:

| Event | When it is written |
|---|---|
| `START` | The first dangerous reading of a meter |
| `REMINDER` | The fault is still ongoing, once every 60 seconds (`REMIND_EVERY_S`) |
| `END` | The meter returned to the normal band |

A one-hour fault therefore produces about 1 `START`, 59 `REMINDER` and 1 `END`
row, not one row per reading.

Two properties make the alarm service safe to restart:

- **State is restored from the database.** On startup the last event of every
  meter is read back. A service restart in the middle of a fault does not write
  a second `START`.
- **Writes are idempotent.** `alarms` has a primary key on
  `(meter_id, timestamp, alarm_type)` and inserts ignore conflicts, so a message
  redelivered by Kafka (at-least-once) cannot create a duplicate alarm.

## Failure Testing and Results

Every number below was read from the running system (Prometheus metrics, `psql`
row counts, service logs). When two counters were compared, the traffic was
paused first so both were read at the same moment. These results cover the
scenarios listed, not every possible failure.

**Delivery rule:** a consumer writes to the table first and commits the Kafka
offset second. A crash between the two can only cause a *duplicate*, never a
loss, and the primary key plus `ON CONFLICT DO NOTHING` absorbs the duplicate
(at-least-once delivery with idempotent writes).

| Scenario | What happened | Result |
|---|---|---|
| `db_writer` killed with `taskkill /F` while meters kept publishing | Consumer lag grew at about 4.9 msg/s (10 meters every 2 s is 5 msg/s) while the other consumer group kept up | After restart the backlog was drained. Offsets and counters agreed: 13150 messages read, 13150 rows inserted, 0 duplicates |
| PostgreSQL stopped, `db_writer` v3 | The consumer retried inside one call and stopped polling; after 5 minutes (`max.poll.interval.ms`) Kafka removed it from the group, the next offset commit was rejected and the process crashed | A real bug found by the test. After restart: 3000 read, 2999 new, 1 duplicate absorbed by `ON CONFLICT`. No loss |
| PostgreSQL stopped for more than 8 minutes, `db_writer` v4 (keeps polling, pauses and resumes the partitions) | Stayed alive, retried with backoff 1, 2, 4, 8, 16, 30 s, resumed when the database returned | Gateway delivered 3580 = consumer read 3580 = rows inserted 3580 = table growth 3580. 0 duplicates |
| PostgreSQL stopped for about 14 minutes (22:43 to 22:57), `alarm_service` v5.2 | Stayed alive, kept polling, wrote the pending events after recovery | `START` 6 to 7, `REMINDER` 9 to 18, `END` 5 to 6: 11 new events, equal to the service's own counter |
| `kafka_lag_exporter` stopped | `KafkaLagExporterDown` was Pending after about 8 s and Firing after 1 min 28 s | Alert rule works as designed |
| Kafka stopped while `kafka_lag_exporter` was running | The exporter kept publishing its last lag value (0) while Kafka was dead: a healthy-looking lie | Fixed in v3: a separate `kafka_lag_measure_ok` gauge (1/0) and the stale series are dropped on failure. Alert `KafkaLagMeasureFailed` |
| PostgreSQL stopped, comparing two alerts | `DbWriterLagHigh` (lag above 500 for 5 min) fired after 6 min 20 s; `DbWriterDbDown` (`db_up == 0` for 1 min) fired after about 1 min | A symptom-based alert is slow, a cause-based alert is fast. Both are kept |

![Grafana dashboard during the PostgreSQL outage test](docs/grafana-postgres-outage.png)

*Grafana, 20 Nov 2026, 22:30 to 23:10. While PostgreSQL was stopped (22:43 to 22:57) the consumer lag climbed to about 3100 messages and the `db_writer` rate stayed at 0. After recovery the lag dropped and the rate showed a burst while the backlog was drained.*

### Not covered yet

- A systematic loss measurement during a Kafka broker restart under live traffic.
- Behaviour when PostgreSQL changes while no message is flowing: `db_up` is only
  refreshed when `db_writer` touches the database.

## Monitoring

Prometheus scrapes four targets every 15 seconds: `gateway` (:8000),
`db_writer` (:8001), `alarm_service` (:8002) and `kafka_lag` (:8003). Each
service exposes its own metrics, for example read, inserted and duplicate
counters, a `db_up` gauge, and the number of open alarms.

### Alert rules (`monitoring/prometheus/alerts.yml`)

| Alert | Condition | For | Why it exists |
|---|---|---|---|
| `DbWriterLagHigh` | `sum(kafka_consumer_lag{group="db-writer"}) > 500` | 5 min | Symptom alert: catches any cause that makes `db_writer` fall behind |
| `DbWriterDbDown` | `db_writer_db_up == 0` | 1 min | Cause alert: fast, found after the lag alert proved too slow (6 min 20 s) |
| `KafkaLagExporterDown` | `up{job="kafka_lag"} == 0` | 1 min | Watches the watcher: without the exporter the lag alerts would be blind |
| `KafkaLagMeasureFailed` | `kafka_lag_measure_ok == 0` | 1 min | The exporter is alive but cannot reach Kafka |

The `for` duration only delays *opening* an alert, which filters short blips.
It never delays closing. There is no Alertmanager yet, so alerts are visible in
the Prometheus UI but not sent anywhere.

### Grafana dashboard

The dashboard "Smart Energy - Pipeline" has five panels and refreshes every
10 seconds. Its definition is versioned in
`monitoring/grafana/smart-energy-pipeline.json`.

| Panel | Query | Reading it |
|---|---|---|
| Service status | `up` | One tile per job: red 0 = down, green 1 = up |
| DB connection | `db_writer_db_up` | Red 0 = `db_writer` cannot reach PostgreSQL |
| Open alarms | `alarm_open_alarms` | Green 0 = none open, red = at least one |
| Consumer LAG | `sum by (group) (kafka_consumer_lag)` | Backlog per consumer group, axis starts at 0 |
| Message rate | `rate(...[1m])` of gateway delivered and rows inserted | The two lines overlap when the pipeline keeps up |

A missing metric is shown in orange as "Veri Yok" (no data) on the DB and
open-alarm tiles, because *unknown* is not the same as *zero* or *healthy*.

To restore the dashboard on another Grafana: Dashboards, New, Import, and
upload the JSON file.

## Setup

Tested on Windows 11 with every service running natively. Mosquitto,
PostgreSQL and Grafana run as Windows services; the rest are started by hand,
one terminal each.

### Prerequisites

- Python 3.14
- Apache Kafka 4.3.1 in KRaft mode, installed in `C:\Kafka`
  (`scripts\kafka-server-windows.properties` is the broker configuration used
  here and `scripts\start_kafka.bat` starts it)
- Eclipse Mosquitto 2.1.2 (MQTT broker, default port)
- PostgreSQL 18 with a database `smart_energy` and a user `energy_app`
- Prometheus 3.16 (in `C:\Prometheus`) and Grafana 13.1

### 1. Python environment

```
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Database

The services read the database password from the `PGPASSWORD` environment
variable. Set it once and open a new terminal (replace the placeholder):

```
setx PGPASSWORD "<your password>"
```

Create the tables on an **empty** database, once, in this order:

```
psql -h localhost -U energy_app -d smart_energy -f sql\001_create_meter_readings.sql
psql -h localhost -U energy_app -d smart_energy -f sql\002_create_alarms.sql
psql -h localhost -U energy_app -d smart_energy -f sql\003_alarm_events.sql
```

Warning: `003` starts with `TRUNCATE alarms`. Never run it again on a database
that holds alarms. The primary keys are `(meter_id, timestamp)` for readings and
`(meter_id, timestamp, alarm_type)` for alarms; they make the writes idempotent.

### 3. Kafka topic

With the broker running (step 4), create the topic with three partitions. The
broker default is one partition, so this step matters:

```
C:\Kafka\bin\windows\kafka-topics.bat --create --if-not-exists --topic meter-data --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
```

### 4. Start the services

Open one terminal per line, in the project folder, with the virtual
environment activated (except Kafka and Prometheus). Start Kafka first.

| Terminal | Command |
|---|---|
| Kafka | `scripts\start_kafka.bat` |
| DB Writer | `python consumers\db_writer.py` |
| Alarm | `python consumers\alarm_service.py` |
| Gateway | `python gateway\gateway.py` |
| Lag exporter | `python monitoring\kafka_lag_exporter.py` |
| Prometheus | `C:\Prometheus\prometheus.exe --config.file=monitoring\prometheus\prometheus.yml --storage.tsdb.path=C:\Prometheus\data` |
| Simulator | `python simulator\simulator.py` |

### 5. Check that it works

- `http://localhost:9090/targets` should list four targets, all UP.
- `http://localhost:3000` is Grafana. Import
  `monitoring/grafana/smart-energy-pipeline.json` and add a Prometheus data
  source that points to `http://localhost:9090`.

### Inject a fault

```
python simulator\simulator.py --fault METER-004 low 20 600
```

This drives `METER-004` below 207 V starting 20 seconds after launch, for 600
seconds. Watch `START`, `REMINDER` and `END` appear in the `alarms` table.
## Known Limitations

These were found by testing or by reading the code, and are left as they are
on purpose or for lack of time.

- **`db_up` can be stale while idle.** `db_writer` only touches PostgreSQL when
  it has a row to write, so with no traffic a database outage is invisible
  until the next message arrives.
- **`kafka_lag_exporter` opens a new Kafka consumer on every poll.** This is
  cheap at this scale but wasteful.
- **`commit_safely` was not exercised.** The safety net in `alarm_service` for
  an offset commit after losing the consumer group exists, but no test has
  triggered it (the outage tests never removed the consumer from the group).
- **Stat tiles show the last value of the selected time range.** With a very
  wide range (for example 30 days) the sampling is coarse and a tile can show
  an old value instead of the current state.
- **The database password lives in an environment variable** (`PGPASSWORD`),
  which is plain text in the user profile. It is never written to the code or
  to Git.
- **The Grafana dashboard is stored in Grafana, not in Git.** The JSON export
  has to be refreshed by hand after every change.
- **Kafka keeps messages forever.** The `meter-data` topic has `retention.ms=-1`, so the log is never deleted and the disk would eventually fill up on a long run.
- **Single node.** One Kafka broker and one PostgreSQL instance, no replication.

## Future Work

- Run the whole stack with Docker Compose (not done yet: it needs WSL 2 on
  Windows Home and the laptop is memory-constrained).
- Add Alertmanager so that alerts are routed, grouped and sent to a channel
  instead of only being visible in the Prometheus UI.
- Measure message loss during a Kafka broker restart under live traffic.
- Provision the Grafana dashboard from the JSON file automatically.
- Replace the environment variable with a password file or a secret store.