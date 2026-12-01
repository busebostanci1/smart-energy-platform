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
- **Writes are idempotent.** `alarms` has a unique key on
  `(meter_id, timestamp, alarm_type)` and inserts ignore conflicts, so a message
  redelivered by Kafka (at-least-once) cannot create a duplicate alarm.

## Failure Testing and Results

Every number below was read from the running system (Prometheus metrics, `psql`
row counts, service logs). When two counters were compared, the traffic was
paused first so both were read at the same moment. These results cover the
scenarios listed, not every possible failure.

**Delivery rule:** a consumer writes to the table first and commits the Kafka
offset second. A crash between the two can only cause a *duplicate*, never a
loss, and the unique key plus `ON CONFLICT DO NOTHING` absorbs the duplicate
(at-least-once delivery with idempotent writes).

| Scenario | What happened | Result |
|---|---|---|
| `db_writer` killed with `taskkill /F` while meters kept publishing | Consumer lag grew at about 4.9 msg/s (10 meters every 2 s is 5 msg/s) while the other consumer group kept up | After restart the backlog was drained. Offsets and counters agreed: 13150 messages read, 13150 rows inserted, 0 duplicates |
| PostgreSQL stopped, `db_writer` v3 | The consumer retried inside one call and stopped polling; after 5 minutes (`max.poll.interval.ms`) Kafka removed it from the group, the next offset commit was rejected and the process crashed | A real bug found by the test. After restart: 3000 read, 2999 new, 1 duplicate absorbed by `ON CONFLICT`. No loss |
| PostgreSQL stopped for 8 minutes, `db_writer` v4 (keeps polling, pauses and resumes the partitions) | Stayed alive, retried with backoff 1, 2, 4, 8, 16, 30 s, resumed when the database returned | Gateway delivered 3580 = consumer read 3580 = rows inserted 3580 = table growth 3580. 0 duplicates |
| PostgreSQL stopped for 8 minutes, `alarm_service` v5.2 | Stayed alive, kept polling, wrote the pending events after recovery | `START` 6 to 7, `REMINDER` 9 to 18, `END` 5 to 6: 11 new events, equal to the service's own counter |
| `kafka_lag_exporter` stopped | `KafkaLagExporterDown` was Pending after about 8 s and Firing after 1 min 28 s | Alert rule works as designed |
| Kafka stopped while `kafka_lag_exporter` was running | The exporter kept publishing its last lag value (0) while Kafka was dead: a healthy-looking lie | Fixed in v3: a separate `kafka_lag_measure_ok` gauge (1/0) and the stale series are dropped on failure. Alert `KafkaLagMeasureFailed` |
| PostgreSQL stopped, comparing two alerts | `DbWriterLagHigh` (lag above 500 for 5 min) fired after 6 min 20 s; `DbWriterDbDown` (`db_up == 0` for 1 min) fired after about 1 min | A symptom-based alert is slow, a cause-based alert is fast. Both are kept |

### Not covered yet

- A systematic loss measurement during a Kafka broker restart under live traffic.
- Behaviour when PostgreSQL changes while no message is flowing: `db_up` is only
  refreshed when `db_writer` touches the database.