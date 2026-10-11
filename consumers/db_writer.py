"""
DB Writer v1: Kafka'daki sayac okumalarini PostgreSQL'e yazar.

Fis-imza kurali (Kafka -> veritabani versiyonu):
  1) Once okumayi veritabanina yaz ve commit et (murekkeple yaz)
  2) SONRA Kafka'ya "buraya kadar islendi" de (offset commit)
Ikisinin arasinda cokersek: kayip YOK, kopya olur.
Kopyayi ON CONFLICT DO NOTHING zararsiz hale getirir (rowcount = 0).

v1 bilerek basit: her mesaj icin ayri veritabani commit'i ve ayri Kafka commit'i.
"""
import json
import os
import time

import psycopg
from confluent_kafka import Consumer

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "meter-data"
GROUP_ID = "db-writer"
DB_DSN = "host=localhost port=5432 dbname=smart_energy user=energy_app password=smartenergy"

FIELDS = ("meter_id", "timestamp", "consumption", "voltage", "current", "power", "status")

INSERT_SQL = """
    INSERT INTO meter_readings (meter_id, timestamp, consumption, voltage, current, power, status)
    VALUES (%(meter_id)s, %(timestamp)s, %(consumption)s, %(voltage)s, %(current)s, %(power)s, %(status)s)
    ON CONFLICT (meter_id, timestamp) DO NOTHING
"""


def parse(value):
    """Kafka mesajini tablo satirina cevirir. Bozuksa ValueError/TypeError/KeyError firlatir."""
    reading = json.loads(value)
    return {field: reading[field] for field in FIELDS}


def main():
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "client.id": "db-writer-1",
        "enable.auto.commit": False,       # deftere otomatik yazma YOK, biz yazacagiz
        "auto.offset.reset": "earliest",   # arsiv: defter yoksa en bastan basla
    })

    def on_assign(c, partitions):
        print(f"[db-writer] ATANDI: {[p.partition for p in partitions]}")

    consumer.subscribe([KAFKA_TOPIC], on_assign=on_assign)
    conn = psycopg.connect(DB_DSN)

    read = inserted = duplicates = skipped = 0
    start = time.monotonic()
    print(f"[db-writer] group={GROUP_ID} basladi. PID={os.getpid()}. Durdurmak icin Ctrl+C")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[db-writer] KAFKA HATA: {msg.error()}")
                continue

            read += 1

            # Bozuk mesaj: veritabanina yazma, ama defterde gec (yoksa sonsuza kadar takilir)
            try:
                reading = parse(msg.value())
            except (ValueError, TypeError, KeyError) as e:
                skipped += 1
                print(f"[db-writer] ATLANDI P{msg.partition()} offset={msg.offset()}: {e!r}")
                consumer.commit(message=msg, asynchronous=False)
                continue

            # 1) ONCE veritabani
            cur = conn.execute(INSERT_SQL, reading)
            conn.commit()
            if cur.rowcount == 1:
                inserted += 1
            else:
                duplicates += 1

            # 2) SONRA Kafka defteri
            consumer.commit(message=msg, asynchronous=False)

            if read % 500 == 0:
                print(f"[db-writer] okunan={read} yeni={inserted} kopya={duplicates} "
                      f"atlanan={skipped} | son: P{msg.partition()} offset={msg.offset()}")
    except KeyboardInterrupt:
        pass
    finally:
        elapsed = time.monotonic() - start
        consumer.close()
        conn.close()
        rate = read / elapsed if elapsed > 0 else 0
        print(f"[db-writer] kapandi. Okunan {read}, yeni {inserted}, kopya {duplicates}, "
              f"atlanan {skipped}. Sure {elapsed:.1f} sn (~{rate:.0f} mesaj/sn)")


if __name__ == "__main__":
    main()