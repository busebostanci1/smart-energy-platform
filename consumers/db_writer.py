"""
DB Writer v3: Kafka'daki sayac okumalarini PostgreSQL'e yazar.

Kural (kitap ve ayrac):
  1) Once okumayi tabloya yaz ve commit et
  2) SONRA Kafka'ya ayraci koy (offset commit)
Ikisinin arasinda cokersek: kayip YOK, kopya olur.
Kopyayi ON CONFLICT DO NOTHING zararsiz hale getirir (rowcount = 0).

v2: Veritabani kapaliysa program kapanmaz. Ayni okumayi elinde tutup
bekler ve tekrar dener. Bekleme suresi her seferinde ikiye katlanir
(1, 2, 4, 8, 16, 30, 30... sn). Buna "exponential backoff" denir.

v3'te yeni: /metrics (port 8001). Prometheus bu adrese bakip servisin
skor tahtasini okur:
  - 4 counter (sadece artar): okunan, yeni, kopya, atlanan
  - 1 gauge (inip cikar): db_up (1 = veritabanina yazabiliyorum, 0 = hayir)

Not: Baglanti denemesi en fazla connect_timeout kadar surer (localhost iki adres
denedigi icin Windows'ta ~10 sn). Yoksa okuyucu kapinin onunde donup kalabilir.

Bilinen sinir: Bekleme 5 dakikayi gecerse Kafka okuyucuyu gruptan cikarir
(max.poll.interval.ms). Kayip yine olmaz; okuyucuyu yeniden baslatmak gerekir.
"""
import json
import os
import time

import psycopg
from confluent_kafka import Consumer
from prometheus_client import Counter, Gauge, start_http_server

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "meter-data"
GROUP_ID = "db-writer"
# connect_timeout=5: Windows'ta kapali veritabanina baglanma denemesi hata vermek yerine
# sonsuza kadar bekleyebiliyor (conn_test.py ile olctuk). 5 sn icinde cevap yoksa vazgec.
DB_DSN = ("host=localhost port=5432 dbname=smart_energy user=energy_app password=smartenergy "
          "connect_timeout=5")

METRICS_PORT = 8001   # Prometheus bu porttan skor tahtasini okuyacak

RETRY_START_S = 1     # ilk bekleme
RETRY_MAX_S = 30      # bekleme en fazla bu kadar uzar

FIELDS = ("meter_id", "timestamp", "consumption", "voltage", "current", "power", "status")

INSERT_SQL = """
    INSERT INTO meter_readings (meter_id, timestamp, consumption, voltage, current, power, status)
    VALUES (%(meter_id)s, %(timestamp)s, %(consumption)s, %(voltage)s, %(current)s, %(power)s, %(status)s)
    ON CONFLICT (meter_id, timestamp) DO NOTHING
"""

# --- Skor tahtasi (metrikler) ---
# Counter: sadece artar. Gauge: inip cikar.
MESSAGES_READ = Counter("db_writer_messages_read_total",
                        "Kafka'dan okunan toplam mesaj")
ROWS_INSERTED = Counter("db_writer_rows_inserted_total",
                        "Tabloya yeni yazilan satir")
ROWS_DUPLICATE = Counter("db_writer_rows_duplicate_total",
                         "ON CONFLICT ile atlanan kopya satir")
MESSAGES_SKIPPED = Counter("db_writer_messages_skipped_total",
                           "Bozuk oldugu icin atlanan mesaj")
DB_UP = Gauge("db_writer_db_up",
              "Veritabanina yazabiliyor mu (1 = evet, 0 = hayir)")


def parse(value):
    """Kafka mesajini tablo satirina cevirir. Bozuksa ValueError/TypeError/KeyError firlatir."""
    reading = json.loads(value)
    return {field: reading[field] for field in FIELDS}


class Database:
    """Veritabani baglantisi. Baglanti koparsa bekleyip tekrar baglanir."""

    def __init__(self, dsn):
        self.dsn = dsn
        self.conn = None

    def insert(self, reading):
        """Okumayi yazar ve 1 (yeni) ya da 0 (kopya) dondurur.
        Veritabani kapaliysa yazabilene kadar bekler; asla vazgecmez."""
        delay = RETRY_START_S
        had_error = False
        while True:
            try:
                if self.conn is None:
                    self.conn = psycopg.connect(self.dsn)
                    if had_error:
                        print("[db-writer] VERITABANI GERI GELDI, devam ediliyor")
                cur = self.conn.execute(INSERT_SQL, reading)
                self.conn.commit()
                DB_UP.set(1)   # commit basarili: veritabani ayakta
                return cur.rowcount
            except psycopg.OperationalError as e:
                had_error = True
                DB_UP.set(0)   # veritabanina ulasilamadi
                first_line = str(e).strip().splitlines()[0] if str(e).strip() else type(e).__name__
                print(f"[db-writer] VERITABANI YOK ({first_line}). {delay} sn sonra tekrar denenecek")
                self.close()
                time.sleep(delay)
                delay = min(delay * 2, RETRY_MAX_S)

    def close(self):
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:
                pass
            self.conn = None


def main():
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "client.id": "db-writer-1",
        "enable.auto.commit": False,       # ayraci otomatik koyma, biz koyacagiz
        "auto.offset.reset": "earliest",   # arsiv: ayrac yoksa en bastan basla
    })

    def on_assign(c, partitions):
        print(f"[db-writer] ATANDI: {[p.partition for p in partitions]}")

    consumer.subscribe([KAFKA_TOPIC], on_assign=on_assign)
    db = Database(DB_DSN)

    # Skor tahtasini yayinlamaya basla: http://localhost:8001/metrics
    start_http_server(METRICS_PORT)

    read = inserted = duplicates = skipped = 0
    start = time.monotonic()
    print(f"[db-writer] group={GROUP_ID} basladi. PID={os.getpid()}. "
          f"Metrikler: http://localhost:{METRICS_PORT}/metrics. Durdurmak icin Ctrl+C")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[db-writer] KAFKA HATA: {msg.error()}")
                continue

            read += 1
            MESSAGES_READ.inc()

            # Bozuk mesaj: tabloya yazma, ama ayraci gec (yoksa sonsuza kadar takilir)
            try:
                reading = parse(msg.value())
            except (ValueError, TypeError, KeyError) as e:
                skipped += 1
                MESSAGES_SKIPPED.inc()
                print(f"[db-writer] ATLANDI P{msg.partition()} offset={msg.offset()}: {e!r}")
                consumer.commit(message=msg, asynchronous=False)
                continue

            # 1) ONCE tablo (gerekirse bekleyip tekrar dener)
            if db.insert(reading) == 1:
                inserted += 1
                ROWS_INSERTED.inc()
            else:
                duplicates += 1
                ROWS_DUPLICATE.inc()

            # 2) SONRA ayrac
            consumer.commit(message=msg, asynchronous=False)

            if read % 500 == 0:
                print(f"[db-writer] okunan={read} yeni={inserted} kopya={duplicates} "
                      f"atlanan={skipped} | son: P{msg.partition()} offset={msg.offset()}")
    except KeyboardInterrupt:
        pass
    finally:
        elapsed = time.monotonic() - start
        consumer.close()
        db.close()
        rate = read / elapsed if elapsed > 0 else 0
        print(f"[db-writer] kapandi. Okunan {read}, yeni {inserted}, kopya {duplicates}, "
              f"atlanan {skipped}. Sure {elapsed:.1f} sn (~{rate:.0f} mesaj/sn)")


if __name__ == "__main__":
    main()