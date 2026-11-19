"""
DB Writer v4.2: Kafka'daki sayac okumalarini PostgreSQL'e yazar.

Kural (kitap ve ayrac):
  1) Once okumayi tabloya yaz ve commit et
  2) SONRA Kafka'ya ayraci koy (offset commit)
Ikisinin arasinda cokersek: kayip YOK, kopya olur.
Kopyayi ON CONFLICT DO NOTHING zararsiz hale getirir (rowcount = 0).

v2: Veritabani kapaliysa program kapanmaz. Ayni okumayi elinde tutup
bekler ve tekrar dener. Bekleme suresi her seferinde ikiye katlanir
(1, 2, 4, 8, 16, 30, 30... sn). Buna "exponential backoff" denir.

v3: /metrics (port 8001). Prometheus bu adrese bakip servisin
skor tahtasini okur:
  - 4 counter (sadece artar): okunan, yeni, kopya, atlanan
  - 1 gauge (inip cikar): db_up (1 = veritabanina yazabiliyorum, 0 = hayir)

v4: Uzun veritabani kesintisinde cokmez.
  - DB yokken okuma DURAKLATILIR (pause) ve bekleme sirasinda poll cagrilmaya
    devam eder; boylece Kafka bizi "olu" sanip gruptan cikarmaz
    (max.poll.interval.ms = 5 dk).
  - DB gelince okuma devam eder (resume).
  - Yine de gruptan cikarilirsak commit hatasi programi oldurmez; mesaj yeniden
    okunur, kopyayi ON CONFLICT zararsiz yapar.

v4.1: Acilista db_up'i OLCEREK ayarlar. Eskiden ilk yazima kadar 0 gorunurdu
  (veritabani saglikliyken bile "dusmus" izlenimi). Simdi acilista bir kez
  baglanmayi deneriz; sonuca gore 1 ya da 0 olur.

v4.2 (yeni): Sifre kodda DEGIL. PostgreSQL'in istemci kutuphanesi (libpq) sifreyi
  PGPASSWORD ortam degiskeninden kendiligiden okur; DSN'de password yok.
  Degisken tanimli degilse program acilista acik bir hata verip kapanir
  (aksi halde "veritabani yok" gibi yanlis bir teshise yol acardi).

Not: Baglanti denemesi en fazla connect_timeout kadar surer (localhost iki adres
denedigi icin Windows'ta ~10 sn). Yoksa okuyucu kapinin onunde donup kalabilir.
"""
import json
import os
import time

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from prometheus_client import Counter, Gauge, start_http_server

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "meter-data"
GROUP_ID = "db-writer"
# connect_timeout=5: Windows'ta kapali veritabanina baglanma denemesi hata vermek yerine
# sonsuza kadar bekleyebiliyor (conn_test.py ile olctuk). 5 sn icinde cevap yoksa vazgec.
# Sifre burada YOK: PGPASSWORD ortam degiskeninden gelir (libpq otomatik okur).
DB_DSN = ("host=localhost port=5432 dbname=smart_energy user=energy_app "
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

# Commit sirasinda bu hatalari alirsak "gruptan ciktik" demektir: mesaj yeniden okunur.
LEFT_GROUP_ERRORS = (
    KafkaError.UNKNOWN_MEMBER_ID,
    KafkaError.ILLEGAL_GENERATION,
    KafkaError.REBALANCE_IN_PROGRESS,
)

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
    """Veritabani baglantisi. Baglanti koparsa bekleyip tekrar baglanir.

    Opsiyonel kancalar (hook):
      on_down:    kesinti BASLADIGINDA bir kez cagrilir
      on_wait:    bekleme sirasinda yaklasik her saniye cagrilir
      on_recover: yazma tekrar basarili oldugunda cagrilir
    """

    def __init__(self, dsn, on_down=None, on_wait=None, on_recover=None):
        self.dsn = dsn
        self.conn = None
        self.on_down = on_down
        self.on_wait = on_wait
        self.on_recover = on_recover

    def probe(self):
        """Acilista bir kez baglanmayi dener, db_up'i ona gore ayarlar. True/False dondurur."""
        try:
            with psycopg.connect(self.dsn) as conn:
                conn.execute("SELECT 1")
            DB_UP.set(1)
            return True
        except psycopg.OperationalError:
            DB_UP.set(0)
            return False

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
                if had_error and self.on_recover:
                    self.on_recover()
                return cur.rowcount
            except psycopg.OperationalError as e:
                if not had_error and self.on_down:
                    self.on_down()
                had_error = True
                DB_UP.set(0)   # veritabanina ulasilamadi
                first_line = str(e).strip().splitlines()[0] if str(e).strip() else type(e).__name__
                print(f"[db-writer] VERITABANI YOK ({first_line}). {delay} sn sonra tekrar denenecek")
                self.close()
                self._wait(delay)
                delay = min(delay * 2, RETRY_MAX_S)

    def _wait(self, seconds):
        """Bekler ama araya girip on_wait cagirir (Kafka'ya 'yasiyorum' demek icin)."""
        end = time.monotonic() + seconds
        while True:
            remaining = end - time.monotonic()
            if remaining <= 0:
                return
            if self.on_wait:
                self.on_wait()
            time.sleep(min(1.0, remaining))

    def close(self):
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:
                pass
            self.conn = None


def commit_safely(consumer, msg):
    """Ayraci koyar. Gruptan cikarilmissak programi oldurmez, mesaj yeniden okunur."""
    try:
        consumer.commit(message=msg, asynchronous=False)
        return True
    except KafkaException as e:
        err = e.args[0]
        if err.code() in LEFT_GROUP_ERRORS:
            print(f"[db-writer] UYARI: ayrac konamadi ({err.name()}); mesaj yeniden okunacak, "
                  f"kopyayi ON CONFLICT yakalar")
            return False
        raise


def main():
    # v4.2: sifre ortam degiskeninden gelmeli; yoksa acik bir hata ile hemen kapan
    if "PGPASSWORD" not in os.environ:
        raise SystemExit("[db-writer] HATA: PGPASSWORD ortam degiskeni tanimli degil. "
                         "Yeni bir CMD acin (setx sonrasi) ya da bu pencerede: set PGPASSWORD=...")

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "client.id": "db-writer-1",
        "enable.auto.commit": False,       # ayraci otomatik koyma, biz koyacagiz
        "auto.offset.reset": "earliest",   # arsiv: ayrac yoksa en bastan basla
    })

    def on_assign(c, partitions):
        print(f"[db-writer] ATANDI: {[p.partition for p in partitions]}")

    # --- v4: veritabani kesintisinde okumayi duraklat, ama "yasiyorum" demeye devam et ---
    def on_db_down():
        consumer.pause(consumer.assignment())
        print("[db-writer] Okuma DURAKLATILDI (pause); Kafka uyeligi korunuyor")

    def on_db_wait():
        # Duraklatilmis partition'lardan mesaj gelmemeli. Yine de bir tane sizarsa
        # ayraci o mesaja geri al: kayip olmasin, DB gelince yeniden okunur.
        msg = consumer.poll(0)
        if msg is not None and msg.error() is None:
            consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))

    def on_db_recover():
        consumer.resume(consumer.assignment())
        print("[db-writer] Okuma DEVAM EDIYOR (resume)")

    consumer.subscribe([KAFKA_TOPIC], on_assign=on_assign)
    db = Database(DB_DSN, on_down=on_db_down, on_wait=on_db_wait, on_recover=on_db_recover)

    # Skor tahtasini yayinlamaya basla: http://localhost:8001/metrics
    start_http_server(METRICS_PORT)

    # v4.1: db_up'i acilista olc (yoksa ilk yazima kadar 0 gorunur)
    db_ok = db.probe()
    print(f"[db-writer] Acilis kontrolu: veritabani {'AYAKTA' if db_ok else 'YOK (okuyunca tekrar denenecek)'}")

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
                commit_safely(consumer, msg)
                continue

            # 1) ONCE tablo (gerekirse bekleyip tekrar dener)
            if db.insert(reading) == 1:
                inserted += 1
                ROWS_INSERTED.inc()
            else:
                duplicates += 1
                ROWS_DUPLICATE.inc()

            # 2) SONRA ayrac
            commit_safely(consumer, msg)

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