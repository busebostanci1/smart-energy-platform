"""
Alarm servisi v2: Kafka'daki okumalari izler, voltaj sinir disindaysa alarmi
PostgreSQL'deki alarms tablosuna yazar (ve ekrana basar).

Kitap ve ayrac: db_writer ile AYNI kitabi okur ama kendi ekibi ("alarm") ve
kendi ayraci vardir. Biri yavaslasa digeri etkilenmez.

Kural (db_writer ile ayni): ONCE alarmi tabloya yaz, SONRA ayraci koy.
Tersi olursa: ayrac ilerler, alarm yazilamadan cokeriz -> alarm sessizce kaybolur.
Ayni alarm tekrar gelirse ON CONFLICT (meter_id, timestamp, alarm_type) onu atlar.

Sinirlar (EN 50160): 230 V +/- %10 -> 207 V alti LOW_VOLTAGE, 253 V ustu HIGH_VOLTAGE.
"""
import json
import os
import time

import psycopg
from confluent_kafka import Consumer

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "meter-data"
GROUP_ID = "alarm"
# connect_timeout=5: Windows'ta kapali veritabanina baglanti sonsuza kadar bekleyebiliyor
DB_DSN = ("host=localhost port=5432 dbname=smart_energy user=energy_app password=smartenergy "
          "connect_timeout=5")

VOLTAGE_LOW = 207.0    # bunun altinda: LOW_VOLTAGE
VOLTAGE_HIGH = 253.0   # bunun ustunde: HIGH_VOLTAGE

RETRY_START_S = 1      # ilk bekleme
RETRY_MAX_S = 30       # bekleme en fazla bu kadar uzar

INSERT_ALARM_SQL = """
    INSERT INTO alarms (meter_id, timestamp, alarm_type, value, threshold)
    VALUES (%(meter_id)s, %(timestamp)s, %(alarm_type)s, %(value)s, %(threshold)s)
    ON CONFLICT (meter_id, timestamp, alarm_type) DO NOTHING
"""


def parse(value):
    """Kafka mesajindan alarm icin gereken alanlari alir. Bozuksa ValueError/TypeError/KeyError."""
    reading = json.loads(value)
    return {
        "meter_id": reading["meter_id"],
        "timestamp": reading["timestamp"],
        "voltage": float(reading["voltage"]),
    }


def check_voltage(reading):
    """Alarm varsa (alarm_tipi, deger, esik) dondurur, yoksa None."""
    v = reading["voltage"]
    if v < VOLTAGE_LOW:
        return ("LOW_VOLTAGE", v, VOLTAGE_LOW)
    if v > VOLTAGE_HIGH:
        return ("HIGH_VOLTAGE", v, VOLTAGE_HIGH)
    return None


class Database:
    """Veritabani baglantisi. Baglanti koparsa bekleyip tekrar baglanir (db_writer v2 ile ayni fikir)."""

    def __init__(self, dsn):
        self.dsn = dsn
        self.conn = None

    def insert_alarm(self, alarm):
        """Alarmi yazar; 1 (yeni) ya da 0 (zaten vardi) dondurur.
        Veritabani kapaliysa yazabilene kadar bekler; asla vazgecmez."""
        delay = RETRY_START_S
        had_error = False
        while True:
            try:
                if self.conn is None:
                    self.conn = psycopg.connect(self.dsn)
                    if had_error:
                        print("[alarm] VERITABANI GERI GELDI, devam ediliyor")
                cur = self.conn.execute(INSERT_ALARM_SQL, alarm)
                self.conn.commit()
                return cur.rowcount
            except psycopg.OperationalError as e:
                had_error = True
                first_line = str(e).strip().splitlines()[0] if str(e).strip() else type(e).__name__
                print(f"[alarm] VERITABANI YOK ({first_line}). {delay} sn sonra tekrar denenecek")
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
        "client.id": "alarm-1",
        "enable.auto.commit": False,      # ayraci biz koyacagiz
        "auto.offset.reset": "latest",    # ilk acilista: sadece bundan sonraki sayfalar
    })

    def on_assign(c, partitions):
        print(f"[alarm] ATANDI: {[p.partition for p in partitions]}")

    consumer.subscribe([KAFKA_TOPIC], on_assign=on_assign)
    db = Database(DB_DSN)

    read = alarms_new = alarms_dup = skipped = 0
    start = time.monotonic()
    print(f"[alarm] group={GROUP_ID} basladi. PID={os.getpid()}. "
          f"Sinirlar: {VOLTAGE_LOW}-{VOLTAGE_HIGH} V. Durdurmak icin Ctrl+C")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[alarm] KAFKA HATA: {msg.error()}")
                continue

            read += 1

            # 1) Sayfayi oku. Okunamiyorsa (bozuk mesaj) atla ve ayraci gec.
            try:
                reading = parse(msg.value())
            except (ValueError, TypeError, KeyError) as e:
                skipped += 1
                print(f"[alarm] ATLANDI P{msg.partition()} offset={msg.offset()}: {e!r}")
                consumer.commit(message=msg, asynchronous=False)
                continue

            # 2) Voltaji kontrol et. Tehlikeliyse ONCE tabloya yaz.
            result = check_voltage(reading)
            if result:
                alarm_type, value, threshold = result
                alarm = {
                    "meter_id": reading["meter_id"],
                    "timestamp": reading["timestamp"],
                    "alarm_type": alarm_type,
                    "value": value,
                    "threshold": threshold,
                }
                if db.insert_alarm(alarm) == 1:
                    alarms_new += 1
                    print(f"[ALARM] {alarm['meter_id']} {alarm['timestamp']} "
                          f"{alarm_type}: {value} V (sinir {threshold} V) -> tabloya yazildi")
                else:
                    alarms_dup += 1
                    print(f"[alarm] KOPYA: {alarm['meter_id']} {alarm['timestamp']} {alarm_type} zaten tabloda")

            # 3) SONRA ayraci koy (normal sayfada da: "buraya kadar kontrol ettim")
            consumer.commit(message=msg, asynchronous=False)

            if read % 100 == 0:
                print(f"[alarm] kontrol edilen={read} yeni_alarm={alarms_new} "
                      f"kopya={alarms_dup} atlanan={skipped}")
    except KeyboardInterrupt:
        pass
    finally:
        elapsed = time.monotonic() - start
        consumer.close()
        db.close()
        print(f"[alarm] kapandi. Kontrol edilen {read}, yeni alarm {alarms_new}, "
              f"kopya {alarms_dup}, atlanan {skipped}. Sure {elapsed:.1f} sn")


if __name__ == "__main__":
    main()