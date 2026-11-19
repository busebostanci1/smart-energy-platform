"""
Alarm servisi v5.2: Kafka'daki okumalari izler; voltaj sinir disina cikinca alarm
OLAYLARINI PostgreSQL'deki alarms tablosuna yazar:

    START     ariza basladi (ilk tehlikeli okuma)
    REMINDER  ariza hala suruyor (her REMIND_EVERY_S saniyede bir hatirlatma)
    END       ariza bitti (sayac normale dondu)

Boylece 1 saatlik bir ariza 1800 satir degil; 1 START + ~59 REMINDER + 1 END olur.
Zamanlar okumanin kendi timestamp'ine gore hesaplanir (servisin saatine gore degil).

Kitap ve ayrac: db_writer ile AYNI kitabi okur ama kendi ekibi ("alarm") ve
kendi ayraci vardir. Kural: ONCE olayi tabloya yaz, SONRA ayraci koy.

v4: Acik alarmlar bellekte tutulur AMA servis acilirken TABLODAN geri
yuklenir (tek dogruluk kaynagi = alarms tablosu). Her sayacin EN SON olayi
START ya da REMINDER ise o sayacin alarmi hala acik sayilir; END ise kapali.
Boylece servis ariza ortasinda kapanip acilsa bile ikinci bir START yazilmaz.

v5'te yeni: /metrics (port 8002). Skor tahtasi:
  - Counter: okunan, atlanan, yazilan olay (event etiketiyle: START/REMINDER/END)
  - Gauge: su an acik alarm sayisi (open_alarms sozlugunun boyutu)
db_up YOK: alarm servisi veritabanina sadece olay olunca dokunur, bu yuzden
"veritabani ayakta mi" bilgisi burada yaniltici olurdu.

v5.1: Veritabani sifresi kaynak kodda DEGIL; PGPASSWORD ortam degiskeninden gelir.

v5.2: Uzun veritabani kesintisinde (>5 dk) Kafka'dan atilmayi onler (db_writer v4 ile
ayni desen). DB kapaliyken: bolumler pause edilir, bekleme sirasinda her saniye
poll(0) cagrilir (Kafka'ya "yasiyorum" denir), DB gelince resume. Ayrac koyma
commit_safely ile yapilir: gruptan atilmissak coker degil, mesaj yeniden gelir
(at-least-once; olay yazma ON CONFLICT DO NOTHING ile idempotent).

Sinirlar (EN 50160): 230 V +/- %10 -> 207 V alti LOW_VOLTAGE, 253 V ustu HIGH_VOLTAGE.
"""
import json
import os
import time
from datetime import datetime

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from prometheus_client import Counter, Gauge, start_http_server

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "meter-data"
GROUP_ID = "alarm"
# connect_timeout=5: Windows'ta kapali veritabanina baglanti sonsuza kadar bekleyebiliyor
# Sifre YOK: libpq PGPASSWORD ortam degiskenini kendisi okur.
DB_DSN = ("host=localhost port=5432 dbname=smart_energy user=energy_app "
          "connect_timeout=5")

METRICS_PORT = 8002    # Prometheus bu porttan skor tahtasini okuyacak

VOLTAGE_LOW = 207.0    # bunun altinda: LOW_VOLTAGE
VOLTAGE_HIGH = 253.0   # bunun ustunde: HIGH_VOLTAGE
THRESHOLDS = {"LOW_VOLTAGE": VOLTAGE_LOW, "HIGH_VOLTAGE": VOLTAGE_HIGH}

REMIND_EVERY_S = 60    # ariza surerken kac saniyede bir hatirlatma yazilsin

RETRY_START_S = 1      # ilk bekleme
RETRY_MAX_S = 30       # bekleme en fazla bu kadar uzar

# Gruptan atildigimizi gosteren Kafka hatalari: commit bunlarla basarisiz olabilir.
LEFT_GROUP_ERRORS = (KafkaError.UNKNOWN_MEMBER_ID,
                     KafkaError.ILLEGAL_GENERATION,
                     KafkaError.REBALANCE_IN_PROGRESS)

INSERT_EVENT_SQL = """
    INSERT INTO alarms (meter_id, timestamp, alarm_type, value, threshold, event)
    VALUES (%(meter_id)s, %(timestamp)s, %(alarm_type)s, %(value)s, %(threshold)s, %(event)s)
    ON CONFLICT (meter_id, timestamp, alarm_type) DO NOTHING
"""

# Her sayacin en son olayi + o alarmin en son START zamani.
# Ayni anda iki olay varsa (tip degisimi) END olmayan tercih edilir.
LOAD_OPEN_ALARMS_SQL = """
    SELECT DISTINCT ON (a.meter_id)
           a.meter_id, a.alarm_type, a.event, a.timestamp,
           (SELECT max(s.timestamp) FROM alarms s
             WHERE s.meter_id = a.meter_id AND s.alarm_type = a.alarm_type
               AND s.event = 'START') AS started
    FROM alarms a
    ORDER BY a.meter_id, a.timestamp DESC, (a.event = 'END')
"""

# --- Skor tahtasi (metrikler) ---
# Counter: sadece artar. Gauge: inip cikar.
MESSAGES_READ = Counter("alarm_messages_read_total",
                        "Kafka'dan okunan toplam mesaj")
MESSAGES_SKIPPED = Counter("alarm_messages_skipped_total",
                           "Bozuk oldugu icin atlanan mesaj")
# Etiketli counter: ayni sayac, event etiketine gore bolunur (START / REMINDER / END)
ALARM_EVENTS = Counter("alarm_events_total",
                       "Tabloya yazilan alarm olaylari", ["event"])
OPEN_ALARMS = Gauge("alarm_open_alarms",
                    "Su an acik alarm sayisi (alarmi suren sayac sayisi)")

# Etiketli satirlar ilk olay gelene kadar /metrics'te gorunmez. 0 ile onceden olustur.
for _event in ("START", "REMINDER", "END"):
    ALARM_EVENTS.labels(event=_event)


def parse(value):
    """Kafka mesajindan alarm icin gereken alanlari alir. Bozuksa ValueError/TypeError/KeyError."""
    reading = json.loads(value)
    return {
        "meter_id": reading["meter_id"],
        "timestamp": reading["timestamp"],
        "time": datetime.fromisoformat(reading["timestamp"]),
        "voltage": float(reading["voltage"]),
    }


def check_voltage(reading):
    """Tehlike varsa alarm tipini ('LOW_VOLTAGE'/'HIGH_VOLTAGE'), yoksa None dondurur."""
    v = reading["voltage"]
    if v < VOLTAGE_LOW:
        return "LOW_VOLTAGE"
    if v > VOLTAGE_HIGH:
        return "HIGH_VOLTAGE"
    return None


def decide_event(reading, open_alarm):
    """Bu okuma icin yazilacak olayi belirler. (olay, alarm_tipi) ya da None.

    open_alarm: bu sayacin acik alarmi {"type", "started", "last_notice"} ya da None.
    """
    danger = check_voltage(reading)
    if danger:
        if open_alarm is None or open_alarm["type"] != danger:
            return ("START", danger)                      # yeni ariza
        elapsed = (reading["time"] - open_alarm["last_notice"]).total_seconds()
        if elapsed >= REMIND_EVERY_S:
            return ("REMINDER", danger)                   # hala suruyor
        return None                                       # zaten biliniyor, sessiz kal
    if open_alarm is not None:
        return ("END", open_alarm["type"])                # normale dondu
    return None                                           # normal ve alarm yok


class Database:
    """Veritabani baglantisi. Baglanti koparsa bekleyip tekrar baglanir.

    Uc geri cagirma (hepsi istege bagli), Kafka tarafini canli tutmak icindir:
      on_down()    kesinti BASLARKEN bir kez
      on_wait()    bekleme sirasinda yaklasik her saniye
      on_recover() veritabani geri gelip islem basarili olunca bir kez
    """

    def __init__(self, dsn):
        self.dsn = dsn
        self.conn = None
        self.on_down = None
        self.on_wait = None
        self.on_recover = None

    def insert_event(self, event):
        """Olayi yazar; 1 (yeni) ya da 0 (zaten vardi) dondurur."""
        def action(conn):
            cur = conn.execute(INSERT_EVENT_SQL, event)
            conn.commit()
            return cur.rowcount
        return self._with_retry(action)

    def load_open_alarms(self):
        """Tablodan acik alarmlari okur: {"METER-005": {"type", "started", "last_notice"}}."""
        def action(conn):
            rows = conn.execute(LOAD_OPEN_ALARMS_SQL).fetchall()
            conn.commit()
            return rows
        open_alarms = {}
        for meter_id, alarm_type, event, ts, started in self._with_retry(action):
            if event in ("START", "REMINDER"):
                open_alarms[meter_id] = {"type": alarm_type,
                                         "started": started or ts,
                                         "last_notice": ts}
        return open_alarms

    def _with_retry(self, action):
        """action(conn) calistirir. Veritabani kapaliysa bekleyip tekrar dener; asla vazgecmez."""
        delay = RETRY_START_S
        had_error = False
        while True:
            try:
                if self.conn is None:
                    self.conn = psycopg.connect(self.dsn)
                    if had_error:
                        print("[alarm] VERITABANI GERI GELDI, devam ediliyor")
                result = action(self.conn)
                if had_error and self.on_recover:
                    self.on_recover()
                return result
            except psycopg.OperationalError as e:
                if not had_error and self.on_down:
                    self.on_down()                 # kesintinin ILK turunda bir kez
                had_error = True
                first_line = str(e).strip().splitlines()[0] if str(e).strip() else type(e).__name__
                print(f"[alarm] VERITABANI YOK ({first_line}). {delay} sn sonra tekrar denenecek")
                self.close()
                self._wait(delay)
                delay = min(delay * 2, RETRY_MAX_S)

    def _wait(self, seconds):
        """Uyku yerine: en fazla 1 sn'lik dilimlerle bekler, her dilimde on_wait() cagirir."""
        end = time.monotonic() + seconds
        while True:
            if self.on_wait:
                self.on_wait()
            remaining = end - time.monotonic()
            if remaining <= 0:
                return
            time.sleep(min(1.0, remaining))

    def close(self):
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:
                pass
            self.conn = None


def commit_safely(consumer, msg):
    """Ayraci koyar. Gruptan atilmissak (uzun beklemeden sonra) COKMEZ: uyarir ve gecer.

    Ayrac konmadiysa mesaj grup yeniden katilinca tekrar gelir. Zararsiz: olay
    tabloya zaten yazildi ve yazma ON CONFLICT DO NOTHING ile idempotent.
    """
    try:
        consumer.commit(message=msg, asynchronous=False)
    except KafkaException as e:
        err = e.args[0]
        if err.code() in LEFT_GROUP_ERRORS:
            print(f"[alarm] UYARI: ayrac konamadi ({err.name()}); mesaj yeniden gelecek "
                  f"P{msg.partition()} offset={msg.offset()}")
        else:
            raise


def main():
    # v5.1: sifre ortam degiskeninden gelmeli; yoksa acik bir hata ile hemen kapan
    if "PGPASSWORD" not in os.environ:
        raise SystemExit("[alarm] HATA: PGPASSWORD ortam degiskeni tanimli degil. "
                         "Yeni bir CMD acin (setx sonrasi) ya da bu pencerede: set PGPASSWORD=...")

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

    # v5.2: DB kapaliyken Kafka'ya "yasiyorum" demeye devam et (max.poll.interval.ms: 5 dk)
    def on_db_down():
        print("[alarm] VERITABANI KESINTISI: bolumler duraklatildi (pause), poll surecek")
        consumer.pause(consumer.assignment())

    def on_db_wait():
        m = consumer.poll(0)          # mesaj getirmez (pause); sadece "yasiyorum" der
        if m is not None and not m.error():
            # Pause'a ragmen sizan mesaj olursa isleme: ayni noktaya geri sar
            consumer.seek(TopicPartition(m.topic(), m.partition(), m.offset()))

    def on_db_recover():
        print("[alarm] bolumler devam ettiriliyor (resume)")
        consumer.resume(consumer.assignment())

    db.on_down = on_db_down
    db.on_wait = on_db_wait
    db.on_recover = on_db_recover

    # Skor tahtasini ONCE yayinla: veritabani kapaliyken servis beklese bile
    # http://localhost:8002/metrics sayfasi acik olsun.
    start_http_server(METRICS_PORT)

    # Acik alarmlar bellekte tutulur ama ACILISTA TABLODAN geri yuklenir.
    # {"METER-004": {"type", "started", "last_notice"}}
    open_alarms = db.load_open_alarms()
    OPEN_ALARMS.set(len(open_alarms))   # acilista gauge'u tablodaki gercege esitle
    if open_alarms:
        for m, a in sorted(open_alarms.items()):
            print(f"[alarm] TABLODAN GERI YUKLENDI: {m} {a['type']} acik "
                  f"(START {a['started'].isoformat(timespec='seconds')})")
    else:
        print("[alarm] Tabloda acik alarm yok.")

    read = events = skipped = 0
    start = time.monotonic()
    print(f"[alarm] group={GROUP_ID} basladi. PID={os.getpid()}. "
          f"Sinirlar: {VOLTAGE_LOW}-{VOLTAGE_HIGH} V, hatirlatma {REMIND_EVERY_S} sn. "
          f"Metrikler: http://localhost:{METRICS_PORT}/metrics. Durdurmak icin Ctrl+C")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[alarm] KAFKA HATA: {msg.error()}")
                continue

            read += 1
            MESSAGES_READ.inc()

            # 1) Sayfayi oku. Okunamiyorsa (bozuk mesaj) atla ve ayraci gec.
            try:
                reading = parse(msg.value())
            except (ValueError, TypeError, KeyError) as e:
                skipped += 1
                MESSAGES_SKIPPED.inc()
                print(f"[alarm] ATLANDI P{msg.partition()} offset={msg.offset()}: {e!r}")
                commit_safely(consumer, msg)
                continue

            # 2) Bu okuma bir olay mi? (START / REMINDER / END / hicbiri)
            meter_id = reading["meter_id"]
            decision = decide_event(reading, open_alarms.get(meter_id))
            if decision:
                event_name, alarm_type = decision
                event = {
                    "meter_id": meter_id,
                    "timestamp": reading["timestamp"],
                    "alarm_type": alarm_type,
                    "value": reading["voltage"],
                    "threshold": THRESHOLDS[alarm_type],
                    "event": event_name,
                }
                # ONCE tabloya yaz
                db.insert_event(event)
                events += 1
                ALARM_EVENTS.labels(event=event_name).inc()

                # Yazildiktan sonra bellekteki durumu guncelle
                if event_name == "START":
                    open_alarms[meter_id] = {"type": alarm_type, "started": reading["time"],
                                             "last_notice": reading["time"]}
                    OPEN_ALARMS.set(len(open_alarms))   # sozluk buyudu
                    print(f"[ALARM] START    {meter_id} {alarm_type}: {reading['voltage']} V  ({reading['timestamp']})")
                elif event_name == "REMINDER":
                    open_alarms[meter_id]["last_notice"] = reading["time"]   # boyut degismedi
                    minutes = (reading["time"] - open_alarms[meter_id]["started"]).total_seconds() / 60
                    print(f"[ALARM] REMINDER {meter_id} {alarm_type}: {minutes:.1f} dk'dir suruyor, "
                          f"su an {reading['voltage']} V")
                else:  # END
                    seconds = (reading["time"] - open_alarms[meter_id]["started"]).total_seconds()
                    del open_alarms[meter_id]
                    OPEN_ALARMS.set(len(open_alarms))   # sozluk kuculdu
                    print(f"[ALARM] END      {meter_id} {alarm_type}: normale dondu ({reading['voltage']} V), "
                          f"ariza {seconds:.0f} sn surdu")

            # 3) SONRA ayraci koy
            commit_safely(consumer, msg)

            if read % 100 == 0:
                print(f"[alarm] kontrol edilen={read} olay={events} acik_alarm={len(open_alarms)} "
                      f"atlanan={skipped}")
    except KeyboardInterrupt:
        pass
    finally:
        elapsed = time.monotonic() - start
        consumer.close()
        db.close()
        print(f"[alarm] kapandi. Kontrol edilen {read}, olay {events}, acik alarm {len(open_alarms)}, "
              f"atlanan {skipped}. Sure {elapsed:.1f} sn")


if __name__ == "__main__":
    main()
