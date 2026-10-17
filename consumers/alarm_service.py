"""
Alarm servisi v1: Kafka'daki okumalari izler, voltaj sinir disindaysa EKRANA alarm yazar.
(v2'de alarmlari PostgreSQL'e yazacagiz.)

Kitap ve ayrac: db_writer ile AYNI kitabi okur ama kendi ekibi ("alarm") ve
kendi ayraci vardir. Biri yavaslasa digeri etkilenmez.

Sinirlar (EN 50160): 230 V +/- %10 -> 207 V alti LOW_VOLTAGE, 253 V ustu HIGH_VOLTAGE.
"""
import json
import os
import time

from confluent_kafka import Consumer

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "meter-data"
GROUP_ID = "alarm"

VOLTAGE_LOW = 207.0    # bunun altinda: LOW_VOLTAGE
VOLTAGE_HIGH = 253.0   # bunun ustunde: HIGH_VOLTAGE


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

    read = alarms = skipped = 0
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

            # 2) Voltaji kontrol et. Tehlikeliyse alarm ver (v1: sadece ekrana).
            result = check_voltage(reading)
            if result:
                alarm_type, value, threshold = result
                alarms += 1
                print(f"[ALARM] {reading['meter_id']} {reading['timestamp']} "
                      f"{alarm_type}: {value} V (sinir {threshold} V)")

            # 3) Ayraci koy (normal sayfada da: "buraya kadar kontrol ettim")
            consumer.commit(message=msg, asynchronous=False)

            if read % 100 == 0:
                print(f"[alarm] kontrol edilen={read} alarm={alarms} atlanan={skipped}")
    except KeyboardInterrupt:
        pass
    finally:
        elapsed = time.monotonic() - start
        consumer.close()
        print(f"[alarm] kapandi. Kontrol edilen {read}, alarm {alarms}, atlanan {skipped}. "
              f"Sure {elapsed:.1f} sn")


if __name__ == "__main__":
    main()