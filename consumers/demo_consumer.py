"""
Ogrenme amacli Kafka consumer'i (PHASE 4 deneyleri icin).

Kullanim:
    python consumers\\demo_consumer.py <group_id> <isim>
Ornek:
    python consumers\\demo_consumer.py test-group C1
"""
import os
import sys

from confluent_kafka import Consumer

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "meter-data"


def main():
    group_id = sys.argv[1] if len(sys.argv) > 1 else "test-group"
    name = sys.argv[2] if len(sys.argv) > 2 else "C1"

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": group_id,                 # okuma kulubunun adi
        "client.id": name,                    # Kafka araclarinda gorunecek isim (C1, C2...)
        "auto.offset.reset": "latest",        # ayraci yoksa: sadece yeni gelenler
    })

    def on_assign(c, partitions):
        """Kafka bu consumer'a partition verdiginde cagrilir."""
        parts = [p.partition for p in partitions]
        print(f"[{name}] ATANDI: {parts if parts else 'hicbir partition yok'}")

    def on_revoke(c, partitions):
        """Kafka partition'lari geri aldiginda (rebalance) cagrilir."""
        print(f"[{name}] GERI ALINDI: {[p.partition for p in partitions]}")

    consumer.subscribe([KAFKA_TOPIC], on_assign=on_assign, on_revoke=on_revoke)
    print(f"[{name}] group={group_id} dinleniyor. PID={os.getpid()}. Durdurmak icin Ctrl+C")

    count = 0
    try:
        while True:
            msg = consumer.poll(1.0)          # en fazla 1 sn bekle: yeni mesaj var mi?
            if msg is None:
                continue                      # bu saniye mesaj gelmedi
            if msg.error():
                print(f"[{name}] HATA: {msg.error()}")
                continue
            count += 1
            key = msg.key().decode() if msg.key() else None
            print(f"[{name}] P{msg.partition()} offset={msg.offset()} key={key}")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()                      # group'tan duzgunce ayril
        print(f"[{name}] kapandi. Toplam {count} mesaj okundu.")


if __name__ == "__main__":
    main()