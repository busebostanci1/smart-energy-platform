"""
Kafka LAG exporter (v2): Prometheus'a yayinlar.

Her POLL_EVERY_S saniyede bir, her consumer grubu icin meter-data topic'inin her
partition'inda
    LAG = LOG-END-OFFSET (kitabin son sayfasi) - CURRENT-OFFSET (grubun ayraci)
hesaplar ve /metrics (port 8003) uzerinden gauge olarak yayinlar:
    kafka_consumer_lag{group="db-writer", partition="0"} 1715
Gruplarin ayracina DOKUNMAZ: gruba katilmaz, sadece bakar.

Neden ayri servis? db_writer olunce kendi LAG'ini yayinlayamaz; tam LAG'e en cok
ihtiyac duydugumuz anda sessiz kalirdi.

Bilinen sinir: Kafka'ya ulasilamazsa gauge son bilinen degerde kalir (bayat).
"""
import time

from confluent_kafka import Consumer, TopicPartition
from prometheus_client import Gauge, start_http_server

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "meter-data"
GROUPS = ["db-writer", "alarm"]

METRICS_PORT = 8003     # Prometheus bu porttan skor tahtasini okuyacak
POLL_EVERY_S = 15       # Prometheus'un scrape araligi ile ayni

# Gauge: LAG yetisince duser. Etiketler: her grubun her partition'i ayri seri.
LAG = Gauge("kafka_consumer_lag",
            "Grubun okumadigi mesaj sayisi (kitabin sonu - ayrac)",
            ["group", "partition"])


def lag_of_group(group):
    """Grubun her partition'i icin (partition, ayrac, kitabin sonu, lag) listesi dondurur."""
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": group,               # bu grubun ayracini okumak icin
        "enable.auto.commit": False,     # ayraca DOKUNMAYIZ, sadece bakariz
    })
    try:
        meta = consumer.list_topics(KAFKA_TOPIC, timeout=10)
        partitions = sorted(meta.topics[KAFKA_TOPIC].partitions.keys())
        wanted = [TopicPartition(KAFKA_TOPIC, p) for p in partitions]
        committed = consumer.committed(wanted, timeout=10)   # grubun ayraclari
        rows = []
        for tp in committed:
            low, high = consumer.get_watermark_offsets(
                TopicPartition(KAFKA_TOPIC, tp.partition), timeout=10)   # kitabin basi, sonu
            current = tp.offset if tp.offset >= 0 else low   # ayrac yoksa kitabin basindan say
            rows.append((tp.partition, current, high, high - current))
        return rows
    finally:
        consumer.close()


def main():
    start_http_server(METRICS_PORT)
    print(f"[lag] basladi. Gruplar: {GROUPS}. Metrikler: http://localhost:{METRICS_PORT}/metrics. "
          f"Durdurmak icin Ctrl+C")
    try:
        while True:
            for group in GROUPS:
                try:
                    for partition, current, high, lag in lag_of_group(group):
                        LAG.labels(group=group, partition=str(partition)).set(lag)
                except Exception as e:
                    print(f"[lag] {group} OLCULEMEDI: {e!r}")
            time.sleep(POLL_EVERY_S)
    except KeyboardInterrupt:
        print("[lag] kapandi.")


if __name__ == "__main__":
    main()