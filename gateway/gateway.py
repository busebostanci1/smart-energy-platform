"""
MQTT -> Kafka gateway (v5: Prometheus metrikleri).

MQTT'de smartmeters/+/data adresine abone olur,
gelen her mesaji Kafka'daki meter-data topic'ine yazar.
Kafka mesaj anahtari: meter_id (ayni sayacin mesajlari ayni partition'a gitsin).

Kalici oturum: sabit client_id + clean_session=False + QoS 1.
Bozuk mesajlar atlanir ve sayilir (poison message korumasi).
Manuel onay: MQTT'ye onay (PUBACK) ancak Kafka "yazdim" dedikten SONRA gonderilir.

v5'te yeni: /metrics (port 8000). 3 counter: alinan, Kafka'ya yazilan, atlanan.
"yazilan" sayaci ESKI HATAYI tekrarlamaz: produce cagrisinda degil, Kafka
"yazdim" dediginde (on_delivery, basariliysa) artar.
"""
import json

import paho.mqtt.client as mqtt
from confluent_kafka import Producer
from prometheus_client import Counter, start_http_server

MQTT_HOST = "localhost"
MQTT_PORT = 1883
MQTT_TOPIC = "smartmeters/+/data"   # MQTT'den OKUR
MQTT_QOS = 1
MQTT_CLIENT_ID = "meter-gateway"    # SABIT olmali: broker bizi bu isimle taniyor

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "meter-data"          # Kafka'ya YAZAR

METRICS_PORT = 8000                 # Prometheus bu porttan skor tahtasini okuyacak

producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "message.timeout.ms": 0,        # Kafka kapaliysa vazgecme, gelene kadar dene
})
received = 0    # MQTT'den alinan
delivered = 0   # Kafka'ya yazilan ve MQTT'ye onaylanan
skipped = 0     # bozuk oldugu icin atlanan

# --- Skor tahtasi (metrikler): hepsi counter, sadece artar ---
RECEIVED = Counter("gateway_messages_received_total",
                   "MQTT'den alinan toplam mesaj")
DELIVERED = Counter("gateway_messages_delivered_total",
                    "Kafka'ya yazilan ve MQTT'ye onaylanan mesaj")
SKIPPED = Counter("gateway_messages_skipped_total",
                  "Bozuk oldugu icin atlanan mesaj")


def on_connect(client, userdata, flags, reason_code, properties):
    """MQTT'ye baglaninca (ve her yeniden baglanista) calisir."""
    print(f"MQTT'ye baglandi ({reason_code}), session_present={flags.session_present}")
    client.subscribe(MQTT_TOPIC, qos=MQTT_QOS)


def on_message(client, userdata, msg):
    """MQTT'den her mesaj geldiginde calisir: kapi zili."""
    global received, skipped
    received += 1
    RECEIVED.inc()

    # 1) Dogrula
    try:
        reading = json.loads(msg.payload)
        key = reading["meter_id"]
    except (ValueError, TypeError, KeyError) as err:
        skipped += 1
        SKIPPED.inc()
        print(f"ATLANDI: topic={msg.topic} payload={msg.payload[:80]!r} "
              f"hata={type(err).__name__}: {err}")
        client.ack(msg.mid, msg.qos)        # bozuk mesaj: HEMEN imzala, yoksa sonsuz dongu
        return

    # 2) Kafka'nin makbuzu gelince ne yapilacagi
    def on_delivery(err, kafka_msg):
        global delivered
        if err is not None:
            print(f"KAFKA HATA: {err}")     # imzalamiyoruz: kurye mesaji saklamaya devam eder
            return
        client.ack(msg.mid, msg.qos)        # Kafka yazdi -> SIMDI fisi imzala
        delivered += 1
        DELIVERED.inc()                     # yalnizca Kafka gercekten yazdiktan sonra
        if delivered % 10 == 0:
            print(f"{delivered} mesaj Kafka'ya yazildi ve onaylandi")

    # 3) Kafka'ya gonder (imza, makbuz gelince on_delivery'de atilacak)
    producer.produce(KAFKA_TOPIC, key=key, value=msg.payload, on_delivery=on_delivery)


def main():
    # Skor tahtasini yayinlamaya basla: http://localhost:8000/metrics
    start_http_server(METRICS_PORT)

    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=MQTT_CLIENT_ID,
        clean_session=False,                # oturumumu silme: ben yokken biriktir
        manual_ack=True,                    # fisi kendiliginden imzalama, ben diyecegim
    )
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_HOST, MQTT_PORT)
    client.loop_start()                     # MQTT trafigi arka planda
    print(f"Gateway calisiyor (manuel onay). Metrikler: http://localhost:{METRICS_PORT}/metrics. "
          f"Durdurmak icin Ctrl+C")

    try:
        while True:
            producer.poll(0.5)              # Kafka makbuzlarini isle (on_delivery burada calisir)
    except KeyboardInterrupt:
        print("Gateway durduruluyor...")
    finally:
        remaining = producer.flush(10)      # once yoldakileri teslim et (imzalar da atilsin)
        client.disconnect()
        client.loop_stop()
        print(f"Alinan {received}, Kafka'ya yazilan {delivered}, atlanan {skipped}, "
              f"Kafka'ya ulasamayan {remaining} (bunlar imzalanmadi, MQTT'de bekliyor)")


if __name__ == "__main__":
    main()