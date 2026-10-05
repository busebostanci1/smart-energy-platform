"""
MQTT -> Kafka gateway (v3: kalici oturum + bozuk mesaj korumasi).

MQTT'de smartmeters/+/data adresine abone olur,
gelen her mesaji Kafka'daki meter-data topic'ine yazar.
Kafka mesaj anahtari: meter_id (ayni sayacin mesajlari ayni partition'a gitsin).

Kalici oturum: sabit client_id + clean_session=False + QoS 1.
Bozuk mesajlar atlanir ve sayilir; gateway'i dusurmez (poison message korumasi).
"""
import json

import paho.mqtt.client as mqtt
from confluent_kafka import Producer

MQTT_HOST = "localhost"
MQTT_PORT = 1883
MQTT_TOPIC = "smartmeters/+/data"   # MQTT'den OKUR
MQTT_QOS = 1
MQTT_CLIENT_ID = "meter-gateway"    # SABIT olmali: broker bizi bu isimle taniyor

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "meter-data"          # Kafka'ya YAZAR

producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})
forwarded = 0   # Kafka'ya aktarilan mesaj sayaci
skipped = 0     # bozuk oldugu icin atlanan mesaj sayaci


def on_delivery(err, msg):
    """Kafka, mesajin yazilip yazilmadigini bu fonksiyonla bildirir."""
    if err is not None:
        print(f"KAFKA HATA: {err}")


def on_connect(client, userdata, flags, reason_code, properties):
    """MQTT'ye baglaninca (ve her yeniden baglanista) calisir."""
    print(f"MQTT'ye baglandi ({reason_code}), session_present={flags.session_present}")
    client.subscribe(MQTT_TOPIC, qos=MQTT_QOS)


def on_message(client, userdata, msg):
    """MQTT'den her mesaj geldiginde calisir: kapi zili."""
    global forwarded, skipped

    # 1) Dogrula: mesaj JSON mu, icinde meter_id var mi?
    try:
        reading = json.loads(msg.payload)
        key = reading["meter_id"]
    except (ValueError, TypeError, KeyError) as err:
        skipped += 1
        print(f"ATLANDI: topic={msg.topic} payload={msg.payload[:80]!r} "
              f"hata={type(err).__name__}: {err}")
        return   # normal donus -> paho onay (PUBACK) gonderir -> broker mesaji siler

    # 2) Kafka'ya aktar
    producer.produce(
        KAFKA_TOPIC,
        key=key,
        value=msg.payload,                  # mesaji oldugu gibi aktar
        on_delivery=on_delivery,
    )
    producer.poll(0)                        # bekleyen teslim bildirimlerini isle
    forwarded += 1
    if forwarded % 10 == 0:
        print(f"{forwarded} mesaj Kafka'ya aktarildi")


def main():
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=MQTT_CLIENT_ID,
        clean_session=False,                # oturumumu silme: ben yokken biriktir
    )
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_HOST, MQTT_PORT)
    print("Gateway calisiyor. Durdurmak icin Ctrl+C")

    try:
        client.loop_forever()               # mesaj bekle, gelince on_message'i cagir
    except KeyboardInterrupt:
        print("Gateway durduruluyor...")
    finally:
        client.disconnect()
        producer.flush(10)                  # yolda kalan mesajlari Kafka'ya teslim et
        print(f"Toplam {forwarded} mesaj aktarildi, {skipped} bozuk mesaj atlandi.")


if __name__ == "__main__":
    main()