"""
Birden fazla sayaci ayni anda calistiran ana program.

Okumalari MQTT broker'a yayinlar: smartmeters/<meter_id>/data
"""
import json
import time

import paho.mqtt.client as mqtt

from meter import SmartMeter

METER_COUNT = 10        # kac sayac simule edilecek
INTERVAL_S = 2          # her sayac kac saniyede bir okuma gonderir
MQTT_HOST = "localhost" # broker adresi
MQTT_PORT = 1883        # MQTT varsayilan portu
MQTT_QOS = 1            # en az bir kez teslim


def main():
    meters = [SmartMeter(f"METER-{i:03d}") for i in range(1, METER_COUNT + 1)]

    # 1) Broker'a baglan
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="meter-simulator")
    client.connect(MQTT_HOST, MQTT_PORT)
    client.loop_start()   # ag trafigini arka planda yoneten yardimci thread

    print(f"{len(meters)} sayac baslatildi, {MQTT_HOST}:{MQTT_PORT} adresine yayin. Durdurmak icin Ctrl+C")

    # 2) Dongude yayinla
    total = 0
    try:
        while True:
            for meter in meters:
                reading = meter.read(interval_s=INTERVAL_S)
                topic = f"smartmeters/{meter.meter_id}/data"
                client.publish(topic, json.dumps(reading), qos=MQTT_QOS)
            total += len(meters)
            print(f"{total} okuma yayinlandi")
            time.sleep(INTERVAL_S)
    except KeyboardInterrupt:
        print(f"Simulator durduruldu. Toplam {total} okuma yayinlandi.")
    finally:
        # 3) Temizce kapat
        client.disconnect()
        client.loop_stop()


if __name__ == "__main__":
    main()