"""
Birden fazla sayaci ayni anda calistiran ana program.

Simdilik okumalari ekrana yazdirir. PHASE 2'de ekran yerine MQTT'ye gonderecek.
"""
import json
import time

from meter import SmartMeter

METER_COUNT = 10   # kac sayac simule edilecek
INTERVAL_S = 2     # her sayac kac saniyede bir okuma gonderir


def main():
    meters = [SmartMeter(f"METER-{i:03d}") for i in range(1, METER_COUNT + 1)]
    print(f"{len(meters)} sayac baslatildi, {INTERVAL_S} sn aralikla okuma. Durdurmak icin Ctrl+C")

    try:
        while True:
            for meter in meters:
                reading = meter.read(interval_s=INTERVAL_S)
                print(json.dumps(reading))
            time.sleep(INTERVAL_S)
    except KeyboardInterrupt:
        print("Simulator durduruldu.")


if __name__ == "__main__":
    main()