"""
Birden fazla sayaci ayni anda calistiran ana program.

Okumalari MQTT broker'a yayinlar: smartmeters/<meter_id>/data

Sayaclarin endeksleri meter_state.json dosyasina kaydedilir (her 30 sn'de ve
kapanirken). Simulator yeniden acilinca sayaclar KALDIKLARI YERDEN devam eder;
gercek sayaclar gibi endeksleri rastgele bir sayiya ziplamaz.

Kontrollu ariza (istege bagli):
    python simulator\\simulator.py --fault METER-004 low 20 30
    -> METER-004'te dusuk voltaj; 20 sn sonra baslar, 30 sn surer.
    Tipler: low (~195 V), high (~265 V). --fault yazilmazsa ariza yok.
"""
import argparse
import json
import os
import time

import paho.mqtt.client as mqtt

from meter import SmartMeter

METER_COUNT = 10        # kac sayac simule edilecek
INTERVAL_S = 2          # her sayac kac saniyede bir okuma gonderir
MQTT_HOST = "localhost" # broker adresi
MQTT_PORT = 1883        # MQTT varsayilan portu
MQTT_QOS = 1            # en az bir kez teslim

STATE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "meter_state.json")
SAVE_EVERY_S = 30       # ara kayit (checkpoint) sikligi


def load_state():
    """Kayitli endeksleri okur: {"METER-001": 12345.678, ...}. Dosya yoksa bos dondurur."""
    try:
        with open(STATE_FILE, encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return {}
    except (ValueError, OSError) as e:
        print(f"UYARI: durum dosyasi okunamadi ({e!r}). Sayaclar yeni endeksle baslayacak.")
        return {}


def save_state(meters):
    """Endeksleri once gecici dosyaya yazar, sonra tek hamlede yerine koyar.
    Boylece yazma sirasinda cokersek yarim yazilmis bir dosya kalmaz."""
    state = {m.meter_id: m.energy_kwh for m in meters}
    tmp_file = STATE_FILE + ".tmp"
    with open(tmp_file, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2)
    os.replace(tmp_file, STATE_FILE)


def parse_args():
    parser = argparse.ArgumentParser(description="Akilli sayac simulatoru")
    parser.add_argument("--fault", nargs=4,
                        metavar=("METER_ID", "TIP", "BASLA_SN", "SURE_SN"),
                        help="Kontrollu ariza, ornek: --fault METER-004 low 20 30")
    return parser.parse_args()


def main():
    args = parse_args()

    state = load_state()
    meters = [SmartMeter(f"METER-{i:03d}", state.get(f"METER-{i:03d}"))
              for i in range(1, METER_COUNT + 1)]
    restored = sum(1 for m in meters if m.meter_id in state)
    print(f"{restored}/{len(meters)} sayac kayitli endeksinden devam ediyor.")

    # Kontrollu ariza istendiyse ilgili sayaca kur
    if args.fault:
        meter_id, kind, start_s, duration_s = args.fault
        target = next((m for m in meters if m.meter_id == meter_id), None)
        if target is None:
            raise SystemExit(f"HATA: {meter_id} adinda sayac yok (METER-001 ... METER-{METER_COUNT:03d})")
        try:
            target.set_fault(kind, float(start_s), float(duration_s))
        except ValueError as e:
            raise SystemExit(f"HATA: --fault anlasilamadi ({e}). Ornek: --fault METER-004 low 20 30")
        print(f"ARIZA PLANI: {meter_id} '{kind}' voltaj, {start_s} sn sonra baslayacak, {duration_s} sn surecek.")

    # 1) Broker'a baglan
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="meter-simulator")
    client.connect(MQTT_HOST, MQTT_PORT)
    client.loop_start()   # ag trafigini arka planda yoneten yardimci thread

    print(f"{len(meters)} sayac baslatildi, {MQTT_HOST}:{MQTT_PORT} adresine yayin. Durdurmak icin Ctrl+C")

    # 2) Dongude yayinla
    total = 0
    last_save = time.monotonic()
    try:
        while True:
            for meter in meters:
                reading = meter.read(interval_s=INTERVAL_S)
                if meter.active_fault():
                    print(f"  ARIZA AKTIF: {meter.meter_id} voltaj={reading['voltage']} V")
                topic = f"smartmeters/{meter.meter_id}/data"
                client.publish(topic, json.dumps(reading), qos=MQTT_QOS)
            total += len(meters)
            print(f"{total} okuma yayinlandi")

            # Ara kayit: 30 sn'de bir endeksleri diske yaz
            if time.monotonic() - last_save >= SAVE_EVERY_S:
                save_state(meters)
                last_save = time.monotonic()

            time.sleep(INTERVAL_S)
    except KeyboardInterrupt:
        print(f"Simulator durduruldu. Toplam {total} okuma yayinlandi.")
    finally:
        # 3) Temizce kapat: once endeksleri kaydet, sonra baglantiyi kapat
        save_state(meters)
        print(f"Endeksler kaydedildi: {STATE_FILE}")
        client.disconnect()
        client.loop_stop()


if __name__ == "__main__":
    main()