"""
Tek bir akilli sayaci simule eden sinif.

Her read() cagrisi, sayacin o anki okumasini sozluk (dict) olarak dondurur.
Bu dosya MQTT veya Kafka bilmez; sadece veri uretir.
"""
import math
import random
import time
from datetime import datetime, timezone

NOMINAL_VOLTAGE = 230.0   # Turkiye sebekesi nominal gerilim (V)
POWER_FACTOR = 0.95       # Tipik konut guc faktoru

# Kontrollu ariza (fault injection) sirasinda raporlanan voltaj (V)
FAULT_VOLTAGE = {
    "low": 195.0,    # 207 V alt sinirinin altinda
    "high": 265.0,   # 253 V ust sinirinin ustunde
}


def daily_load_factor(hour: float) -> float:
    """Gunun saatine gore yuk katsayisi. Aksam 20:00'de ~1.0, gece ve oglen ~0.25."""
    base = 0.25
    morning = 0.45 * math.exp(-((hour - 8.0) ** 2) / (2 * 1.5 ** 2))
    evening = 0.75 * math.exp(-((hour - 20.0) ** 2) / (2 * 2.0 ** 2))
    return base + morning + evening


class SmartMeter:
    def __init__(self, meter_id: str, energy_kwh: float = None):
        self.meter_id = meter_id
        self.peak_kw = random.uniform(2.0, 5.0)           # evin buyuklugu
        # Kayitli endeks verildiyse kaldigi yerden devam et, yoksa rastgele basla
        if energy_kwh is None:
            energy_kwh = random.uniform(1000.0, 20000.0)
        self.energy_kwh = energy_kwh                      # kumulatif endeks (kWh)
        self.voltage = NOMINAL_VOLTAGE + random.uniform(-3.0, 3.0)
        self.power_kw = self._target_power()              # baslangic gucu
        self.fault = None                                 # (tip, baslangic, bitis) ya da None

    def set_fault(self, kind: str, start_after_s: float, duration_s: float):
        """Kontrollu ariza: start_after_s saniye sonra baslar, duration_s saniye surer."""
        if kind not in FAULT_VOLTAGE:
            raise ValueError(f"Bilinmeyen ariza tipi: {kind} (low ya da high olmali)")
        start = time.monotonic() + start_after_s
        self.fault = (kind, start, start + duration_s)

    def active_fault(self):
        """Su an aktif ariza tipini ('low'/'high') ya da None dondurur."""
        if self.fault is None:
            return None
        kind, start, end = self.fault
        return kind if start <= time.monotonic() < end else None

    def _target_power(self) -> float:
        """Su anki saate gore hedef guc (kW), +/- %10 dalgalanma ile."""
        now = datetime.now()                              # yerel saat: davranis icin
        hour = now.hour + now.minute / 60
        return self.peak_kw * daily_load_factor(hour) * random.uniform(0.9, 1.1)

    def read(self, interval_s: float) -> dict:
        # Guc hedefe yavasca yaklassin (ani sicrama olmasin)
        self.power_kw += 0.3 * (self._target_power() - self.power_kw)

        # Voltaj 230 V etrafinda kucuk adimlarla gezinsin, 220-240 arasinda kalsin
        self.voltage += random.uniform(-0.5, 0.5)
        self.voltage = max(220.0, min(240.0, self.voltage))

        # Ariza aktifse raporlanan voltaj ariza degeri olur; bitince normale doner
        kind = self.active_fault()
        if kind:
            voltage = FAULT_VOLTAGE[kind] + random.uniform(-1.0, 1.0)
        else:
            voltage = self.voltage

        # Akim gucten hesaplanir: I = P / (V * PF)
        current_a = self.power_kw * 1000 / (voltage * POWER_FACTOR)

        # Endeks, bu aralikta harcanan enerji kadar artar: kWh = kW * saat
        self.energy_kwh += self.power_kw * interval_s / 3600

        return {
            "meter_id": self.meter_id,
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "consumption": round(self.energy_kwh, 3),
            "voltage": round(voltage, 1),
            "current": round(current_a, 2),
            "power": round(self.power_kw, 3),
            "status": "OK",
        }


if __name__ == "__main__":
    # Bu dosya dogrudan calistirilirsa: tek sayactan 5 okuma yazdir
    import json
    import time

    meter = SmartMeter("METER-001")
    for _ in range(5):
        print(json.dumps(meter.read(interval_s=2)))
        time.sleep(2)