-- alarms: alarm servisinin yakaladigi her tehlikeli okuma bir satir
-- Kimlik (PRIMARY KEY): ayni sayac + ayni zaman + ayni alarm tipi = ayni alarm
CREATE TABLE alarms (
    meter_id     TEXT          NOT NULL,
    timestamp    TIMESTAMPTZ   NOT NULL,   -- okumanin zamani (sayacin olctugu an)
    alarm_type   TEXT          NOT NULL,   -- LOW_VOLTAGE / HIGH_VOLTAGE
    value        NUMERIC(6,1)  NOT NULL,   -- olculen deger (ornek: 195.3 V)
    threshold    NUMERIC(6,1)  NOT NULL,   -- asilan sinir (ornek: 207.0 V)
    detected_at  TIMESTAMPTZ   NOT NULL DEFAULT now(),  -- alarm servisinin fark ettigi an
    PRIMARY KEY (meter_id, timestamp, alarm_type)
);