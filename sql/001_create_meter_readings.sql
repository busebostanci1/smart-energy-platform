-- meter_readings: her satir bir sayac okumasi
-- Kimlik (PRIMARY KEY): ayni sayac + ayni zaman = ayni okuma
CREATE TABLE meter_readings (
    meter_id     TEXT          NOT NULL,
    timestamp    TIMESTAMPTZ   NOT NULL,
    consumption  NUMERIC(12,3) NOT NULL,
    voltage      NUMERIC(5,1)  NOT NULL,
    current      NUMERIC(6,2)  NOT NULL,
    power        NUMERIC(7,3)  NOT NULL,
    status       TEXT          NOT NULL,
    PRIMARY KEY (meter_id, timestamp)
);