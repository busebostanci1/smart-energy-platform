-- METER-004'un saatlik tuketimi (kWh), sayac sicramalarina dayanikli.
--
-- Fikir: "saatin son endeksi - ilk endeksi" yerine, her okumanin bir oncekinden
-- farkini (2 sn'lik tuketim) hesapla ve sadece MANTIKLI farklari topla:
--   fark < 0   -> endeks geri gitti (sayac degisimi / simulator yeniden basladi)
--   fark > 1   -> 2 sn'de 1 kWh'ten fazla artis imkansiz (sayac degisimi)
-- Bu iki durum tuketim sayilmaz.

SELECT date_trunc('hour', timestamp)  AS saat,
       count(*)                       AS adim,      -- sayilan 2 sn'lik adim sayisi
       round(sum(fark), 3)            AS tuketim_kwh
FROM (
    SELECT timestamp,
           consumption - LAG(consumption) OVER (ORDER BY timestamp) AS fark
    FROM meter_readings
    WHERE meter_id = 'METER-004'
) t
WHERE fark BETWEEN 0 AND 1
GROUP BY 1
ORDER BY 1 DESC
LIMIT 5;