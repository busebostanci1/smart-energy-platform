-- alarms tablosunu "her tehlikeli okuma bir satir" yerine
-- "her alarm OLAYI bir satir" haline getirir: START / REMINDER / END.
-- Onceki satirlar sadece v2 testlerinden kalma deneme verisi, temizliyoruz.
TRUNCATE alarms;
ALTER TABLE alarms ADD COLUMN event TEXT NOT NULL;   -- START / REMINDER / END