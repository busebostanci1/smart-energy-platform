"""
PHASE 5 - Adim 4b: Tek bir okumayi PostgreSQL'e yazma deneyi.

1) Duz INSERT                        -> yazar
2) Ayni okumayla duz INSERT          -> hata (kimlik ayni)
3) INSERT ... ON CONFLICT DO NOTHING -> sessizce gecer
4) Tabloda kac TEST satiri var?      -> 1 olmali

Sifre kodda YOK: PGPASSWORD ortam degiskeninden gelir (libpq otomatik okur).
"""
import psycopg

DB_DSN = "host=localhost port=5432 dbname=smart_energy user=energy_app"

# Simulatorun gonderdigi mesajla ayni sekilde bir okuma (gercek veriye karismasin diye TEST-001)
reading = {
    "meter_id": "TEST-001",
    "timestamp": "2026-01-01T00:00:00+00:00",
    "consumption": 12345.678,
    "voltage": 229.8,
    "current": 8.45,
    "power": 1.842,
    "status": "OK",
}

INSERT_SQL = """
    INSERT INTO meter_readings (meter_id, timestamp, consumption, voltage, current, power, status)
    VALUES (%(meter_id)s, %(timestamp)s, %(consumption)s, %(voltage)s, %(current)s, %(power)s, %(status)s)
"""
INSERT_IDEMPOTENT_SQL = INSERT_SQL + " ON CONFLICT (meter_id, timestamp) DO NOTHING"


def main():
    with psycopg.connect(DB_DSN) as conn:
        # Deneyi tekrar tekrar calistirabilmek icin onceki TEST satirlarini temizle
        conn.execute("DELETE FROM meter_readings WHERE meter_id = 'TEST-001'")
        conn.commit()

        # 1) Duz INSERT
        cur = conn.execute(INSERT_SQL, reading)
        conn.commit()
        print(f"1) Duz INSERT: {cur.rowcount} satir yazildi")

        # 2) Ayni okumayla duz INSERT
        try:
            conn.execute(INSERT_SQL, reading)
            conn.commit()
            print("2) Duz INSERT tekrar: yazildi (beklenmiyordu!)")
        except psycopg.errors.UniqueViolation as e:
            conn.rollback()
            print(f"2) Duz INSERT tekrar: HATA -> {type(e).__name__}")

        # 3) Ayni okumayla ON CONFLICT DO NOTHING
        cur = conn.execute(INSERT_IDEMPOTENT_SQL, reading)
        conn.commit()
        print(f"3) ON CONFLICT DO NOTHING: {cur.rowcount} satir yazildi")

        # 4) Kontrol
        count = conn.execute(
            "SELECT count(*) FROM meter_readings WHERE meter_id = 'TEST-001'"
        ).fetchone()[0]
        print(f"4) Tablodaki TEST-001 satiri: {count}")


if __name__ == "__main__":
    main()