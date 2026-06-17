-- Add missing bookings partitions (safe to re-run: IF NOT EXISTS via DO block)

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_class WHERE relname = 'bookings_2026_02') THEN
        CREATE TABLE bookings_2026_02 PARTITION OF bookings FOR VALUES FROM ('2026-02-01') TO ('2026-03-01');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_class WHERE relname = 'bookings_2026_03') THEN
        CREATE TABLE bookings_2026_03 PARTITION OF bookings FOR VALUES FROM ('2026-03-01') TO ('2026-04-01');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_class WHERE relname = 'bookings_2026_04') THEN
        CREATE TABLE bookings_2026_04 PARTITION OF bookings FOR VALUES FROM ('2026-04-01') TO ('2026-05-01');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_class WHERE relname = 'bookings_2026_05') THEN
        CREATE TABLE bookings_2026_05 PARTITION OF bookings FOR VALUES FROM ('2026-05-01') TO ('2026-06-01');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_class WHERE relname = 'bookings_2026_06') THEN
        CREATE TABLE bookings_2026_06 PARTITION OF bookings FOR VALUES FROM ('2026-06-01') TO ('2026-07-01');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_class WHERE relname = 'bookings_2026_07') THEN
        CREATE TABLE bookings_2026_07 PARTITION OF bookings FOR VALUES FROM ('2026-07-01') TO ('2026-08-01');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_class WHERE relname = 'bookings_2026_08') THEN
        CREATE TABLE bookings_2026_08 PARTITION OF bookings FOR VALUES FROM ('2026-08-01') TO ('2026-09-01');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_class WHERE relname = 'bookings_2026_09') THEN
        CREATE TABLE bookings_2026_09 PARTITION OF bookings FOR VALUES FROM ('2026-09-01') TO ('2026-10-01');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_class WHERE relname = 'bookings_2026_10') THEN
        CREATE TABLE bookings_2026_10 PARTITION OF bookings FOR VALUES FROM ('2026-10-01') TO ('2026-11-01');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_class WHERE relname = 'bookings_2026_11') THEN
        CREATE TABLE bookings_2026_11 PARTITION OF bookings FOR VALUES FROM ('2026-11-01') TO ('2026-12-01');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_class WHERE relname = 'bookings_2026_12') THEN
        CREATE TABLE bookings_2026_12 PARTITION OF bookings FOR VALUES FROM ('2026-12-01') TO ('2027-01-01');
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_class WHERE relname = 'bookings_2027_01') THEN
        CREATE TABLE bookings_2027_01 PARTITION OF bookings FOR VALUES FROM ('2027-01-01') TO ('2027-02-01');
    END IF;
END $$;
