-- Anarock Nudge System — Initial Schema
-- users: 100k rows | bookings: 1M rows (partitioned) | facilities: ~50/community

CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- ─── Communities (implicit grouping) ───────────────────────────────────────

CREATE TABLE IF NOT EXISTS communities (
    community_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name         TEXT NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ─── Users ─────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS users (
    user_id      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    community_id UUID NOT NULL REFERENCES communities(community_id),
    name         TEXT NOT NULL,
    timezone     TEXT NOT NULL DEFAULT 'Asia/Kolkata',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    push_token   TEXT,
    nudge_opt_in BOOLEAN NOT NULL DEFAULT true
);

CREATE INDEX idx_users_community ON users(community_id);
CREATE INDEX idx_users_nudge_opt_in ON users(nudge_opt_in) WHERE nudge_opt_in = true;

-- ─── Facilities ─────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS facilities (
    facility_id        UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    community_id       UUID NOT NULL REFERENCES communities(community_id),
    name               TEXT NOT NULL,
    type               TEXT NOT NULL CHECK (type IN (
                           'badminton', 'pool', 'gym', 'tennis', 'squash', 'yoga', 'other'
                       )),
    capacity           INT NOT NULL DEFAULT 1,
    slot_duration_mins INT NOT NULL DEFAULT 60,
    open_from          TIME NOT NULL DEFAULT '06:00',
    open_to            TIME NOT NULL DEFAULT '22:00'
);

CREATE INDEX idx_facilities_community ON facilities(community_id);
CREATE INDEX idx_facilities_type ON facilities(type);

-- ─── Bookings (partitioned by booked_at) ────────────────────────────────────

CREATE TABLE IF NOT EXISTS bookings (
    booking_id  UUID NOT NULL DEFAULT gen_random_uuid(),
    user_id     UUID NOT NULL REFERENCES users(user_id),
    facility_id UUID NOT NULL REFERENCES facilities(facility_id),
    slot_start  TIMESTAMPTZ NOT NULL,
    slot_end    TIMESTAMPTZ NOT NULL,
    status      TEXT NOT NULL DEFAULT 'confirmed'
                    CHECK (status IN ('confirmed', 'cancelled', 'completed')),
    booked_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (booking_id, booked_at)
) PARTITION BY RANGE (booked_at);

-- Monthly partitions for 2024–2026
CREATE TABLE bookings_2024_01 PARTITION OF bookings
    FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');
CREATE TABLE bookings_2024_02 PARTITION OF bookings
    FOR VALUES FROM ('2024-02-01') TO ('2024-03-01');
CREATE TABLE bookings_2024_03 PARTITION OF bookings
    FOR VALUES FROM ('2024-03-01') TO ('2024-04-01');
CREATE TABLE bookings_2024_04 PARTITION OF bookings
    FOR VALUES FROM ('2024-04-01') TO ('2024-05-01');
CREATE TABLE bookings_2024_05 PARTITION OF bookings
    FOR VALUES FROM ('2024-05-01') TO ('2024-06-01');
CREATE TABLE bookings_2024_06 PARTITION OF bookings
    FOR VALUES FROM ('2024-06-01') TO ('2024-07-01');
CREATE TABLE bookings_2024_07 PARTITION OF bookings
    FOR VALUES FROM ('2024-07-01') TO ('2024-08-01');
CREATE TABLE bookings_2024_08 PARTITION OF bookings
    FOR VALUES FROM ('2024-08-01') TO ('2024-09-01');
CREATE TABLE bookings_2024_09 PARTITION OF bookings
    FOR VALUES FROM ('2024-09-01') TO ('2024-10-01');
CREATE TABLE bookings_2024_10 PARTITION OF bookings
    FOR VALUES FROM ('2024-10-01') TO ('2024-11-01');
CREATE TABLE bookings_2024_11 PARTITION OF bookings
    FOR VALUES FROM ('2024-11-01') TO ('2024-12-01');
CREATE TABLE bookings_2024_12 PARTITION OF bookings
    FOR VALUES FROM ('2024-12-01') TO ('2025-01-01');
CREATE TABLE bookings_2025_01 PARTITION OF bookings
    FOR VALUES FROM ('2025-01-01') TO ('2025-02-01');
CREATE TABLE bookings_2025_02 PARTITION OF bookings
    FOR VALUES FROM ('2025-02-01') TO ('2025-03-01');
CREATE TABLE bookings_2025_03 PARTITION OF bookings
    FOR VALUES FROM ('2025-03-01') TO ('2025-04-01');
CREATE TABLE bookings_2025_04 PARTITION OF bookings
    FOR VALUES FROM ('2025-04-01') TO ('2025-05-01');
CREATE TABLE bookings_2025_05 PARTITION OF bookings
    FOR VALUES FROM ('2025-05-01') TO ('2025-06-01');
CREATE TABLE bookings_2025_06 PARTITION OF bookings
    FOR VALUES FROM ('2025-06-01') TO ('2025-07-01');
CREATE TABLE bookings_2025_07 PARTITION OF bookings
    FOR VALUES FROM ('2025-07-01') TO ('2025-08-01');
CREATE TABLE bookings_2025_08 PARTITION OF bookings
    FOR VALUES FROM ('2025-08-01') TO ('2025-09-01');
CREATE TABLE bookings_2025_09 PARTITION OF bookings
    FOR VALUES FROM ('2025-09-01') TO ('2025-10-01');
CREATE TABLE bookings_2025_10 PARTITION OF bookings
    FOR VALUES FROM ('2025-10-01') TO ('2025-11-01');
CREATE TABLE bookings_2025_11 PARTITION OF bookings
    FOR VALUES FROM ('2025-11-01') TO ('2025-12-01');
CREATE TABLE bookings_2025_12 PARTITION OF bookings
    FOR VALUES FROM ('2025-12-01') TO ('2026-01-01');
CREATE TABLE bookings_2026_01 PARTITION OF bookings
    FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');
CREATE TABLE bookings_2026_02 PARTITION OF bookings
    FOR VALUES FROM ('2026-02-01') TO ('2026-03-01');
CREATE TABLE bookings_2026_03 PARTITION OF bookings
    FOR VALUES FROM ('2026-03-01') TO ('2026-04-01');
CREATE TABLE bookings_2026_04 PARTITION OF bookings
    FOR VALUES FROM ('2026-04-01') TO ('2026-05-01');
CREATE TABLE bookings_2026_05 PARTITION OF bookings
    FOR VALUES FROM ('2026-05-01') TO ('2026-06-01');
CREATE TABLE bookings_2026_06 PARTITION OF bookings
    FOR VALUES FROM ('2026-06-01') TO ('2026-07-01');
CREATE TABLE bookings_2026_07 PARTITION OF bookings
    FOR VALUES FROM ('2026-07-01') TO ('2026-08-01');
CREATE TABLE bookings_2026_08 PARTITION OF bookings
    FOR VALUES FROM ('2026-08-01') TO ('2026-09-01');
CREATE TABLE bookings_2026_09 PARTITION OF bookings
    FOR VALUES FROM ('2026-09-01') TO ('2026-10-01');
CREATE TABLE bookings_2026_10 PARTITION OF bookings
    FOR VALUES FROM ('2026-10-01') TO ('2026-11-01');
CREATE TABLE bookings_2026_11 PARTITION OF bookings
    FOR VALUES FROM ('2026-11-01') TO ('2026-12-01');
CREATE TABLE bookings_2026_12 PARTITION OF bookings
    FOR VALUES FROM ('2026-12-01') TO ('2027-01-01');
CREATE TABLE bookings_2027_01 PARTITION OF bookings
    FOR VALUES FROM ('2027-01-01') TO ('2027-02-01');

CREATE INDEX idx_bookings_user_id ON bookings(user_id);
CREATE INDEX idx_bookings_facility_id ON bookings(facility_id);
CREATE INDEX idx_bookings_slot_start ON bookings(slot_start);
CREATE INDEX idx_bookings_status ON bookings(status);

-- ─── Nudge Log (append-only) ────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS nudge_log (
    nudge_id    UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id     UUID NOT NULL REFERENCES users(user_id),
    facility_id UUID REFERENCES facilities(facility_id),
    slot_start  TIMESTAMPTZ,
    sent_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    channel     TEXT NOT NULL DEFAULT 'push'
                    CHECK (channel IN ('push', 'email', 'sms')),
    opened      BOOLEAN NOT NULL DEFAULT false,
    booked      BOOLEAN NOT NULL DEFAULT false,
    model_score FLOAT
);

CREATE INDEX idx_nudge_log_user_id ON nudge_log(user_id);
CREATE INDEX idx_nudge_log_sent_at ON nudge_log(sent_at);
CREATE INDEX idx_nudge_log_user_sent ON nudge_log(user_id, sent_at DESC);

-- Frequency cap lookup: last nudge per user within 48h window
CREATE INDEX idx_nudge_log_freq_cap ON nudge_log(user_id, sent_at)
    WHERE sent_at > now() - interval '48 hours';

-- Send-time model training: open timestamps per user
CREATE INDEX idx_nudge_log_opened ON nudge_log(user_id, sent_at)
    WHERE opened = true;

-- ─── Helper views ───────────────────────────────────────────────────────────

CREATE OR REPLACE VIEW v_daily_nudge_volume AS
SELECT
    date_trunc('day', sent_at AT TIME ZONE 'Asia/Kolkata') AS day,
    count(*) AS nudges_sent,
    count(*) FILTER (WHERE opened) AS nudges_opened,
    count(*) FILTER (WHERE booked) AS nudges_booked,
    round(100.0 * count(*) FILTER (WHERE opened) / NULLIF(count(*), 0), 2) AS open_rate_pct,
    round(100.0 * count(*) FILTER (WHERE booked) / NULLIF(count(*), 0), 2) AS book_rate_pct
FROM nudge_log
GROUP BY 1
ORDER BY 1 DESC;

CREATE OR REPLACE VIEW v_eligible_users AS
SELECT u.user_id, u.community_id, u.timezone, u.push_token
FROM users u
WHERE u.nudge_opt_in = true
  AND u.push_token IS NOT NULL;
