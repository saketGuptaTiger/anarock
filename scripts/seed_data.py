"""Seed demo data: communities, facilities, users, bookings."""

from __future__ import annotations

import random
import uuid
from datetime import datetime, timedelta, time
from zoneinfo import ZoneInfo

from src.db import db_cursor

TZ = ZoneInfo("Asia/Kolkata")
FACILITY_TYPES = ["badminton", "pool", "gym", "tennis", "squash", "yoga"]
STATUSES = ["confirmed", "completed", "cancelled"]
STATUS_WEIGHTS = [0.6, 0.3, 0.1]


def seed(
    num_communities: int = 5,
    facilities_per_community: int = 10,
    num_users: int = 1000,
    num_bookings: int = 10_000,
) -> None:
    community_ids = [str(uuid.uuid4()) for _ in range(num_communities)]

    with db_cursor() as cur:
        for i, cid in enumerate(community_ids):
            cur.execute(
                "INSERT INTO communities (community_id, name) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                (cid, f"Community {i + 1}"),
            )

        facility_rows = []
        for cid in community_ids:
            for j in range(facilities_per_community):
                ftype = FACILITY_TYPES[j % len(FACILITY_TYPES)]
                facility_rows.append((
                    str(uuid.uuid4()),
                    cid,
                    f"{ftype.title()} {chr(65 + j)}",
                    ftype,
                    random.randint(1, 4),
                    random.choice([30, 60]),
                    time(6, 0),
                    time(22, 0),
                ))

        cur.executemany(
            """INSERT INTO facilities
               (facility_id, community_id, name, type, capacity, slot_duration_mins, open_from, open_to)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
            facility_rows,
        )

        user_rows = []
        user_ids = []
        for _ in range(num_users):
            uid = str(uuid.uuid4())
            user_ids.append(uid)
            user_rows.append((
                uid,
                random.choice(community_ids),
                f"User {uid[:8]}",
                "Asia/Kolkata",
                f"push_token_{uid[:12]}",
                random.random() < 0.60,
            ))

        cur.executemany(
            """INSERT INTO users (user_id, community_id, name, timezone, push_token, nudge_opt_in)
               VALUES (%s, %s, %s, %s, %s, %s)""",
            user_rows,
        )

        facility_ids = [r[0] for r in facility_rows]
        booking_rows = []
        now = datetime.now(TZ)

        for _ in range(num_bookings):
            uid = random.choice(user_ids)
            fid = random.choice(facility_ids)
            days_ago = random.randint(0, 90)
            hour = random.choice([7, 8, 9, 17, 18, 19, 20])
            slot_start = (now - timedelta(days=days_ago)).replace(
                hour=hour, minute=0, second=0, microsecond=0
            )
            booking_rows.append((
                str(uuid.uuid4()),
                uid,
                fid,
                slot_start,
                slot_start + timedelta(hours=1),
                random.choices(STATUSES, weights=STATUS_WEIGHTS)[0],
                slot_start - timedelta(days=random.randint(0, 3)),
            ))

        cur.executemany(
            """INSERT INTO bookings
               (booking_id, user_id, facility_id, slot_start, slot_end, status, booked_at)
               VALUES (%s, %s, %s, %s, %s, %s, %s)""",
            booking_rows,
        )

    print(f"Seeded: {num_communities} communities, {len(facility_rows)} facilities, "
          f"{num_users} users, {num_bookings} bookings")


if __name__ == "__main__":
    seed()
