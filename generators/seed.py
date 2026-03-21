"""
StreamCinema Data Generator
Three-stage sequential data generator:
  Stage 1: PostgreSQL — users, subscriptions, payments
  Stage 2: MongoDB   — films from films.json catalog
  Stage 3: Kafka     — view_events, rating_events using real IDs
"""

import os
import sys
import json
import uuid
import random
import time
from datetime import datetime, timedelta, date, timezone

import psycopg2
from psycopg2.extras import execute_values
import pymongo
from confluent_kafka import Producer
from faker import Faker

fake = Faker()

# ──────────────────────────────────────────────
# Batch sizes (per research Pattern 3, Pattern 4)
# ──────────────────────────────────────────────
PG_BATCH_SIZE = 5_000
MONGO_BATCH_SIZE = 1_000

# ──────────────────────────────────────────────
# Target row counts
# ──────────────────────────────────────────────
USER_COUNT = 100_000
SUBSCRIPTION_COUNT = 150_000
PAYMENT_COUNT = 250_000
VIEW_EVENT_COUNT = 600_000
RATING_EVENT_COUNT = 400_000


# ──────────────────────────────────────────────
# Stage 1: PostgreSQL
# ──────────────────────────────────────────────

def seed_postgres():
    """Seed users, subscriptions, payments tables. Returns list of user_id strings."""
    conn = psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=int(os.environ.get("POSTGRES_PORT", 5432)),
        dbname=os.environ.get("POSTGRES_DB", "streamcinema"),
        user=os.environ.get("POSTGRES_USER", "postgres"),
        password=os.environ.get("POSTGRES_PASSWORD", "changeme"),
    )

    with conn:
        with conn.cursor() as cur:
            # Idempotency: truncate in FK dependency order, cascade to handle constraints
            # (per research Pattern 2 + Pitfall 1)
            cur.execute(
                "TRUNCATE TABLE payments, subscriptions, users RESTART IDENTITY CASCADE"
            )

            # ── Users ──────────────────────────────────────
            print(f"  Inserting {USER_COUNT:,} users in batches of {PG_BATCH_SIZE:,}...")
            user_ids = []

            for batch_start in range(0, USER_COUNT, PG_BATCH_SIZE):
                batch_end = min(batch_start + PG_BATCH_SIZE, USER_COUNT)
                batch = []
                for _ in range(batch_end - batch_start):
                    uid = str(uuid.uuid4())
                    user_ids.append(uid)
                    batch.append((
                        uid,
                        fake.unique.email(),
                        fake.name(),
                        fake.country_code(),  # 2-letter ISO code
                        fake.date_time_this_decade(tzinfo=None),
                    ))
                execute_values(
                    cur,
                    "INSERT INTO users (id, email, name, country, created_at) VALUES %s",
                    batch,
                )
                if (batch_start // PG_BATCH_SIZE + 1) % 4 == 0:
                    pct = (batch_end / USER_COUNT) * 100
                    print(f"    users: {batch_end:,} / {USER_COUNT:,} ({pct:.0f}%)")

            print(f"  Users inserted: {len(user_ids):,}")

            # ── Subscriptions ──────────────────────────────
            print(f"  Inserting {SUBSCRIPTION_COUNT:,} subscriptions in batches of {PG_BATCH_SIZE:,}...")
            tiers = ["free", "basic", "premium"]
            statuses = ["active", "cancelled", "expired"]

            for batch_start in range(0, SUBSCRIPTION_COUNT, PG_BATCH_SIZE):
                batch_end = min(batch_start + PG_BATCH_SIZE, SUBSCRIPTION_COUNT)
                batch = []
                for _ in range(batch_end - batch_start):
                    start_date = fake.date_between(start_date="-5y", end_date="today")
                    status = random.choice(statuses)
                    # ~30% active subs have no end_date
                    if status == "active" and random.random() < 0.30:
                        end_date = None
                    else:
                        end_date = start_date + timedelta(days=random.randint(30, 365))
                    batch.append((
                        str(uuid.uuid4()),
                        random.choice(user_ids),
                        random.choice(tiers),
                        start_date,
                        end_date,
                        status,
                    ))
                execute_values(
                    cur,
                    "INSERT INTO subscriptions (id, user_id, tier, start_date, end_date, status) VALUES %s",
                    batch,
                )
                if (batch_start // PG_BATCH_SIZE + 1) % 6 == 0:
                    pct = (batch_end / SUBSCRIPTION_COUNT) * 100
                    print(f"    subscriptions: {batch_end:,} / {SUBSCRIPTION_COUNT:,} ({pct:.0f}%)")

            print(f"  Subscriptions inserted: {SUBSCRIPTION_COUNT:,}")

            # ── Payments ───────────────────────────────────
            print(f"  Inserting {PAYMENT_COUNT:,} payments in batches of {PG_BATCH_SIZE:,}...")
            currencies = ["USD", "EUR", "GBP"]
            # Weighted payment statuses: 85% completed, 10% failed, 5% refunded
            payment_statuses = ["completed"] * 85 + ["failed"] * 10 + ["refunded"] * 5

            for batch_start in range(0, PAYMENT_COUNT, PG_BATCH_SIZE):
                batch_end = min(batch_start + PG_BATCH_SIZE, PAYMENT_COUNT)
                batch = []
                for _ in range(batch_end - batch_start):
                    batch.append((
                        str(uuid.uuid4()),
                        random.choice(user_ids),
                        round(random.uniform(4.99, 29.99), 2),
                        random.choice(currencies),
                        fake.date_time_this_year(tzinfo=None),
                        random.choice(payment_statuses),
                    ))
                execute_values(
                    cur,
                    "INSERT INTO payments (id, user_id, amount, currency, paid_at, status) VALUES %s",
                    batch,
                )
                if (batch_start // PG_BATCH_SIZE + 1) % 10 == 0:
                    pct = (batch_end / PAYMENT_COUNT) * 100
                    print(f"    payments: {batch_end:,} / {PAYMENT_COUNT:,} ({pct:.0f}%)")

            print(f"  Payments inserted: {PAYMENT_COUNT:,}")

    conn.close()
    return user_ids


# ──────────────────────────────────────────────
# Stage 2: MongoDB
# ──────────────────────────────────────────────

def seed_mongodb():
    """Load films.json into MongoDB films collection. Returns list of film_id strings."""
    client = pymongo.MongoClient(
        os.environ.get("MONGO_URI", "mongodb://mongodb:27017/?replicaSet=rs0")
    )
    db = client["streamcinema"]
    films_col = db["films"]

    # Idempotency: drop-and-recreate (per research Pattern 4)
    films_col.drop()

    with open("/app/films.json") as f:
        films = json.load(f)

    total = len(films)
    print(f"  Inserting {total:,} films in batches of {MONGO_BATCH_SIZE:,}...")

    film_ids = []
    for i in range(0, total, MONGO_BATCH_SIZE):
        batch = films[i : i + MONGO_BATCH_SIZE]
        result = films_col.insert_many(batch)
        film_ids.extend([str(oid) for oid in result.inserted_ids])
        if (i // MONGO_BATCH_SIZE + 1) % 2 == 0:
            pct = (min(i + MONGO_BATCH_SIZE, total) / total) * 100
            print(f"    films: {min(i + MONGO_BATCH_SIZE, total):,} / {total:,} ({pct:.0f}%)")

    client.close()
    print(f"  Films inserted: {len(film_ids):,}")
    return film_ids


# ──────────────────────────────────────────────
# Stage 3: Kafka
# ──────────────────────────────────────────────

def delivery_report(err, msg):
    """Log delivery errors; silent on success to avoid spamming logs."""
    if err is not None:
        print(f"  [Kafka] Delivery failed for {msg.topic()}: {err}", file=sys.stderr)


def seed_kafka(user_ids, film_ids):
    """Produce view_events and rating_events using real user_ids and film_ids."""
    producer_conf = {
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "acks": "1",
        "linger.ms": "50",
        "batch.size": "131072",
        "compression.type": "lz4",
        "queue.buffering.max.messages": "100000",
    }
    producer = Producer(producer_conf)

    devices = ["mobile", "desktop", "tv", "tablet"]

    # ── view_events ────────────────────────────
    print(f"  Producing {VIEW_EVENT_COUNT:,} view_events...")
    for i in range(VIEW_EVENT_COUNT):
        event = {
            "user_id": random.choice(user_ids),
            "film_id": random.choice(film_ids),
            "timestamp": fake.date_time_this_year().isoformat(),
            "progress_pct": round(random.uniform(0, 100), 1),
            "device": random.choice(devices),
        }
        producer.produce(
            topic="view_events",
            value=json.dumps(event).encode("utf-8"),
            callback=delivery_report,
        )
        if i % 10_000 == 0:
            producer.poll(0)  # drain delivery callbacks without blocking
        if i > 0 and i % 100_000 == 0:
            print(f"    view_events: {i:,} / {VIEW_EVENT_COUNT:,} ({i * 100 // VIEW_EVENT_COUNT}%)")

    # ── rating_events ──────────────────────────
    print(f"  Producing {RATING_EVENT_COUNT:,} rating_events...")
    for i in range(RATING_EVENT_COUNT):
        event = {
            "user_id": random.choice(user_ids),
            "film_id": random.choice(film_ids),
            "stars": random.randint(1, 5),
            "timestamp": fake.date_time_this_year().isoformat(),
        }
        producer.produce(
            topic="rating_events",
            value=json.dumps(event).encode("utf-8"),
            callback=delivery_report,
        )
        if i % 10_000 == 0:
            producer.poll(0)  # drain delivery callbacks without blocking
        if i > 0 and i % 100_000 == 0:
            print(f"    rating_events: {i:,} / {RATING_EVENT_COUNT:,} ({i * 100 // RATING_EVENT_COUNT}%)")

    # CRITICAL: flush before exit — confluent_kafka produce() is async (per research Pitfall 3)
    print("  Flushing Kafka producer (waiting for all in-flight messages)...")
    producer.flush()
    print(f"  Produced {VIEW_EVENT_COUNT:,} view_events + {RATING_EVENT_COUNT:,} rating_events")


# ──────────────────────────────────────────────
# Entry point
# ──────────────────────────────────────────────

def main():
    print("=" * 60)
    print("StreamCinema Data Generator")
    print("=" * 60)

    print("\n=== Stage 1/3: Seeding PostgreSQL ===")
    t0 = time.time()
    user_ids = seed_postgres()
    print(f"  Completed in {time.time() - t0:.1f}s — {len(user_ids):,} users")

    print("\n=== Stage 2/3: Seeding MongoDB ===")
    t0 = time.time()
    film_ids = seed_mongodb()
    print(f"  Completed in {time.time() - t0:.1f}s — {len(film_ids):,} films")

    print("\n=== Stage 3/3: Seeding Kafka ===")
    t0 = time.time()
    seed_kafka(user_ids, film_ids)
    print(f"  Completed in {time.time() - t0:.1f}s")

    print("\n" + "=" * 60)
    print("All stages complete!")
    print("=" * 60)


if __name__ == "__main__":
    main()
