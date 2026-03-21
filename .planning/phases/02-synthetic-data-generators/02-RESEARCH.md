# Phase 02: Synthetic Data Generators - Research

**Researched:** 2026-03-22
**Domain:** Python data generation — psycopg2, pymongo, confluent-kafka, Faker, Docker multi-stage seeding
**Confidence:** HIGH

---

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions

- **D-01:** Single `seed.py` script runs all three generators sequentially in one process: Postgres first, then MongoDB, then Kafka. Enforces the dependency chain naturally (DATA-01 → DATA-02 → DATA-03).
- **D-02:** Postgres tables (`users`, `subscriptions`, `payments`) are created by the Postgres init SQL (added to `postgres/init/`), NOT by `seed.py`. The generator only inserts data — schema ownership stays with infra.
- **D-03:** The `data-generator` service uses `depends_on` with `condition: service_healthy` for Postgres, MongoDB, and Kafka. No retry loops needed in application code — compose health checks (already defined in Phase 1) ensure services are ready before the generator starts.
- **D-04:** Random seed (not fixed) — different data on each `make seed` run. Realistic variety, no fixed seed constant.
- **D-05:** Use `Faker` for users (names, emails, countries), subscriptions (tiers, date ranges, statuses), payments (amounts, currencies, statuses), and Kafka events (device types, progress percentages, timestamps).
- **D-06:** MongoDB film catalog (~10,000 documents) loaded from an embedded seed dataset file (`generators/films.json`) bundled in the repo — not Faker-generated. Provides a realistic, stable film catalog with proper titles, directors, cast, genres, countries, years, durations, ratings, descriptions.
- **D-07:** A `Dockerfile` in `generators/` copies `seed.py`, `requirements.txt`, and `films.json` into `python:3.11-slim`. The `data-generator` service in `docker-compose.yml` builds from this Dockerfile. No bind-mounts needed.
- **D-08:** Directory layout at repo root:
  ```
  generators/
    Dockerfile
    requirements.txt
    seed.py
    films.json
  ```

### Claude's Discretion

- Idempotency strategy: whether `seed.py` truncates existing data before inserting (truncate-first) or relies on empty tables. Must satisfy success criterion: running `make seed` twice must not produce duplicate primary keys.
- Batch insert sizes (bulk INSERT vs row-by-row) for performance.
- Exact Kafka producer config (acks, batch size, linger_ms).
- Progress/logging verbosity during seed execution.
- How `films.json` was generated (can be pre-authored or generated once with a separate script).

### Deferred Ideas (OUT OF SCOPE)

None — discussion stayed within phase scope.
</user_constraints>

---

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|------------------|
| DATA-01 | PostgreSQL data generator: users (~100K rows), subscriptions (~150K), payments (~250K) written directly via Python, CDC captures via WAL | psycopg2 execute_values bulk insert; TRUNCATE tables before insert for idempotency; DDL added to postgres/init/ as 02-seed-schema.sql |
| DATA-02 | MongoDB film catalog: ~10K films with title, genre, director, cast, country, year, duration_min, rating, description loaded from films.json | pymongo insert_many with chunked batches; collection.drop() before insert for idempotency; replica set URI required |
| DATA-03 | Kafka event stream: ~600K view_events + ~400K rating_events using real user_id from Postgres + film_id from MongoDB | confluent-kafka Producer with linger_ms/batch.size tuning; user_ids and film_ids fetched as in-memory lists before producing; flush() called after all messages |
</phase_requirements>

---

## Summary

Phase 2 produces a single `seed.py` entry point that runs three generators in sequence: Postgres (500K rows total across three tables), MongoDB (10K film documents from `films.json`), and Kafka (1M events using real IDs from the first two stages). The script is containerized in `generators/Dockerfile` and invoked via `make seed` through a profile-gated `data-generator` docker-compose service.

The key technical coupling is the ID handoff between stages: `seed.py` retains `user_ids` and `film_ids` as in-memory Python lists after the Postgres and MongoDB stages complete, then uses `random.choices()` to sample from these pools when producing Kafka events. This guarantees referential consistency without a second database query.

Idempotency is the most important implementation decision in Claude's Discretion. The recommended strategy is **truncate-first** for Postgres (TRUNCATE users, subscriptions, payments RESTART IDENTITY CASCADE) and **drop-and-recreate** for MongoDB (collection.drop() before insert_many). This is simpler and faster than ON CONFLICT logic for a seed script, and satisfies the "no duplicates on second run" success criterion.

**Primary recommendation:** Use psycopg2 `execute_values` in batches of 5,000–10,000 rows; pymongo `insert_many` in batches of 1,000 documents; confluent-kafka Producer with `linger.ms=50`, `batch.size=131072`, `acks=1` for throughput-optimized event production.

---

## Standard Stack

### Core
| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| psycopg2-binary | 2.9.11 | Postgres connection + bulk INSERT | Standard Postgres driver for Python; `execute_values` is fastest pure-Python bulk insert method; binary wheel avoids libpq dep in Docker |
| pymongo | 4.16.0 | MongoDB connection + bulk insert | Official MongoDB Python driver; `insert_many` handles chunking automatically |
| confluent-kafka | 2.13.2 | Kafka producer | Project decision (STATE.md): kafka-python near-unmaintained; confluent-kafka wraps librdkafka for best throughput |
| Faker | 40.11.0 | Synthetic data generation | Project decision (D-05); standard for realistic names, emails, dates, countries |

### Supporting
| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| python-dotenv | 1.0.1 | Load .env credentials in Docker | Allows reading POSTGRES_USER etc. from environment without hardcoding |
| tqdm | 4.x | Progress bar during generation | Optional — useful for 1M events to show progress, suppress with env var if noisy in CI |

### Alternatives Considered
| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| psycopg2 execute_values | psycopg3 (asyncpg) | psycopg2 is stable and universal in Docker; psycopg3 not needed for a batch seed script |
| pymongo insert_many | motor (async pymongo) | Synchronous is fine in a sequential seed script; async adds complexity for no benefit |
| confluent-kafka | kafka-python | STATE.md decision: kafka-python near-unmaintained; do not use |

**Installation (`generators/requirements.txt`):**
```
psycopg2-binary==2.9.11
pymongo==4.16.0
confluent-kafka==2.13.2
Faker==40.11.0
```

**Version verification:** Verified 2026-03-22 via `pip index versions`:
- psycopg2-binary: latest 2.9.11
- pymongo: latest 4.16.0
- confluent-kafka: latest 2.13.2
- Faker: latest 40.11.0

---

## Architecture Patterns

### Recommended Project Structure
```
generators/
├── Dockerfile          # FROM python:3.11-slim; COPYs seed.py, requirements.txt, films.json
├── requirements.txt    # pinned dependencies
├── seed.py             # single entry point, three sequential stages
└── films.json          # pre-authored film catalog, ~10K documents, committed to repo
postgres/
└── init/
    ├── 01-init.sql     # existing: users/DBs/roles (airflow, iceberg, debezium)
    └── 02-seed-schema.sql  # NEW: CREATE TABLE users, subscriptions, payments
```

### Pattern 1: Three-Stage Sequential Generator with ID Pass-Through

**What:** `seed.py` runs three functions in order. Each function returns the list of generated IDs, which the next function consumes.

**When to use:** Any time downstream generators need referential consistency with upstream ones.

**Example:**
```python
# Source: project design — single process sequential execution
def main():
    print("=== Stage 1: Seeding Postgres ===")
    user_ids = seed_postgres()           # returns list of ~100K user UUIDs

    print("=== Stage 2: Seeding MongoDB ===")
    film_ids = seed_mongodb()            # returns list of ~10K film ObjectIds (as strings)

    print("=== Stage 3: Seeding Kafka ===")
    seed_kafka(user_ids, film_ids)       # samples from both pools

if __name__ == "__main__":
    main()
```

### Pattern 2: Truncate-First Idempotency for Postgres

**What:** Before inserting, TRUNCATE all three tables with RESTART IDENTITY CASCADE. Fast, unconditional, and avoids ON CONFLICT complexity.

**When to use:** Seed scripts where re-running should produce a clean slate, not appended data.

**Example:**
```python
# Source: PostgreSQL docs (TRUNCATE with RESTART IDENTITY CASCADE)
def seed_postgres():
    conn = psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )
    with conn:
        with conn.cursor() as cur:
            cur.execute("""
                TRUNCATE TABLE payments, subscriptions, users
                RESTART IDENTITY CASCADE
            """)
        # ... then bulk insert
    conn.close()
```

**Note on TRUNCATE order:** Must truncate in FK dependency order (payments and subscriptions before users) OR use CASCADE. CASCADE is simpler.

### Pattern 3: Bulk Insert with psycopg2 execute_values

**What:** `execute_values` sends all rows in a single multi-row INSERT statement per batch. Dramatically faster than executemany or individual INSERTs.

**When to use:** Any bulk load of 1,000+ rows into Postgres.

**Example:**
```python
# Source: psycopg2 extras docs
from psycopg2.extras import execute_values

BATCH_SIZE = 5000

def _insert_batched(cur, sql, rows):
    for i in range(0, len(rows), BATCH_SIZE):
        execute_values(cur, sql, rows[i:i + BATCH_SIZE])

# Usage:
_insert_batched(cur,
    "INSERT INTO users (id, email, name, country, created_at) VALUES %s",
    user_rows
)
```

### Pattern 4: MongoDB Drop-and-Recreate Idempotency

**What:** Call `collection.drop()` before `insert_many()`. Drop is safe even if collection doesn't exist (returns False silently).

**When to use:** Seed scripts for MongoDB collections that must be cleanly re-seeded.

**Example:**
```python
# Source: PyMongo docs
def seed_mongodb():
    client = pymongo.MongoClient(os.environ["MONGO_URI"])
    db = client["streamcinema"]
    films_col = db["films"]

    films_col.drop()   # safe no-op if collection doesn't exist

    with open("/app/films.json") as f:
        films = json.load(f)

    # insert in batches
    BATCH_SIZE = 1000
    for i in range(0, len(films), BATCH_SIZE):
        films_col.insert_many(films[i:i + BATCH_SIZE])

    film_ids = [str(doc["_id"]) for doc in films_col.find({}, {"_id": 1})]
    return film_ids
```

### Pattern 5: confluent-kafka High-Throughput Producer

**What:** Configure Producer with larger batches and linger time. Call `poll(0)` periodically during loop, `flush()` once at end.

**When to use:** Producing 1M+ messages from a batch script.

**Example:**
```python
# Source: Confluent docs — optimize-producer-throughput tutorial
from confluent_kafka import Producer

producer_conf = {
    "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],  # kafka:9092
    "acks": "1",                   # leader ack only — higher throughput, acceptable for seed data
    "linger.ms": "50",             # wait 50ms to fill batches
    "batch.size": "131072",        # 128KB batch (default 16384)
    "compression.type": "lz4",    # reduce network overhead
    "queue.buffering.max.messages": "100000",
}

producer = Producer(producer_conf)

def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")

for i, event in enumerate(events):
    producer.produce(
        topic="view_events",
        value=json.dumps(event).encode("utf-8"),
        callback=delivery_report,
    )
    if i % 10000 == 0:
        producer.poll(0)   # drain delivery callbacks without blocking

producer.flush()  # wait for all in-flight messages before exiting
```

### Pattern 6: docker-compose Profile-Gated Seed Service

**What:** `data-generator` service replaces the Phase 1 stub. Build from `./generators`. Add `depends_on` with `condition: service_healthy` for all three upstream services.

**When to use:** Any service that should only run on demand, not on `docker-compose up`.

**Example:**
```yaml
# Source: docker-compose.yml — replaces current stub
data-generator:
  build: ./generators
  profiles:
    - seed
  depends_on:
    postgres:
      condition: service_healthy
    mongodb:
      condition: service_healthy
    kafka:
      condition: service_healthy
  environment:
    POSTGRES_HOST: postgres
    POSTGRES_DB: ${POSTGRES_DB}
    POSTGRES_USER: ${POSTGRES_USER}
    POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
    MONGO_URI: mongodb://mongodb:27017/?replicaSet=rs0
    KAFKA_BOOTSTRAP_SERVERS: kafka:9092
  restart: "no"
  networks:
    - streamcinema
```

**Critical:** `restart: "no"` prevents the container from looping after it exits.

### Pattern 7: Postgres DDL in 02-seed-schema.sql

**What:** New init SQL file added to `postgres/init/`. Postgres runs all files in `docker-entrypoint-initdb.d/` alphabetically — `02-seed-schema.sql` runs after `01-init.sql`.

**When to use:** Any schema owned by the application layer (not Airflow/Iceberg infra).

**Example:**
```sql
-- postgres/init/02-seed-schema.sql
-- Source: DATA-01 schema spec from REQUIREMENTS.md

\connect streamcinema

CREATE TABLE IF NOT EXISTS users (
    id          UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    email       TEXT        NOT NULL UNIQUE,
    name        TEXT        NOT NULL,
    country     TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS subscriptions (
    id          UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id     UUID        NOT NULL REFERENCES users(id),
    tier        TEXT        NOT NULL,    -- 'free', 'basic', 'premium'
    start_date  DATE        NOT NULL,
    end_date    DATE,
    status      TEXT        NOT NULL     -- 'active', 'cancelled', 'expired'
);

CREATE TABLE IF NOT EXISTS payments (
    id          UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id     UUID        NOT NULL REFERENCES users(id),
    amount      NUMERIC(10,2) NOT NULL,
    currency    TEXT        NOT NULL,
    paid_at     TIMESTAMPTZ NOT NULL,
    status      TEXT        NOT NULL     -- 'completed', 'failed', 'refunded'
);
```

**Critical note:** The database connected to must be `streamcinema` (the `POSTGRES_DB` default from `.env.example`). The `\connect streamcinema` directive ensures the tables land in the right DB, not in `postgres` (the default superuser DB).

### Anti-Patterns to Avoid

- **Row-by-row INSERT in a loop:** 100K individual INSERT statements will take minutes; use `execute_values` with batches of 5,000+.
- **Building IDs from Faker (UUID) then using them as FK refs without re-querying:** If Postgres auto-generates UUIDs on INSERT, seed.py must query back `SELECT id FROM users` to get the actual IDs — or use client-side UUIDs and pass them explicitly in both the INSERT and the FK column. Client-side UUIDs (generated in Python) are simpler.
- **Producing Kafka events before flush() returns:** The container will exit with in-flight messages undelivered. Always call `producer.flush()` before `sys.exit(0)`.
- **Using MongoDB connection string without `?replicaSet=rs0`:** Without the replica set specifier, change streams (needed for Debezium CDC in Phase 3) will fail. Connection URI must always include `replicaSet=rs0`.
- **Binding `POSTGRES_DB` to `postgres` instead of `streamcinema`:** The users/subscriptions/payments tables live in `streamcinema`. The `POSTGRES_DB` env var is `streamcinema` per `.env.example`.

---

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Bulk Postgres inserts | Loop with cursor.execute() | psycopg2 execute_values | 10x+ faster; handles chunking |
| MongoDB bulk insert batching | Manual chunked loops | pymongo insert_many (auto-chunks) | Driver auto-splits at 48MB BSON limit |
| Kafka batching/buffering | Manual deque and batch send | confluent-kafka linger.ms + batch.size | librdkafka handles all batching internally |
| Realistic names/emails/countries | Custom random string generators | Faker | Handles locale, uniqueness seeding, date ranges |
| FK referential consistency | DB-level lookups per event | In-memory list pass-through in seed.py | Avoids N+1 DB queries for 1M events |

**Key insight:** The only custom logic needed is the ID pass-through pattern (return user_ids from Postgres stage, return film_ids from MongoDB stage, sample both in Kafka stage). Everything else is standard library usage.

---

## Common Pitfalls

### Pitfall 1: TRUNCATE Order with Foreign Keys
**What goes wrong:** `TRUNCATE users CASCADE` works but `TRUNCATE users, subscriptions, payments` without CASCADE fails if FK constraints exist from subscriptions/payments back to users.
**Why it happens:** Postgres checks FK constraints even for TRUNCATE unless CASCADE is specified.
**How to avoid:** Use `TRUNCATE payments, subscriptions, users RESTART IDENTITY CASCADE` — list child tables first OR just use CASCADE.
**Warning signs:** `ERROR: cannot truncate a table referenced in a foreign key constraint`

### Pitfall 2: MongoDB Replica Set URI
**What goes wrong:** `pymongo.MongoClient("mongodb://mongodb:27017")` without `replicaSet=rs0` works for writes but change streams (Phase 3) will fail with "The $changeStream stage is only supported on replica sets".
**Why it happens:** `mongo-init` ran `rs.initiate()` making the instance a replica set. The driver must be told to use replica set protocol.
**How to avoid:** Always use `mongodb://mongodb:27017/?replicaSet=rs0` as the connection URI.
**Warning signs:** Phase 3 CDC connector errors about change streams.

### Pitfall 3: Generator Container Exits Before Kafka Flush
**What goes wrong:** Container exits with `restart: "no"` before all 1M messages are delivered, leaving partial data in Kafka.
**Why it happens:** `producer.produce()` is async — it queues messages in librdkafka's internal buffer. If the process exits before `flush()`, buffered messages are lost.
**How to avoid:** Always call `producer.flush()` with no timeout (or generous timeout) as the last statement before the Kafka stage returns.
**Warning signs:** Topic message count lower than expected after `make seed`.

### Pitfall 4: Postgres DB vs Schema Target
**What goes wrong:** `02-seed-schema.sql` creates tables in the `postgres` default database instead of `streamcinema`.
**Why it happens:** `docker-entrypoint-initdb.d/` scripts run as the postgres superuser connected to the `POSTGRES_DB` database by default — but if there's a `\connect` in `01-init.sql`, context may have shifted.
**How to avoid:** Always add `\connect streamcinema` at the top of `02-seed-schema.sql` to be explicit.
**Warning signs:** `psycopg2.errors.UndefinedTable` when seed.py tries to INSERT into users.

### Pitfall 5: Faker Email Uniqueness at Scale
**What goes wrong:** `faker.email()` generates duplicates at ~100K scale because the pool of realistic email domains is limited.
**Why it happens:** Faker doesn't guarantee uniqueness by default.
**How to avoid:** Use `f"{uuid.uuid4().hex[:8]}@{faker.domain_name()}"` or `faker.unique.email()` (Faker's built-in uniqueness guard). For UUID-primary-keyed tables, a unique index on email will surface collisions at INSERT time.
**Warning signs:** `IntegrityError: duplicate key value violates unique constraint "users_email_key"`.

### Pitfall 6: Memory Bloat Building All Rows Before Insert
**What goes wrong:** Building a list of 500K row tuples in memory before the first INSERT causes high memory usage in the `python:3.11-slim` container.
**Why it happens:** Python list of 250K payment dicts is ~150MB+ before serialization.
**How to avoid:** Generate and INSERT in batches — generate 5,000 rows, insert, repeat. Keep only one batch in memory at a time.
**Warning signs:** Container OOMKilled.

### Pitfall 7: depends_on Does Not Wait for Profile Services
**What goes wrong:** `data-generator` `depends_on` on services that are not in the `seed` profile.
**Why it happens:** None — `depends_on` for profile services referencing default services is supported. Default services (postgres, mongodb, kafka) are always running; data-generator just waits for their healthy condition.
**Warning signs:** This is a non-issue as long as default services are already `up`.

---

## Code Examples

Verified patterns from official sources and project context:

### PostgreSQL connection (using env vars matching docker-compose)
```python
# Source: psycopg2 docs + project .env.example
import os
import psycopg2

conn = psycopg2.connect(
    host=os.environ.get("POSTGRES_HOST", "postgres"),
    port=int(os.environ.get("POSTGRES_PORT", 5432)),
    dbname=os.environ.get("POSTGRES_DB", "streamcinema"),
    user=os.environ.get("POSTGRES_USER", "postgres"),
    password=os.environ["POSTGRES_PASSWORD"],
)
```

### UUID generation (client-side, passed into both PK and FK columns)
```python
# Source: standard Python uuid module
import uuid

user_id = str(uuid.uuid4())  # generate in Python, pass to INSERT and to FK references
```

**Note:** Client-side UUID generation is the cleanest approach for seed scripts — the same UUID goes into the `users.id` INSERT and into the `user_ids` list for FK use in subscriptions/payments/Kafka events. No need to query back generated IDs.

### Faker for user data
```python
# Source: Faker docs
from faker import Faker
fake = Faker()

def make_user():
    return (
        str(uuid.uuid4()),   # id
        fake.unique.email(), # email — unique guard
        fake.name(),         # name
        fake.country_code(), # country (2-letter ISO)
        fake.date_time_this_decade(tzinfo=None),  # created_at
    )
```

### Kafka producer for view_events
```python
# Source: Confluent Kafka docs — optimize-producer-throughput
import json, random
from confluent_kafka import Producer

def seed_kafka(user_ids, film_ids):
    producer = Producer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "acks": "1",
        "linger.ms": "50",
        "batch.size": "131072",
        "compression.type": "lz4",
    })

    VIEW_COUNT = 600_000
    RATING_COUNT = 400_000

    for i in range(VIEW_COUNT):
        event = {
            "user_id": random.choice(user_ids),
            "film_id": random.choice(film_ids),
            "timestamp": fake.date_time_this_year().isoformat(),
            "progress_pct": round(random.uniform(0, 100), 1),
            "device": random.choice(["mobile", "desktop", "tv", "tablet"]),
        }
        producer.produce("view_events", json.dumps(event).encode())
        if i % 10_000 == 0:
            producer.poll(0)

    for i in range(RATING_COUNT):
        event = {
            "user_id": random.choice(user_ids),
            "film_id": random.choice(film_ids),
            "stars": random.randint(1, 5),
            "timestamp": fake.date_time_this_year().isoformat(),
        }
        producer.produce("rating_events", json.dumps(event).encode())
        if i % 10_000 == 0:
            producer.poll(0)

    producer.flush()
    print(f"Produced {VIEW_COUNT} view_events and {RATING_COUNT} rating_events")
```

### Dockerfile for generators/
```dockerfile
# Source: project decision D-07; same pattern as streamlit service
FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY seed.py .
COPY films.json .

CMD ["python", "seed.py"]
```

### films.json structure (one document example)
```json
{
  "title": "Inception",
  "genre": ["Sci-Fi", "Thriller"],
  "director": "Christopher Nolan",
  "cast": ["Leonardo DiCaprio", "Joseph Gordon-Levitt", "Ellen Page"],
  "country": "US",
  "year": 2010,
  "duration_min": 148,
  "rating": 8.8,
  "description": "A thief who steals corporate secrets through dream-sharing technology..."
}
```

**Note:** `_id` is NOT included — MongoDB auto-generates ObjectId. The `film_ids` list is populated by querying `find({}, {"_id": 1})` after insert, or by capturing insert results from `insert_many()` result's `inserted_ids`.

### Capturing inserted IDs from PyMongo
```python
# Source: PyMongo docs — insert_many returns InsertManyResult
result = films_col.insert_many(batch)
# result.inserted_ids is a list of ObjectId instances
film_ids = [str(oid) for oid in result.inserted_ids]
# Or query all at end:
film_ids = [str(doc["_id"]) for doc in films_col.find({}, {"_id": 1})]
```

---

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| `executemany()` for bulk Postgres insert | `execute_values()` from psycopg2.extras | psycopg2 2.7+ (2017) | 10x+ throughput improvement |
| kafka-python producer | confluent-kafka (librdkafka) | Project decision 2026 | Better throughput, maintained, no rebalancing bugs |
| pymongo 3.x `bulk_write()` | pymongo 4.x `insert_many()` | pymongo 4.0 (2022) | Simpler API; auto-chunking at BSON limits |
| Faker `fake.email()` | `fake.unique.email()` | Faker 8.x | Built-in uniqueness guard, avoids collision errors |

**Deprecated/outdated:**
- `kafka-python`: Near-unmaintained (STATE.md decision). Do not use.
- `psycopg2.extras.execute_batch()`: Still functional, but `execute_values()` is faster for pure bulk insert.

---

## Open Questions

1. **films.json content source**
   - What we know: D-06 says it can be pre-authored or generated once offline and committed.
   - What's unclear: Whether planner should create a generation script or provide a static JSON. A static JSON is simpler and covers the use case — it's a stable film catalog.
   - Recommendation: Pre-author films.json with ~10K entries as a static file. A Python script that generates it once (offline) and commits the result is the cleanest approach. Include genre, director, cast, country, year, duration_min, rating, description fields per DATA-02.

2. **Postgres UUID generation: client-side vs server-side**
   - What we know: Tables use `DEFAULT gen_random_uuid()` but seed.py generates them in Python to pass as FK refs.
   - What's unclear: Whether to use `DEFAULT gen_random_uuid()` and then query back, or generate UUIDs in Python and always supply them explicitly.
   - Recommendation: Generate UUIDs in Python (`uuid.uuid4()`), supply them in all INSERT statements. This avoids a SELECT-after-INSERT round trip for 100K user_ids, and keeps the code straightforward.

3. **Topic pre-creation dependency**
   - What we know: CDC-03 (Phase 3) says topics should be pre-created. The `view_events` and `rating_events` topics need to exist before seed.py produces to them.
   - What's unclear: Whether Phase 2 should pre-create Kafka topics or depend on auto-create.
   - Recommendation: For Phase 2, rely on Kafka auto-create (enabled by default in apache/kafka). Explicit topic pre-creation belongs to Phase 3 (CDC-03). Document this dependency explicitly so the plan notes that `make seed` must run after Phase 3's topic pre-creation in the full `make setup` flow — OR run seed before connectors since auto-create will handle it.

---

## Validation Architecture

### Test Framework
| Property | Value |
|----------|-------|
| Framework | None detected in repo — no pytest.ini, no tests/ directory |
| Config file | None — Wave 0 task needed |
| Quick run command | `docker exec -i $(docker-compose ps -q postgres) psql -U postgres -d streamcinema -c "SELECT COUNT(*) FROM users"` |
| Full suite command | `make seed` followed by verification queries (see below) |

### Phase Requirements -> Test Map
| Req ID | Behavior | Test Type | Automated Command | File Exists? |
|--------|----------|-----------|-------------------|-------------|
| DATA-01 | Postgres contains rows in users, subscriptions, payments | smoke | `psql -c "SELECT COUNT(*) FROM users; SELECT COUNT(*) FROM subscriptions; SELECT COUNT(*) FROM payments;"` | No test file — manual SQL verification |
| DATA-01 | No duplicate primary keys on second `make seed` | idempotency | Run `make seed` twice; assert row counts match expected, not doubled | Manual |
| DATA-02 | MongoDB films collection contains ~10K documents | smoke | `mongosh streamcinema --eval "db.films.countDocuments()"` | Manual |
| DATA-03 | Kafka view_events and rating_events contain messages | smoke | `kafka-console-consumer --topic view_events --bootstrap-server localhost:9092 --max-messages 5` | Manual |
| DATA-03 | Referential consistency: all user_ids in events exist in Postgres | integrity | SQL: `SELECT COUNT(*) FROM kafka_events WHERE user_id NOT IN (SELECT id FROM users)` — requires events in a queryable form | Manual (verifiable post-Phase 4 when events land in Iceberg) |

**Note:** No automated test framework exists in this repo. Validation for Phase 2 is manual SQL/Kafka queries run after `make seed`. The verifier task in the plan should document exact verification commands.

### Sampling Rate
- **Per task commit:** Run the smoke query for that task's stage (e.g., after Postgres stage: `SELECT COUNT(*) FROM users`)
- **Per wave merge:** Full `make seed` + all three smoke queries
- **Phase gate:** All three success criteria verified before marking phase complete

### Wave 0 Gaps
- No pytest infrastructure exists. Phase 2 is a seed script — unit tests are low value. Verification is integration-level SQL/Kafka commands documented in the plan's verification section.

*(Existing test infrastructure: None — verification via manual commands only)*

---

## Sources

### Primary (HIGH confidence)
- PyPI registry (`pip index versions`) — verified package versions 2026-03-22
- `docker-compose.yml` in repo — service names, network, health checks, existing stub
- `postgres/init/01-init.sql` — existing DB/user structure, target DB name (`streamcinema`)
- `.env.example` — credential env var names: POSTGRES_USER, POSTGRES_DB, POSTGRES_PASSWORD
- `.planning/REQUIREMENTS.md` §DATA-01, §DATA-02, §DATA-03 — column specs, row counts, topic names
- `.planning/phases/02-synthetic-data-generators/02-CONTEXT.md` — all locked decisions

### Secondary (MEDIUM confidence)
- [Confluent Kafka Python docs](https://docs.confluent.io/kafka-clients/python/current/overview.html) — Producer API, flush/poll pattern
- [Confluent optimize-producer-throughput tutorial](https://developer.confluent.io/confluent-tutorials/optimize-producer-throughput/kafka/) — linger.ms, batch.size recommendations
- [PyMongo bulk write docs](https://pymongo.readthedocs.io/en/stable/examples/bulk.html) — insert_many auto-chunking behavior
- [psycopg2 execute_values benchmark](https://naysan.ca/2020/05/16/pandas-to-postgresql-using-psycopg2-bulk-insert-using-execute_values/) — 10x speedup confirmed
- [PostgreSQL TRUNCATE docs](https://www.postgresql.org/docs/current/sql-truncate.html) — CASCADE + RESTART IDENTITY behavior
- [Docker Compose depends_on docs](https://docs.docker.com/compose/how-tos/startup-order/) — service_healthy condition

### Tertiary (LOW confidence)
- Faker scale benchmark (Medium article) — 100K records feasible with chunked generation; 1M+ may be slow without chunking

---

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH — versions verified via `pip index versions` 2026-03-22
- Architecture: HIGH — all patterns derived from official library docs and existing project files
- Pitfalls: HIGH — derived from Postgres FK constraint behavior, MongoDB replica set requirements (confirmed in existing docker-compose.yml), and confluent-kafka async produce semantics
- Validation: MEDIUM — no existing test infrastructure; smoke queries are standard but not automated

**Research date:** 2026-03-22
**Valid until:** 2026-06-22 (stable libraries; confluent-kafka and pymongo release frequently but APIs are stable)
