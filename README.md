# Custom CDC Pipeline: PostgreSQL → MongoDB

A from-scratch Change Data Capture pipeline that snapshots two related PostgreSQL
tables into MongoDB, then streams every `INSERT`/`UPDATE`/`DELETE` in near-real-time
using **PostgreSQL logical replication (pgoutput)**. Built in Node.js, no off-the-shelf
CDC tool. Resilient under load: it may lag, but it never loses events or crashes, and
it self-heals.

See **[DESIGN.md](DESIGN.md)** for architecture, data flow, failure modes, measured
lag numbers, the tuning guide, and the 10× analysis.

## Architecture (one command)

```
docker compose up        # starts Postgres (wal_level=logical) + MongoDB + the pipeline
```

`docker compose up` brings up all three services. On first start the pipeline creates a
replication slot, snapshots both tables into Mongo, then switches to streaming.

## Prerequisites

- Docker + Docker Compose
- Node.js ≥ 20 on the host (only to run the correctness suite and, optionally, the
  seed/load scripts directly)
- Host ports **5433** (Postgres) and **27018** (Mongo) are published for host-run
  scripts/tests. Inside the compose network the services use the standard 5432/27017.

## Quick start (end to end)

The initial snapshot captures whatever already exists, so **seed before the pipeline’s
first start**:

```bash
# 1. start the databases
docker compose up -d postgres mongo

# 2. seed 500k orders + ~1.75M order_items (one command)
docker compose run --rm seed node seed/seed.js --orders=500000

# 3. start the pipeline — it snapshots the seeded data, then streams
docker compose up -d pipeline
docker compose logs -f pipeline        # watch snapshot progress + lag metrics

# 4. run the correctness suite (on the host — it restarts the pipeline for T6)
npm install
npm test

# 5. run the load simulation
docker compose run --rm load node load/load_test.js --duration 120
```

> `docker compose up` (no service) brings up all three services in one command as required.
> On a fresh database, bring the pipeline up *after* seeding so the initial snapshot
> captures the seed. If the pipeline first starts against an empty DB, seeded rows still
> arrive — they just stream in as INSERTs instead of via the (faster) snapshot.

## See the data flow (verify it works)

Watch Postgres (source) and MongoDB (destination) stay in sync — from quickest to most hands-on.

### A. One-command yes/no
```bash
npm install && npm test          # inserts/updates/deletes and asserts each propagated -> "10/10 tests passed"
```

### B. Live counter — watch both tables move together
```bash
# terminal 1: refreshes once a second -> "PG orders: N | Mongo orders: N | diff: 0"
npm run watch
# terminal 2: drive changes
docker compose run --rm load node load/load_test.js --duration 30
```
Both counts climb together; `diff` stays ~0 and returns to exactly 0 when load stops. `Ctrl-C` to stop the watch.

### C. Manual — change a row in Postgres, see it in MongoDB
Open two shells:
```bash
npm run psql      # interactive SQL on the SOURCE (orders / order_items)
npm run mongo     # interactive MongoDB shell on the DESTINATION
```
In the **psql** shell, run DML and note the returned id:
```sql
INSERT INTO orders (customer_email,status,total_amount,is_priority)
  VALUES ('me@test','pending',5.00,true) RETURNING order_id;   -- say it returns 42
UPDATE orders SET status='shipped', total_amount=99.99 WHERE order_id=42;
DELETE FROM orders WHERE order_id=42;
```
In the **mongo** shell, query the same id after each step (changes land in ~1s):
```js
db.orders.findOne({_id:42})            // appears after INSERT — typed: Long / Decimal128 / Date
db.orders.findOne({_id:42}).status     // 'shipped' after UPDATE (partial $set, other fields untouched)
db.orders.findOne({_id:42})            // _deleted:true + _deleted_at after DELETE (soft delete)
```
Tip — watch the source live instead of re-querying, inside psql: `SELECT count(*), max(order_id) FROM orders \watch 1`

### D. Prefer a GUI? (TablePlus + MongoDB Compass)
Connect both clients to the **host-mapped ports** (not the standard 5432/27017 — those are
remapped to avoid clashing with any local Postgres/Mongo you already run).

**TablePlus → Postgres (source):** New connection → PostgreSQL:

| Field | Value |
|---|---|
| Host | `127.0.0.1` |
| Port | **`5433`** |
| User | `cdc` |
| Password | `cdc` |
| Database | `shop` |
| SSL mode | OFF (not required) |

Test → Connect → open the `public` schema → tables **`orders`** and **`order_items`**.

**MongoDB Compass → Mongo (destination):** connection string:
```
mongodb://localhost:27018
```
Connect → database **`shop`** → collections `orders`, `order_items` (data) plus `_cdc_state`
(saved offset) and `_cdc_schema` (approved columns).

**Watch a change flow, side by side:**
1. TablePlus SQL editor:
   ```sql
   INSERT INTO orders (customer_email,status,total_amount,is_priority)
     VALUES ('gui@test','pending',12.34,true) RETURNING order_id;   -- note the id, e.g. 690001
   ```
2. Compass → `orders` → filter `{ _id: 690001 }` → **Find** → the doc appears in ~1s
   (`total_amount` as `Decimal128`, timestamps as `Date`, `_id` as `Long`).
3. TablePlus: `UPDATE orders SET status='shipped' WHERE order_id=690001;` → re-Find in Compass → `status` is `shipped`.
4. TablePlus: `DELETE FROM orders WHERE order_id=690001;` → re-Find → the doc now has **`_deleted: true`** + `_deleted_at`.

You can also edit/delete rows directly in TablePlus's grid (it generates the UPDATE/DELETE)
and watch Compass follow. Under a load run (`docker compose run --rm load node load/load_test.js --duration 30`),
hit refresh (⌘R) in both — counts climb together; sort `orders` by `_id` descending in Compass
to see new rows stream in. To see only "live" rows in Compass (matching the Postgres count),
filter `{ _deleted: { $ne: true } }`.

> **`docker compose` vs `docker exec`:** `docker compose …`/`npm run …` only work **inside** the project folder. From any other directory, address the containers by name instead — e.g. `docker exec cdc_postgres psql -U cdc -d shop` or `docker exec cdc_mongo mongosh shop`.

### E. HTTP API (Postman / curl)
A tiny local demo server lets you drive the source and read the destination over HTTP.
> Note: this is a **local testing convenience**, not part of the pipeline — the assignment is backend-only (no UI). It just wraps psql/mongosh in endpoints.

```bash
docker compose up -d            # stack must be running
npm run api                     # http://localhost:4545  (override with API_PORT=...)
```

| Method & path | Does |
|---|---|
| `GET /health` | liveness |
| `GET /counts` | PG vs Mongo counts for both tables + `inSync` |
| `GET /status` | replication slot lag + persisted checkpoint |
| `POST /orders` | insert an order in Postgres |
| `GET /orders/:id` | read the **same row from both** PG and Mongo, side by side |
| `PATCH /orders/:id` | update an order (partial `$set`) |
| `DELETE /orders/:id` | delete in PG → soft-delete in Mongo |
| `POST /orders/:id/items` | insert a child `order_item` (FK demo) |

Full lifecycle with curl — create, watch it appear in Mongo, update, delete:
```bash
# create (note the returned order_id, e.g. 689527)
curl -s -X POST http://localhost:4545/orders \
  -H 'Content-Type: application/json' \
  -d '{"customer_email":"postman@you.com","status":"pending","total_amount":12.34,"is_priority":true}'

# read the SAME row from both DBs — "inSync": true once it propagates (~1s)
curl -s http://localhost:4545/orders/689527

# update — re-GET to see status/amount change in Mongo
curl -s -X PATCH http://localhost:4545/orders/689527 \
  -H 'Content-Type: application/json' -d '{"status":"shipped","total_amount":99.99}'

# delete — re-GET to see "_deleted": true in Mongo (Postgres row is gone)
curl -s -X DELETE http://localhost:4545/orders/689527

# counts + slot lag
curl -s http://localhost:4545/counts
curl -s http://localhost:4545/status
```
In Postman: `POST http://localhost:4545/orders` with a raw-JSON body, then `GET http://localhost:4545/orders/{{id}}` and watch `mongo` fill in and `inSync` flip to `true`.

## Components & commands

| Command | What it does |
|---|---|
| `docker compose up -d` | Postgres + MongoDB + pipeline |
| `docker compose run --rm seed node seed/seed.js [--orders=N]` | COPY-based seed (default 500k orders) |
| `docker compose run --rm load node load/load_test.js [--duration S --insert-rate R --update-rate R --delete-rate R]` | Load simulation + summary |
| `npm test` (host) | Correctness suite T1–T10, prints PASS/FAIL + `X/10` |
| `npm run watch` | Live PG-vs-Mongo `orders` counter (verify sync in real time) |
| `npm run psql` | Interactive SQL shell on the source (`orders` / `order_items`) |
| `npm run mongo` | Interactive MongoDB shell on the destination |
| `npm run api` | Local HTTP demo API on `:4545` for curl/Postman (dev convenience) |
| `docker compose exec pipeline node src/index.js schema-sync` | Propagate a PG schema change to Mongo + backfill |
| `docker compose exec pipeline node src/index.js status` | Slot position, WAL lag, Mongo counts |

### Seed

`seed/seed.js` truncates and reloads the source tables via `COPY` (≈20s for 500k+1.75M
rows). `--orders=N` sets the order count; items are 2–5 per order.

### Load simulation

`load/load_test.js` drives a continuous mixed workload and prints a summary
(total ops, ops/sec per type, errors). Defaults: insert 4000/s, update 1500/s,
delete 300/s. DELETEs target `order_items` (leaf rows) to avoid FK-dependent deletes.

### Correctness tests (run on the host)

```bash
npm install
npm test          # node tests/run_correctness.js
```

The suite runs against the live stack and is deterministic (each test creates and
asserts on its own fresh rows). **T6 restarts the pipeline container**, which is why the
suite runs on the host rather than inside a container.

| Test | Verifies |
|---|---|
| T1 | INSERT propagation |
| T2 | UPDATE propagation (partial `$set`) |
| T3 | DELETE propagation (soft-delete) |
| T4 | 10k-row single-transaction count consistency |
| T5 | Type-aware field parity on 100 random rows/table (timestamps to ms precision) |
| T6 | Restart idempotency (kill + restart mid-stream; no loss/dupes) |
| T7 | Schema change: new column withheld until sync (bonus) |
| T8 | Schema sync: backfill + resume replicating the new column (bonus) |
| T9 | Replication lag stays under SLO (5s) at 2× load (bonus) |
| T10 | Snapshot completeness (Mongo count == PG count) |

## Schema change workflow (assignment 4.4)

```bash
docker compose exec postgres psql -U cdc -d shop -c "ALTER TABLE orders ADD COLUMN promo_code TEXT;"
# new column does NOT appear in Mongo yet (logged as schema drift)
docker compose exec pipeline node src/index.js schema-sync
# now: existing Mongo docs null-filled for promo_code; new writes carry real values
```

## Configuration / tuning knobs

All knobs are env vars (see `.env.example`); change them live and restart the pipeline.

| Var | Default | Purpose |
|---|---|---|
| `BATCH_SIZE` | 1000 | max events per Mongo `bulkWrite` |
| `FLUSH_INTERVAL_MS` | 200 | flush a partial batch after this long (freshness knob) |
| `MONGO_WRITE_CONCERN` | 1 | `w=1` (or `majority`) |
| `MONGO_POOL_SIZE` | 10 | Mongo connection pool |
| `SNAPSHOT_CHUNK_SIZE` | 10000 | rows per snapshot page |
| `METRICS_INTERVAL_MS` | 5000 | lag/throughput print + schema reload cadence |

Postgres logical-replication knobs (`logical_decoding_work_mem`, `max_slot_wal_keep_size`,
`wal_level`) are set in `docker-compose.yml`. See DESIGN.md §7.4 for the full guide.

## Project layout

```
docker-compose.yml      PG (wal_level=logical) + Mongo + pipeline + seed/load/tests
db/init/01_schema.sql   orders + order_items, FK, enum, publication
src/                    pipeline.js (orchestrator) · batcher.js (LWW batching) ·
                        mongo.js (sink) · snapshot.js · replication.js (slot) ·
                        pgtypes.js (type map) · schema_sync.js · index.js (CLI) ·
                        config.js · cli.js (arg/sleep) · logger.js
seed/seed.js            COPY-based seed
load/load_test.js       load simulation
tests/                  run_correctness.js + helpers.js  (T1–T10)
tools/api.js            local HTTP demo API for curl/Postman (dev convenience)
scripts/watch.sh        live PG-vs-Mongo counter
docs/load-evidence.md   captured load-test measurements
DESIGN.md               design document
```
