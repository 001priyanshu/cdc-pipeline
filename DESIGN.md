# DESIGN — PostgreSQL → MongoDB CDC Pipeline

## 0. Summary

A single Node.js service consumes one PostgreSQL **logical replication slot** (pgoutput
plugin) and applies changes to MongoDB as **idempotent, `_id`-keyed, batched upserts**.
Delivery is **at-least-once + idempotent writes = effectively-once state convergence**.
The replication offset (LSN) is persisted and confirmed to Postgres only *after* the
Mongo write succeeds, so a crash replays at most one batch and replay is a no-op.
Back-pressure comes from pausing the stream when the writer is slow, which lets WAL
accumulate durably in Postgres rather than in memory.

Measured: at the assignment’s target load (~5,600 ops/s) lag is **≤ 0.2s**; the pipeline
sustains **~38,000 ops/s** before lag grows unbounded; failure is **soft and self-healing**
with **zero data loss** (see §7.3 and [docs/load-evidence.md](docs/load-evidence.md)).

---

## 7.1 Architecture diagram

```
                        ┌──────────────────────────── pipeline (Node.js) ─────────────────────────────┐
                        │                                                                              │
 ┌───────────────┐      │  ┌────────────┐   ChangeEvent    ┌──────────┐  collapsed    ┌────────────┐  │
 │  PostgreSQL    │      │  │  Stream    │   {table,op,id,  │ Batcher  │  bulk ops     │ Mongo Sink │  │     ┌───────────┐
 │                │ pgoutput │ reader     │──fields,lsn,──▶ │ (Map by  │──(upsert /───▶│ bulkWrite  │──┼────▶│  MongoDB  │
 │  WAL ──▶ slot  │═══════▶│  (pg-logical │   commitTime}   │  pk, LWW)│   $set /      │ unordered  │  │ BSON│ orders    │
 │  "cdc_slot"    │ binary │  replication)│                 └────┬─────┘   softdelete) └─────┬──────┘  │     │ order_items│
 │                │◀───────│            │                       │                           │         │     │ _cdc_state │
 │  confirmed_    │ standby│  back-pressure: stream.pause()     │ flush trigger:            │         │     │ _cdc_schema│
 │  flush_lsn     │ status │  while a flush is in flight        │ size≥BATCH or every       │         │     └───────────┘
 └───────────────┘ (LSN)  │                                     │ FLUSH_INTERVAL_MS         ▼         │
        ▲                 │                                          checkpoint {lsn} ──▶ _cdc_state  │
        │  keyset-paginated│  ┌────────────┐  keyset pages  ┌──────────────┐                          │
        └──SELECT (snapshot┼─▶│ Snapshotter│──SELECT *────▶ │ rowToDoc +   │──replaceOne upsert──────▶ (orders/order_items)
        │   phase only)    │  └────────────┘                │ type mapping │                          │
                          └──────────────────────────────────────────────────────────────────────────┘

 Arrow data formats:
   PG → reader        : pgoutput binary logical-replication protocol (typed Begin/Insert/Update/Delete/Relation/Commit)
   reader → batcher    : ChangeEvent objects {table, op, id(BSON), fields(BSON), lsn, commitTimeMs}
   batcher → sink      : MongoDB bulkWrite ops (replaceOne / updateOne $set / soft-delete), unordered
   sink → checkpoint    : {lsn, commitTimeMs} document in _cdc_state
   pipeline → PG        : standby status message confirming flushed LSN (advances slot)
   snapshot path        : keyset-paginated SELECT * → replaceOne upserts (COPY is used by the seed, not here)
```

Type mapping (PG → BSON, applied on both snapshot and stream paths):
`bigint → Long`, `numeric → Decimal128`, `timestamptz → Date`, `boolean → Boolean`,
`integer → Number`, `text/enum/uuid → String`. This is what makes field-level parity
(test T5) hold. `bigint` is delivered by node-postgres as a *string* and converted with
`Long.fromString`, so IDs above 2^53 round-trip without precision loss. Caveat: PG
`timestamptz` has microsecond resolution while BSON `Date` is millisecond, so timestamp
parity is to the millisecond (well within the staleness budget; noted in §7.6).

---

## 7.2 How the pipeline works

### Step-by-step: committed PG transaction → Mongo document
1. A transaction commits in Postgres; its row changes are written to the WAL.
2. The logical decoder (pgoutput) decodes WAL for the slot `cdc_slot`, filtered by the
   publication `cdc_pub` (only `orders` + `order_items`), and streams typed messages.
3. The stream reader (`pg-logical-replication`, flowControl on) hands each message to the
   pipeline. `begin` records the transaction commit time; `relation` is checked for schema
   drift; `insert/update/delete` become `ChangeEvent`s.
4. Each event is converted with the type map and added to an in-memory batch keyed by
   `table:pk` (**last-write-wins collapse** — at most one op per key per flush).
5. A flush fires when the batch reaches `BATCH_SIZE` **or** every `FLUSH_INTERVAL_MS`.
   On flush the batch is grouped by table and applied **parents (orders) before children
   (order_items)** as **unordered `bulkWrite`** ops:
   - INSERT → `replaceOne({_id}, doc, upsert)`
   - UPDATE → `updateOne({_id}, {$set: fields}, upsert)` — partial update, not full replace
   - DELETE → `updateOne({_id}, {$set:{_deleted:true,_deleted_at}}, upsert)` — soft delete
   - TRUNCATE → `deleteMany({})` on the affected collection(s) — the destination
     equivalent of a PG truncate (so re-seeding the source clears Mongo rather than
     leaving orphans).
6. After the Mongo write succeeds, the pipeline persists `{lsn}` to `_cdc_state`, **then**
   sends a standby status confirming that LSN to Postgres (advancing the slot).

The source-decode, batching, and sink-write concerns are three separate units:
`Pipeline` (orchestration + pgoutput decode) → `Batcher` (the last-write-wins Map) →
`MongoSink` (the Mongo operator vocabulary). The pipeline core never names a Mongo
operator, so the sink is swappable.

### How the replication offset is tracked & persisted across restarts
The authoritative cursor is the **slot’s `confirmed_flush_lsn`** on the Postgres side,
which we only advance (via `acknowledge`) *after* a batch is durably in Mongo. We also
mirror the last applied LSN into `_cdc_state` for observability and resume logging. On
restart we `START_REPLICATION` from `0/0`, which makes Postgres resume from
`confirmed_flush_lsn`. Anything applied-but-not-confirmed before a crash is re-sent and
absorbed by idempotent upserts (test T6).

During idle / irrelevant-write periods we also advance the slot on keepalives, but only
when the batch is empty (everything delivered is durably applied) and only up to the
keepalive’s LSN. That LSN is the walsender’s *sent* position, never ahead of unsent
relevant changes — so this trims WAL without risking loss. Empirically confirmed: **zero
data loss across 11 hard `SIGKILL`s under sustained load**, exact count parity every time.

### Snapshot → stream handoff without losing events
1. **Create the slot first.** `pg_create_logical_replication_slot` pins a consistent
   point; from that LSN onward all WAL is retained.
2. **Snapshot** both tables (keyset-paginated `SELECT *` → upserts), with progress logged.
3. **Stream** from the slot. Any change made *during* the snapshot window is in the
   retained WAL and is replayed on stream start; because all writes are idempotent
   `_id`-keyed upserts, replayed/overlapping rows converge to the correct state. No
   reconciliation pass is needed.

### Why logical replication (and pgoutput) over the alternatives
- **vs. trigger/outbox:** triggers double the write load on the source exactly under the
  stress we are evaluated on. Logical decoding reads the WAL Postgres already writes —
  near-zero source overhead, exact commit ordering, and a built-in resume cursor.
- **vs. timestamp polling:** cannot observe DELETEs or intermediate states; fails the brief.
- **vs. wal2json:** wal2json has no `streaming=on` support, so large transactions must
  spill to disk during decode; pgoutput is binary (cheapest to parse on a single Node
  thread) and carries column metadata in `relation` messages, which makes schema-drift
  detection free.
- **vs. Debezium/Airbyte/etc.:** the brief penalizes black-box CDC tools and rewards being
  able to explain every knob. A small custom service is fully explainable and is more than
  fast enough at this scale (a single slot sustains far above our target).

---

## 7.3 Staleness & resilience analysis

All numbers are from Docker Compose on one laptop; full excerpts in
[docs/load-evidence.md](docs/load-evidence.md).

| Scenario | Input rate | Pipeline apply rate | Lag (time / WAL) | Result |
|---|---|---|---|---|
| Baseline / target | 5,598 ops/s | ~5,600 ops/s (keeps pace) | **0.0–0.2s / <0.3MB** | 0 errors, exact parity |
| Single-gen overload | 26,475 ops/s | ~26,000 ops/s (keeps pace) | **0.0s / <0.4MB** | generator is the limiter, not the pipeline |
| Dual-gen overload | ~51,800 ops/s | ~38,000 ops/s (can’t keep up) | grows 1.2s→10.9s / 34→449MB | **soft fail**, then full self-heal, **0 loss** |

- **Measured replication lag:** baseline ≤ 0.2s; under 2× target load the correctness
  test T9 measured a max end-to-end sentinel lag of **0.11s** (SLO = 5s).
- **Max sustainable throughput:** **~38,000–40,000 ops/s.** Below it, lag stays
  sub-second; above it, lag and retained WAL grow without bound.
- **Hard or soft under overload?** Soft. At ~1.9× the apply ceiling the pipeline never
  crashed, errored, or lost an event — lag and WAL grew, then drained completely to
  `lag_time=0.0s / wal_lag=0.00MB` once load dropped. Post-overload count parity was
  exact (1,628,801 / 4,749,459 on both sides).
- **Bottleneck:** the **writer**. During overload `cur_lsn` (decode) races ahead while
  `ack_lsn` (apply) trails — the reader/decoder keeps up; the single-threaded Mongo
  `bulkWrite` apply path is the cap.

### What I would change to handle 10× current load (~55–75k ops/s)
1. **Shard the apply path by primary-key hash** across `worker_threads`/processes so
   multiple writers run in parallel (preserves per-document ordering, drops global order).
2. **Insert a partitioned durable transport** (Kafka-class) between one reader and N
   writers — at 10× a broker’s partitioning earns its operational cost (at 1× it would
   only duplicate the guarantee the WAL already provides).
3. **Keep a single replication slot** (each extra slot independently re-decodes the whole
   WAL); optimize the consumer instead. The single slot's decoder had clear headroom at
   our ceiling (under overload `cur_lsn` raced hundreds of MB ahead of `ack_lsn`, i.e. the
   decoder was outpacing the writer) — so decode is not the 1× limit, though its true
   ceiling was inferred from that divergence, not measured against an unconstrained sink.
4. **Deliberate durability choice:** `w=1` + replay, or transaction-batched `w=majority`
   so only the commit waits for majority.
5. **Promote WAL/spill metrics to alerts:** `restart_lsn` distance and
   `spill_bytes`/`spill_count` become paging signals, not log lines.

---

## 7.4 Tuning guide

| Parameter | Default | Used | Observed effect |
|---|---|---|---|
| `BATCH_SIZE` (events/bulkWrite) | 1000 | 1000 | The #1 throughput knob. Batching amortizes the Mongo round-trip — ~5,600 ops/s flow as ~6 bulkWrites/s, not 5,600 writes/s. Larger → higher throughput, slightly higher per-event latency. |
| `FLUSH_INTERVAL_MS` | 200 | 200 | Freshness floor when load is light: a partial batch is flushed at least this often. Lower → fresher under trickle load, more tiny writes; higher → fewer writes, more idle lag. |
| `MONGO_WRITE_CONCERN` | `w=1` | `w=1` | `w=1` is correct here because a rolled-back write is re-applied on replay. `majority` adds replication-wait latency per batch; only needed for stricter durability. |
| `MONGO_POOL_SIZE` | 10 | 10 | Flushes are serialized (one chain), so 10 is ample; raising it had no effect at these rates. |
| `SNAPSHOT_CHUNK_SIZE` (rows/page) | 10000 | 10000 | Snapshot speed vs memory/round-trips. 10k snapshotted 2.25M rows in ~35s. |
| `logical_decoding_work_mem` (PG) | 64MB | **256MB** | Transactions whose decoded size exceeds this **spill to `pg_replslot` files** — a primary lag cause under big DML. Raised to keep the 10k-row T4 transaction in memory. |
| `max_slot_wal_keep_size` (PG) | -1 | **4GB** | Caps WAL retained for a stalled slot; bounds the slot-bloat failure mode (crossing it invalidates the slot → re-snapshot). |
| `METRICS_INTERVAL_MS` | 5000 | 5000 | Also the cadence at which the pipeline reloads the approved schema (so a `schema-sync` is picked up within one tick). |

**Co-tuned:** `BATCH_SIZE` × `MONGO_POOL_SIZE` (large batches make a big pool pointless,
since flushes are serialized) and `FLUSH_INTERVAL_MS` × `BATCH_SIZE` (the flush timer only
matters when batches don’t fill within the interval). `logical_decoding_work_mem` should
rise with expected single-transaction size.

**On the brief’s tuning categories:** *source read* — capture is **push-based logical
decoding**, so there is no read-poll interval or read batch size to tune; the source-side
knobs are the WAL/decode ones above (`logical_decoding_work_mem`, `max_slot_wal_keep_size`)
plus `SNAPSHOT_CHUNK_SIZE` for the snapshot read. *Transport / back-pressure* — there is no
separate queue knob: back-pressure is the library’s `flowControl` (the stream pauses while
a flush runs). There is no application-level bounded queue: when the handler blocks, the
library pauses the TCP socket, so Postgres' WAL is the real buffer and the in-memory
working set is roughly one `BATCH_SIZE` of events plus whatever the socket buffered before
the pause. Process memory is therefore empirically flat (RSS ~220 MiB while the slot
retains hundreds of MB under overload), bounded by socket-pause + WAL rather than a hard
queue cap. *Destination write* — `BATCH_SIZE`, `MONGO_WRITE_CONCERN`,
`MONGO_POOL_SIZE` above.

---

## 7.5 Failure modes

1. **Pipeline crash mid-batch.** On restart, Postgres resumes from the slot’s
   `confirmed_flush_lsn` (only advanced after a durable Mongo write). Events applied but
   not yet confirmed are re-sent; idempotent `_id`-keyed upserts make replay a no-op.
   *Verified by T6 (kill + restart mid-stream) and by an 11×-`SIGKILL`-under-load chaos
   run — exact count parity, no dupes, every time.* Process supervision is the
   orchestrator’s job: `restart: always` recovers a genuine crash (a non-zero exit the
   operator didn’t initiate). Note `docker kill`/`docker stop` are *operator-initiated*
   and, per Docker semantics, suppress the restart policy until the daemon restarts —
   recover those with `docker compose up -d pipeline` (no data is lost; it resumes from
   the checkpoint).
2. **MongoDB write failure (timeout / duplicate key).** `ordered:false` bulk writes report
   per-op errors and continue; a duplicate-key on replay is a no-op (the row is already
   correct). A failed flush is not acknowledged, so the slot doesn’t advance and the batch
   replays — no event is lost. The reader back-pressures while the writer retries.
3. **WAL / replication-slot bloat.** A stalled or slow consumer makes the slot retain WAL.
   Bounded by `max_slot_wal_keep_size` (4GB) and surfaced via `restart_lsn` distance. We
   also advance the slot on keepalives once caught up, so **idle/irrelevant WAL (e.g.
   autovacuum) is trimmed** rather than accumulating — a bug found and fixed during load
   testing (idle retention went from growing-unbounded to ~0 after a checkpoint). If the
   cap is ever crossed the slot is invalidated; recovery is a deliberate re-snapshot.
4. **Postgres restart / replication connection drop.** The stream errors; the pipeline
   reconnects in a loop and resumes from the slot. No manual intervention.
5. **Schema change not yet synced.** Rows written after `ALTER TABLE ADD COLUMN` have the
   new column **stripped and logged as drift** until an operator runs `schema-sync`; the
   pipeline never crashes on DDL. *Verified by T7/T8.*

---

## 7.6 Trade-offs & what I would do differently

### Why this approach
Logical replication + a small custom consumer maximizes the two things the brief weights
most (correctness + resilience) while keeping every decision explainable. Node.js was
chosen because the pipeline is I/O-bound (socket read → batched Mongo write), its async
model gives back-pressure naturally, and it is fully sufficient at this scale (it sustained
~38k ops/s before lagging, ~7× the target).

### Known gaps / shortcuts (time-boxed)
- **Single-threaded apply** caps sustainable throughput at ~38k ops/s. Fine here; the 10×
  path is sharded writers (§7.3).
- **UPDATE `$set`s all replicated columns**, not a minimal changed-column diff. A true diff
  would need `REPLICA IDENTITY FULL` (the old row image), which inflates WAL on every
  update — deliberately avoided. The result is still a partial update (no document replace).
- **No streaming of in-progress transactions** (the library doesn’t request it), so a very
  large single transaction can spill to disk during decode; mitigated with
  `logical_decoding_work_mem=256MB`.
- **`pg-logical-replication`** is a small dependency (its v3 is deprecated; we pin the
  stable v2.5.0). A production build might decode pgoutput directly to remove the dep.
- **No TOAST handling** needed for this schema (no large text/bytea); with TOAST columns,
  unchanged values arrive as placeholders and would need special handling.
- **Timestamp parity is millisecond-precision** (BSON `Date`), while PG `timestamptz` is
  microsecond — sub-ms is truncated. Within the staleness budget; full fidelity would mean
  storing the raw string.
- **A row created *and* deleted within the same flush window** collapses (last-write-wins)
  to a soft-delete upsert, leaving an `_id`+`_deleted` tombstone for a row that never
  logically materialized downstream. It’s filtered out of live counts and is idempotent, so
  parity holds; a stricter variant would `deleteOne` (no upsert) in that case.
- **Snapshot pagination assumes an integer/bigint PK.** The keyset pager casts the cursor
  to `::bigint` (`snapshot.js`), so although the type map handles UUID/text values on the
  *stream* path, an actual UUID/text **primary key** would break the snapshot. Our schema
  uses `BIGSERIAL` PKs, so this is a scoped assumption, not a live bug — generalizing it
  means making the keyset cursor PK-type-aware.
- **The slot is advanced at message-LSN granularity, not transaction-commit boundaries.** A
  size-triggered flush can ack an LSN that falls inside an already-committed transaction.
  This is safe because non-streaming pgoutput only ever decodes *committed* transactions and
  delivers them in order, so a resume re-sends the remainder of that transaction and
  idempotent upserts absorb it — but it does mean PG transaction atomicity is **not**
  preserved downstream (a reader can briefly observe a partially-applied transaction in
  Mongo, within the staleness budget). Whole-transaction flushing would fix it at a
  throughput cost.

### What a production-grade version looks like
- Reader and writers split across processes with a partitioned durable log between them;
  writers sharded by PK hash for parallel apply with per-key ordering.
- Prometheus metrics (lag, WAL retention, spill) with alerting; structured logs.
- Multiple publications/tables with FK-aware topological apply ordering generalized.
- Automated slot-health watchdog and a one-command re-snapshot runbook for slot
  invalidation.
- Schema sync wired to a change-approval workflow (the current command is the primitive).
