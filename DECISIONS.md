# DECISIONS — the short version

The one-screen "why this, not that." Full detail is in [DESIGN.md](DESIGN.md).

## The flow (5 steps)

```
Postgres WAL ──(logical replication slot, pgoutput)──▶ Reader
   Reader decodes INSERT/UPDATE/DELETE
        ──▶ Batcher  (collapse to 1 op per row id, last-write-wins)
        ──▶ MongoSink (one bulkWrite: upsert / $set / soft-delete)
        ──▶ save LSN checkpoint, THEN tell Postgres "done" (advance slot)
```

1. **Snapshot first:** create the slot (pins WAL), copy existing rows to Mongo, then stream.
2. **Stream:** decode changes, batch them, write to Mongo.
3. **Order of saving:** write data → save offset → acknowledge. (Crash = replay one batch.)
4. **Idempotent:** every write is keyed on `_id`, so replaying a batch changes nothing.
5. **Back-pressure:** Mongo slow → stream pauses → changes pile up in Postgres WAL (durable), not memory.

## Why this, not that

| Decision | Why this | Why not the alternative |
|---|---|---|
| **Logical replication (read the WAL)** | ~zero load on the source, exact order, built-in resume point | **Triggers** double the write load under stress; **polling** can't see DELETEs |
| **pgoutput plugin** | binary = cheapest to parse on one thread; sends column info for free | **wal2json** is heavier JSON and can't stream big transactions |
| **Build it (no Debezium)** | the brief grades *reasoning* and penalizes black-box tools | a connector means explaining someone else's config in the interview |
| **Node.js** | the language I can defend live; I/O-bound work suits it; fast enough (~38k ops/s ceiling vs ~5.6k target) | Go/Python = a new language to defend under pressure for no real gain here |
| **In-process batch (no Kafka)** | the WAL *is* already a durable replayable buffer | a broker just duplicates that guarantee + adds ops weight |
| **Idempotent `_id` upserts** | makes replay-after-crash a no-op → at-least-once is safe | exactly-once delivery doesn't exist in real CDC |
| **Save offset, then ack (in that order)** | a crash replays at most one batch; never skips data | ack-first could advance the slot past un-applied rows = loss |
| **Unordered `bulkWrite`** | the batch has ≤1 op per row id, so order between rows doesn't matter → faster | ordered bulk stops on first error and is slower |
| **Soft-delete (`_deleted:true`)** | idempotent on replay, auditable, easy to test | hard-delete is harder to verify and not replay-safe |
| **Snapshot = slot-first + replay overlap** | simple and lossless; idempotent upserts absorb any overlap | `EXPORT_SNAPSHOT` isn't exposed by the library and is more fragile |
| **`w=1` write concern** | a lost write is just re-applied on replay; lower latency | `w=majority` adds latency; only needed for stricter durability |
| **Schema change → withhold until `schema-sync`** | matches Airbyte: detect drift, wait for the operator | auto-adding columns is the surprise behavior the brief forbids |

## Tuning knobs that matter

- `BATCH_SIZE` (1000) — bigger = more throughput, slightly more lag. The main lever.
- `FLUSH_INTERVAL_MS` (200) — freshness when traffic is light.
- `MONGO_WRITE_CONCERN` (1) — set `majority` for stricter durability (slower).

## Honest limits (so nothing is oversold)

- Single-threaded writer caps at ~38k ops/s → for 10× load, shard writers by row-id hash.
- Timestamp parity is to the millisecond (BSON `Date`), not microsecond.
- A reader can briefly see half of a big transaction in Mongo (allowed — staleness budget).
- `w=1`: if the Mongo node loses an un-synced write after we acked, that's a real gap → use `majority`.
