'use strict';

// The CDC pipeline: create slot -> snapshot -> stream pgoutput changes into
// Mongo with batched, idempotent, FK-ordered writes and checkpoint-after-ack.
//
// Delivery model (assignment 4.3): at-least-once + idempotent upserts.
//   per batch:  write data to Mongo  ->  persist checkpoint  ->  acknowledge LSN
// A crash between any two steps replays the batch on restart; idempotent
// upserts make replay a no-op. Back-pressure is provided by the library's
// flowControl (the stream pauses while our async handler runs), so when Mongo
// is slow the WAL accumulates durably in Postgres instead of in memory.

const { Client } = require('pg');
const { LogicalReplicationService, PgoutputPlugin } = require('pg-logical-replication');
const { MongoSink } = require('./mongo');
const { runSnapshot } = require('./snapshot');
const { loadSchema, rowToDoc, toBson, lsnToBigInt, commitTimeToMs } = require('./pgtypes');
const { slotExists, createSlot, currentWalLsn, slotInfo } = require('./replication');
const log = require('./logger');

const ZERO_LSN = '0/00000000';

class Pipeline {
  constructor(config) {
    this.config = config;
    this.sink = new MongoSink(config.mongo);

    // batch state — Map keyed by `${table}:${id}` collapses to last-write-wins
    this.batch = new Map();
    this.maxLsn = ZERO_LSN; // highest WAL position seen
    this.lastAckLsn = ZERO_LSN; // highest WAL position durably applied + acked
    this.curCommitTimeMs = null; // commit time of the transaction being decoded
    this.lastAppliedCommitTimeMs = null;

    // metrics
    this.appliedTotal = 0;
    this.appliedSinceTick = 0;
    this.driftWarned = new Set();

    this._flushChain = Promise.resolve();
    this._service = null;
    this._stopping = false;
  }

  async run() {
    await this.sink.connect();
    this.pg = new Client(this.config.pg);
    await this.pg.connect();

    this.schema = await loadSchema(this.pg, this.config.cdc.tables);
    log.info('loaded schema for:', this.config.cdc.tables.join(', '));

    // 1) slot first (pins WAL retention) — required for lossless handoff
    if (!(await slotExists(this.pg, this.config.cdc.slotName))) {
      const lsn = await createSlot(this.pg, this.config.cdc.slotName);
      log.info(`created replication slot '${this.config.cdc.slotName}' at consistent point ${lsn}`);
    } else {
      log.info(`replication slot '${this.config.cdc.slotName}' already exists`);
    }

    // 2) snapshot if not already done
    const cp = await this.sink.getCheckpoint();
    if (!cp || !cp.snapshotDone) {
      log.info('no completed snapshot -> running initial snapshot');
      await runSnapshot(this.pg, this.sink, this.schema, this.config.cdc.tables, this.config.tuning.snapshotChunkSize);
      await this.sink.setSnapshotDone(true);
      log.info('initial snapshot complete');
    } else {
      this.lastAckLsn = cp.lsn || ZERO_LSN;
      this.lastAppliedCommitTimeMs = cp.commitTimeMs || null;
      log.info(`snapshot already done -> resuming stream (checkpoint lsn=${this.lastAckLsn})`);
    }

    // Baseline the ack position at the slot's confirmed position so the WAL-lag
    // metric is accurate from the first tick (rather than measuring against 0/0).
    if (lsnToBigInt(this.lastAckLsn) === 0n) {
      const info = await slotInfo(this.pg, this.config.cdc.slotName);
      if (info && info.confirmed_flush_lsn) this.lastAckLsn = info.confirmed_flush_lsn;
    }

    // 3) load approved column sets into memory
    this.approved = {};
    for (const t of this.config.cdc.tables) {
      this.approved[t] = (await this.sink.getApprovedColumns(t)) || this.schema[t].columns;
    }

    this.startMetrics();
    this.startFlushTimer();
    await this.startStreaming();
  }

  startStreaming() {
    const cfg = this.config;
    const plugin = new PgoutputPlugin({ protoVersion: 2, publicationNames: [cfg.cdc.publication] });
    const service = new LogicalReplicationService(cfg.pg, {
      acknowledge: { auto: false, timeoutSeconds: 0 }, // we ack manually after Mongo write
      flowControl: { enabled: true }, // back-pressure: pause stream while handler runs
    });
    this._service = service;

    service.on('data', (lsn, msg) => this.onMessage(lsn, msg));
    service.on('error', (err) => log.error('replication stream error:', err.message));
    service.on('heartbeat', (lsn) => this.onHeartbeat(lsn));

    log.info('subscribing to logical replication stream...');
    return service.subscribe(plugin, cfg.cdc.slotName).catch(async (err) => {
      if (this._stopping) return;
      log.error('stream ended:', err.message, '-> reconnecting in 1s');
      await new Promise((r) => setTimeout(r, 1000));
      return this.startStreaming();
    });
  }

  async onMessage(lsn, msg) {
    switch (msg.tag) {
      case 'begin':
        this.curCommitTimeMs = commitTimeToMs(msg.commitTime);
        break;
      case 'relation':
        this.checkRelationDrift(msg);
        break;
      case 'insert':
        this.addUpsert(msg.relation.name, 'insert', msg.new, lsn);
        break;
      case 'update':
        this.addUpsert(msg.relation.name, 'update', msg.new, lsn);
        break;
      case 'delete':
        this.addDelete(msg.relation.name, msg.key || msg.old, lsn);
        break;
      case 'commit':
        this.maxLsn = lsn;
        break;
      default:
        break;
    }
    if (this.batch.size >= this.config.tuning.batchSize) {
      await this.flush(); // awaiting here triggers flowControl back-pressure
    }
  }

  addUpsert(table, op, newRow, lsn) {
    if (!this.schema[table]) return;
    this.detectExtraColumns(table, Object.keys(newRow));
    const ts = this.schema[table];
    const { id, fields } = rowToDoc(ts, this.approved[table], newRow);
    this.batch.set(`${table}:${id.toString()}`, { table, op, id, fields, commitTimeMs: this.curCommitTimeMs });
    this.maxLsn = lsn;
  }

  addDelete(table, keyObj, lsn) {
    if (!this.schema[table] || !keyObj) return;
    const ts = this.schema[table];
    const id = toBson(ts.types[ts.pk], keyObj[ts.pk]);
    this.batch.set(`${table}:${id.toString()}`, { table, op: 'delete', id, commitTimeMs: this.curCommitTimeMs });
    this.maxLsn = lsn;
  }

  // Schema drift: warn (once) when an unapproved column is seen. The data path
  // already strips it (rowToDoc only emits approved columns), so new columns do
  // NOT appear in Mongo until `schema-sync` widens the approved set (4.4).
  detectExtraColumns(table, cols) {
    const approved = new Set(this.approved[table]);
    for (const c of cols) {
      if (!approved.has(c)) this.warnDrift(table, c);
    }
  }
  checkRelationDrift(rel) {
    if (!this.schema[rel.name]) return;
    const approved = new Set(this.approved[rel.name] || []);
    for (const c of rel.columns) if (!approved.has(c.name)) this.warnDrift(rel.name, c.name);
  }
  warnDrift(table, col) {
    const key = `${table}.${col}`;
    if (this.driftWarned.has(key)) return;
    this.driftWarned.add(key);
    log.warn(`schema drift on '${table}': column '${col}' is NOT replicated until 'schema-sync' is run`);
  }

  buildOp(e) {
    if (e.op === 'insert') {
      return { replaceOne: { filter: { _id: e.id }, replacement: { _id: e.id, ...e.fields }, upsert: true } };
    }
    if (e.op === 'update') {
      // Partial update via $set (assignment 4.2) — not a full-document replace.
      return { updateOne: { filter: { _id: e.id }, update: { $set: e.fields }, upsert: true } };
    }
    // soft delete
    const at = e.commitTimeMs ? new Date(e.commitTimeMs) : new Date();
    return { updateOne: { filter: { _id: e.id }, update: { $set: { _deleted: true, _deleted_at: at } }, upsert: true } };
  }

  // Keepalives arrive only when the data queue is drained. We run this through
  // the flush chain so it executes AFTER any in-flight flush; if the batch is
  // then empty, every delivered change is durably applied, so it is safe to
  // confirm up to the server's WAL position `lsn`. This trims WAL during idle /
  // irrelevant-write periods (e.g. autovacuum) and prevents slot bloat.
  onHeartbeat(lsn) {
    this._flushChain = this._flushChain
      .then(async () => {
        if (this.batch.size === 0 && lsnToBigInt(lsn) > lsnToBigInt(this.lastAckLsn)) {
          this.lastAckLsn = lsn;
          await this.sink.setCheckpoint(lsn, this.lastAppliedCommitTimeMs);
        }
        await this._ack(this.lastAckLsn);
      })
      .catch((e) => log.warn('heartbeat ack failed:', e.message));
  }

  flush() {
    this._flushChain = this._flushChain.then(() => this._doFlush()).catch((e) => log.error('flush failed:', e.message));
    return this._flushChain;
  }

  async _doFlush() {
    if (this.batch.size === 0) {
      // idle: still advance the slot so Postgres can trim WAL (avoids slot bloat)
      if (lsnToBigInt(this.maxLsn) > lsnToBigInt(this.lastAckLsn)) {
        await this.sink.setCheckpoint(this.maxLsn, this.lastAppliedCommitTimeMs);
        await this._ack(this.maxLsn);
      }
      return;
    }

    const entries = [...this.batch.values()];
    this.batch.clear();
    const ackLsn = this.maxLsn;

    const opsByTable = {};
    // Latest commit time in THIS batch (stream commit times are monotonic, so
    // we take the batch max directly rather than max-with-stored, which would
    // get stuck on any stale/future value).
    let batchCommitMs = 0;
    for (const e of entries) {
      (opsByTable[e.table] ||= []).push(this.buildOp(e));
      if (e.commitTimeMs && e.commitTimeMs > batchCommitMs) batchCommitMs = e.commitTimeMs;
    }

    // FK-aware ordering: apply parents (orders) before children (order_items).
    for (const table of this.config.cdc.tables) {
      if (opsByTable[table]) await this.sink.applyOps(table, opsByTable[table]);
    }

    // data is durable -> persist checkpoint -> ack (advance slot)
    if (batchCommitMs) this.lastAppliedCommitTimeMs = batchCommitMs;
    await this.sink.setCheckpoint(ackLsn, this.lastAppliedCommitTimeMs);
    await this._ack(ackLsn);

    this.appliedTotal += entries.length;
    this.appliedSinceTick += entries.length;
  }

  async _ack(lsn) {
    if (lsnToBigInt(lsn) > lsnToBigInt(this.lastAckLsn)) this.lastAckLsn = lsn;
    if (this._service) {
      try {
        await this._service.acknowledge(this.lastAckLsn);
      } catch (e) {
        log.warn('acknowledge failed:', e.message);
      }
    }
  }

  startFlushTimer() {
    this._flushTimer = setInterval(() => this.flush(), this.config.tuning.flushIntervalMs);
  }

  startMetrics() {
    this._metricsTimer = setInterval(() => this.printMetrics().catch(() => {}), this.config.tuning.metricsIntervalMs);
  }

  async printMetrics() {
    let curLsn = 'n/a';
    let walLagMB = 'n/a';
    let lagBytes = 0;
    try {
      curLsn = await currentWalLsn(this.pg);
      lagBytes = Number(lsnToBigInt(curLsn) - lsnToBigInt(this.lastAckLsn));
      walLagMB = (lagBytes / 1048576).toFixed(2);
    } catch (_) {}
    // When caught up (slot at HEAD and nothing buffered) there is nothing in
    // flight, so report 0 rather than the time-since-last-change artifact.
    const caughtUp = lagBytes < 1048576 && this.batch.size === 0;
    const timeLag = caughtUp
      ? '0.0'
      : this.lastAppliedCommitTimeMs
        ? ((Date.now() - this.lastAppliedCommitTimeMs) / 1000).toFixed(1)
        : 'n/a';
    const opsPerSec = (this.appliedSinceTick / (this.config.tuning.metricsIntervalMs / 1000)).toFixed(0);
    this.appliedSinceTick = 0;
    log.info(
      `metrics: applied=${this.appliedTotal} ops/s=${opsPerSec} lag_time=${timeLag}s ` +
        `wal_lag=${walLagMB}MB batch=${this.batch.size} ack_lsn=${this.lastAckLsn} cur_lsn=${curLsn}`
    );

    // Reload schema (types) + approved column set so an operator schema-sync or
    // a PG DDL change is picked up within one tick. Uses this.pg sequentially
    // (same connection as the lag query above) to avoid concurrent queries.
    try {
      this.schema = await loadSchema(this.pg, this.config.cdc.tables);
      for (const t of this.config.cdc.tables) {
        const a = await this.sink.getApprovedColumns(t);
        if (a) this.approved[t] = a;
      }
    } catch (e) {
      log.warn('schema reload failed:', e.message);
    }
  }

  async stop() {
    this._stopping = true;
    clearInterval(this._flushTimer);
    clearInterval(this._metricsTimer);
    try {
      await this.flush();
    } catch (_) {}
    try {
      if (this._service) await this._service.stop();
    } catch (_) {}
    try {
      await this.pg.end();
    } catch (_) {}
    try {
      await this.sink.close();
    } catch (_) {}
  }
}

module.exports = { Pipeline };
