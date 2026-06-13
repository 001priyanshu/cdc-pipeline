'use strict';

// The CDC pipeline: create slot -> snapshot -> stream pgoutput changes into
// Mongo with batched, idempotent, FK-ordered writes and checkpoint-after-ack.
//
// Delivery model (assignment 4.3): at-least-once + idempotent upserts.
//   per batch:  write data to Mongo  ->  persist checkpoint  ->  acknowledge LSN
// A crash between any two steps replays the batch on restart; idempotent
// upserts make replay a no-op (empirically: zero loss across hard SIGKILLs).
// Back-pressure is provided by the library's flowControl (the stream pauses
// while our async handler runs), so when Mongo is slow the WAL accumulates
// durably in Postgres instead of in memory.
//
// Responsibilities are split: this class orchestrates and decodes the source
// stream; Batcher (src/batcher.js) owns batching + last-write-wins collapse;
// MongoSink (src/mongo.js) owns the destination write vocabulary.

const { Client } = require('pg');
const { LogicalReplicationService, PgoutputPlugin } = require('pg-logical-replication');
const { MongoSink } = require('./mongo');
const { Batcher } = require('./batcher');
const { runSnapshot } = require('./snapshot');
const { loadSchema, rowToDoc, toBson, lsnToBigInt, commitTimeToMs } = require('./pgtypes');
const { slotExists, createSlot, currentWalLsn, slotInfo } = require('./replication');
const log = require('./logger');

const ZERO_LSN = '0/00000000';
const BYTES_PER_MB = 1048576;
const CAUGHT_UP_LAG_BYTES = 1048576; // <1MB behind HEAD + empty batch == caught up
const RECONNECT_BASE_MS = 1000;
const RECONNECT_MAX_MS = 30000;

class Pipeline {
  constructor(config) {
    this.config = config;
    this.sink = new MongoSink(config.mongo);
    this.batcher = new Batcher(config.cdc.tables);

    this.maxLsn = ZERO_LSN; // highest WAL position delivered to us
    this.lastAckLsn = ZERO_LSN; // highest WAL position durably applied + acked
    this.curCommitTimeMs = null; // commit time of the transaction being decoded
    this.lastAppliedCommitTimeMs = null;

    this.appliedTotal = 0;
    this.appliedSinceTick = 0;
    this.driftWarned = new Set();

    this._flushChain = Promise.resolve();
    this._service = null;
    this._stopping = false;
    this._ticking = false;
    this._reconnectAttempts = 0;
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

    this.startTick();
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
      try {
        await service.stop(); // release the dropped service before recreating
      } catch (_) {}
      const delay = Math.min(RECONNECT_MAX_MS, RECONNECT_BASE_MS * 2 ** this._reconnectAttempts);
      const jitter = Math.floor(delay * 0.2 * Math.random());
      this._reconnectAttempts++;
      log.error(`stream ended: ${err.message} -> reconnecting in ${((delay + jitter) / 1000).toFixed(1)}s`);
      await new Promise((r) => setTimeout(r, delay + jitter));
      return this.startStreaming();
    });
  }

  async onMessage(lsn, msg) {
    this._reconnectAttempts = 0; // a delivered message means the stream is healthy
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
      case 'truncate':
        this.onTruncate(msg.relations || [], lsn);
        break;
      case 'commit':
        this.maxLsn = lsn;
        break;
      default:
        break;
    }
    if (this.batcher.size >= this.config.tuning.batchSize) {
      await this.flush(); // awaiting here triggers flowControl back-pressure
    }
  }

  addUpsert(table, op, newRow, lsn) {
    if (!this.schema[table]) return;
    this.detectExtraColumns(table, Object.keys(newRow));
    const { id, fields } = rowToDoc(this.schema[table], this.approved[table], newRow);
    this.batcher.add({ table, op, id, fields, commitTimeMs: this.curCommitTimeMs });
    this.maxLsn = lsn;
  }

  addDelete(table, keyObj, lsn) {
    if (!this.schema[table] || !keyObj) return;
    const ts = this.schema[table];
    const id = toBson(ts.types[ts.pk], keyObj[ts.pk]);
    this.batcher.add({ table, op: 'delete', id, commitTimeMs: this.curCommitTimeMs });
    this.maxLsn = lsn;
  }

  // PG TRUNCATE -> clear the destination collection(s). Routed through the flush
  // chain so buffered events are applied first and order is preserved.
  onTruncate(relations, lsn) {
    this.maxLsn = lsn;
    const tables = relations.map((r) => r.name).filter((t) => this.schema[t]);
    this._flushChain = this._flushChain
      .then(async () => {
        await this._doFlush(); // drain anything buffered before the truncate
        for (const t of tables) {
          const n = await this.sink.clearTable(t);
          log.warn(`TRUNCATE on '${t}': cleared ${n} Mongo docs`);
        }
        await this.sink.setCheckpoint(lsn, this.lastAppliedCommitTimeMs);
        await this._ack(lsn);
      })
      .catch((e) => log.error('truncate handling failed:', e.message));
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

  // Keepalives arrive only when the data queue is drained. We run this through
  // the flush chain so it executes AFTER any in-flight flush; if the batch is
  // then empty, every delivered change is durably applied, so it is safe to
  // confirm up to the server's WAL position `lsn` (which the walsender sets to
  // its sent position — never ahead of unsent relevant changes). This trims WAL
  // during idle / irrelevant-write periods (e.g. autovacuum) without losing data.
  onHeartbeat(lsn) {
    this._flushChain = this._flushChain
      .then(async () => {
        if (this.batcher.size === 0 && lsnToBigInt(lsn) > lsnToBigInt(this.lastAckLsn)) {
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
    if (this.batcher.size === 0) {
      // idle: still advance the slot so Postgres can trim WAL (avoids slot bloat)
      if (lsnToBigInt(this.maxLsn) > lsnToBigInt(this.lastAckLsn)) {
        await this.sink.setCheckpoint(this.maxLsn, this.lastAppliedCommitTimeMs);
        await this._ack(this.maxLsn);
      }
      return;
    }

    const ackLsn = this.maxLsn;
    const { groups, count, maxCommitMs } = this.batcher.drain();

    // FK-aware ordering: groups are already parents-first (orders before order_items).
    for (const [table, events] of groups) {
      await this.sink.applyEvents(table, events);
    }

    // data is durable -> persist checkpoint -> ack (advance slot)
    if (maxCommitMs) this.lastAppliedCommitTimeMs = maxCommitMs;
    await this.sink.setCheckpoint(ackLsn, this.lastAppliedCommitTimeMs);
    await this._ack(ackLsn);

    this.appliedTotal += count;
    this.appliedSinceTick += count;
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

  // One periodic tick drives both metrics and the schema reload, guarded so a
  // slow tick under load can't overlap itself (a single pg Client can't run two
  // queries concurrently).
  startTick() {
    this._tickTimer = setInterval(() => {
      if (this._ticking) return;
      this._ticking = true;
      this.onTick().finally(() => {
        this._ticking = false;
      });
    }, this.config.tuning.metricsIntervalMs);
  }

  async onTick() {
    try {
      await this.printMetrics();
    } catch (e) {
      log.warn('metrics failed:', e.message);
    }
    try {
      await this.reloadSchema();
    } catch (e) {
      log.warn('schema reload failed:', e.message);
    }
  }

  async printMetrics() {
    let curLsn = 'n/a';
    let walLagMB = 'n/a';
    let lagBytes = 0;
    try {
      curLsn = await currentWalLsn(this.pg);
      lagBytes = Number(lsnToBigInt(curLsn) - lsnToBigInt(this.lastAckLsn));
      walLagMB = (lagBytes / BYTES_PER_MB).toFixed(2);
    } catch (_) {}
    // When caught up (slot near HEAD and nothing buffered) there is nothing in
    // flight, so report 0 rather than the time-since-last-change artifact.
    const caughtUp = lagBytes < CAUGHT_UP_LAG_BYTES && this.batcher.size === 0;
    const timeLag = caughtUp
      ? '0.0'
      : this.lastAppliedCommitTimeMs
        ? ((Date.now() - this.lastAppliedCommitTimeMs) / 1000).toFixed(1)
        : 'n/a';
    const opsPerSec = (this.appliedSinceTick / (this.config.tuning.metricsIntervalMs / 1000)).toFixed(0);
    this.appliedSinceTick = 0;
    log.info(
      `metrics: applied=${this.appliedTotal} ops/s=${opsPerSec} lag_time=${timeLag}s ` +
        `wal_lag=${walLagMB}MB batch=${this.batcher.size} ack_lsn=${this.lastAckLsn} cur_lsn=${curLsn}`
    );
  }

  // Reload schema (types) + approved column set so an operator schema-sync or a
  // PG DDL change is picked up within one tick.
  async reloadSchema() {
    this.schema = await loadSchema(this.pg, this.config.cdc.tables);
    for (const t of this.config.cdc.tables) {
      const a = await this.sink.getApprovedColumns(t);
      if (a) this.approved[t] = a;
    }
  }

  async stop() {
    this._stopping = true;
    clearInterval(this._flushTimer);
    clearInterval(this._tickTimer);
    for (const [label, fn] of [
      ['final flush', () => this.flush()],
      ['stop service', () => this._service && this._service.stop()],
      ['close pg', () => this.pg && this.pg.end()],
      ['close mongo', () => this.sink.close()],
    ]) {
      try {
        await fn();
      } catch (e) {
        log.warn(`shutdown (${label}) failed:`, e.message);
      }
    }
  }
}

module.exports = { Pipeline };
