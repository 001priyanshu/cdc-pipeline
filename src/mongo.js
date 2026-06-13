'use strict';

// MongoDB sink: data collections + the two CDC bookkeeping collections
//   _cdc_state  : { _id:'offset', lsn, commitTimeMs, snapshotDone }
//   _cdc_schema : { _id:<table>, columns:[...] }  (approved/synced column set)

const { MongoClient } = require('mongodb');

const STATE_ID = 'offset';

class MongoSink {
  constructor(cfg) {
    this.cfg = cfg;
    this.client = new MongoClient(cfg.url, { maxPoolSize: cfg.poolSize });
    this.wc = { w: cfg.writeConcernValue };
  }

  async connect() {
    await this.client.connect();
    this.db = this.client.db(this.cfg.db);
    this.state = this.db.collection('_cdc_state');
    this.schemaCol = this.db.collection('_cdc_schema');
  }

  async close() {
    await this.client.close();
  }

  coll(name) {
    return this.db.collection(name);
  }

  // ---- checkpoint / offset ----
  async getCheckpoint() {
    return this.state.findOne({ _id: STATE_ID });
  }
  async setCheckpoint(lsn, commitTimeMs) {
    await this.state.updateOne(
      { _id: STATE_ID },
      { $set: { lsn, commitTimeMs, updatedAt: new Date() } },
      { upsert: true }
    );
  }
  async setSnapshotDone(done) {
    await this.state.updateOne({ _id: STATE_ID }, { $set: { snapshotDone: done } }, { upsert: true });
  }

  // ---- approved schema (drift / schema-sync) ----
  async getApprovedColumns(table) {
    const doc = await this.schemaCol.findOne({ _id: table });
    return doc ? doc.columns : null;
  }
  async setApprovedColumns(table, columns) {
    await this.schemaCol.updateOne(
      { _id: table },
      { $set: { columns, updatedAt: new Date() } },
      { upsert: true }
    );
  }

  // ---- writes ----
  // Build a Mongo bulk operation from a neutral change event. The Mongo-specific
  // operator vocabulary ($set, replaceOne, soft-delete) lives here, not in the
  // pipeline, so the pipeline core stays sink-agnostic.
  static buildOp(e) {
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

  // Apply collapsed, neutral events for one table as one unordered bulkWrite.
  // ordered:false lets independent ops run in parallel and continue past a
  // duplicate-key (idempotency-safe, because the batch has <=1 op per _id).
  async applyEvents(table, events) {
    if (!events.length) return 0;
    const ops = events.map((e) => MongoSink.buildOp(e));
    await this.coll(table).bulkWrite(ops, { ordered: false, writeConcern: this.wc });
    return ops.length;
  }

  // Clear a collection — the destination equivalent of a PG TRUNCATE.
  async clearTable(table) {
    const res = await this.coll(table).deleteMany({});
    return res.deletedCount;
  }

  // Snapshot upsert of full docs (replace-by-_id, idempotent on re-run).
  async snapshotUpsert(table, docs) {
    if (!docs.length) return;
    const ops = docs.map((d) => ({
      replaceOne: { filter: { _id: d._id }, replacement: d, upsert: true },
    }));
    await this.coll(table).bulkWrite(ops, { ordered: false, writeConcern: this.wc });
  }

  async countDocs(table, includeDeleted = false) {
    const filter = includeDeleted ? {} : { _deleted: { $ne: true } };
    return this.coll(table).countDocuments(filter);
  }
}

module.exports = { MongoSink };
