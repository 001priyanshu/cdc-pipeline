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
  // Apply already-collapsed ops for one table. ordered:false lets independent
  // ops run in parallel and continue past a duplicate-key (idempotency-safe).
  async applyOps(table, ops) {
    if (!ops.length) return 0;
    await this.coll(table).bulkWrite(ops, { ordered: false, writeConcern: this.wc });
    return ops.length;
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

module.exports = { MongoSink, STATE_ID };
