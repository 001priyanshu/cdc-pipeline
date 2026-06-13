'use strict';

// Initial consistent snapshot (assignment 4.1). Runs AFTER the slot is created,
// so any change during the snapshot window is retained in WAL and replayed on
// stream start. Reads each table with keyset pagination (memory-bounded) and
// upserts into Mongo. Progress is logged so it's observable.

const { rowToDoc } = require('./pgtypes');
const log = require('./logger');

async function runSnapshot(pg, sink, schema, tables, chunkSize) {
  for (const table of tables) {
    const ts = schema[table];
    // The snapshot defines the initial approved column set for drift detection.
    await sink.setApprovedColumns(table, ts.columns);

    let lastPk = null;
    let total = 0;
    const t0 = Date.now();
    log.info(`snapshot ${table}: starting`);

    for (;;) {
      const where = lastPk === null ? '' : `WHERE ${ts.pk} > $1::bigint`;
      const params = lastPk === null ? [] : [lastPk];
      const sql = `SELECT * FROM ${table} ${where} ORDER BY ${ts.pk} LIMIT ${chunkSize}`;
      const { rows } = await pg.query(sql, params);
      if (!rows.length) break;

      const docs = rows.map((r) => {
        const { id, fields } = rowToDoc(ts, ts.columns, r);
        return { _id: id, ...fields };
      });
      await sink.snapshotUpsert(table, docs);

      lastPk = rows[rows.length - 1][ts.pk];
      total += rows.length;
      if (total % (chunkSize * 5) === 0 || rows.length < chunkSize) {
        log.info(`snapshot ${table}: ${total.toLocaleString()} rows`);
      }
      if (rows.length < chunkSize) break;
    }
    log.info(`snapshot ${table}: done (${total.toLocaleString()} rows in ${((Date.now() - t0) / 1000).toFixed(1)}s)`);
  }
}

module.exports = { runSnapshot };
