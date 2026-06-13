'use strict';

// Operator-triggered schema sync (assignment 4.4). Aligns the Mongo collection
// schema with the CURRENT PostgreSQL table definition and backfills:
//   - columns added in PG since the last sync -> null-fill on all existing docs
//   - columns dropped in PG                    -> $unset from all existing docs
// and widens the "approved" column set so the streaming pipeline starts
// replicating the new columns (it reloads the approved set within a few seconds).
//
//   node src/index.js schema-sync

const { Client } = require('pg');
const { MongoSink } = require('./mongo');
const { loadSchema } = require('./pgtypes');
const log = require('./logger');

async function schemaSync(config) {
  const pg = new Client(config.pg);
  await pg.connect();
  const sink = new MongoSink(config.mongo);
  await sink.connect();

  const schema = await loadSchema(pg, config.cdc.tables);
  for (const table of config.cdc.tables) {
    const current = schema[table].columns; // current PG columns
    const approved = (await sink.getApprovedColumns(table)) || [];
    const added = current.filter((c) => !approved.includes(c));
    const dropped = approved.filter((c) => !current.includes(c));

    // Widen/narrow the approved set to exactly the current PG columns.
    await sink.setApprovedColumns(table, current);

    for (const col of added) {
      const res = await sink.coll(table).updateMany({ [col]: { $exists: false } }, { $set: { [col]: null } });
      log.info(`schema-sync ${table}: +${col}  (null-filled ${res.modifiedCount} docs)`);
    }
    for (const col of dropped) {
      const res = await sink.coll(table).updateMany({ [col]: { $exists: true } }, { $unset: { [col]: '' } });
      log.info(`schema-sync ${table}: -${col}  ($unset on ${res.modifiedCount} docs)`);
    }
    if (!added.length && !dropped.length) log.info(`schema-sync ${table}: already in sync`);
  }

  await pg.end();
  await sink.close();
  log.info('schema-sync complete');
}

module.exports = { schemaSync };
