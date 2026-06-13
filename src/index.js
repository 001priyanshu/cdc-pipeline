'use strict';

// Entry point + command dispatch.
//   node src/index.js            -> run the pipeline (snapshot then stream)
//   node src/index.js status     -> print replication status + Mongo counts
//   node src/index.js schema-sync-> align Mongo schema with current PG schema (Phase 5)
//   node src/index.js check      -> one-shot connectivity/wiring check

const { Client } = require('pg');
const { MongoClient } = require('mongodb');
const { config } = require('./config');
const { Pipeline } = require('./pipeline');
const { slotInfo, currentWalLsn } = require('./replication');
const { lsnToBigInt } = require('./pgtypes');
const { MongoSink } = require('./mongo');
const { schemaSync } = require('./schema_sync');
const log = require('./logger');

async function check() {
  const pg = new Client(config.pg);
  await pg.connect();
  const { rows: tbls } = await pg.query(
    `SELECT table_name FROM information_schema.tables
      WHERE table_schema='public' AND table_name = ANY($1) ORDER BY table_name`,
    [config.cdc.tables]
  );
  const { rows: pub } = await pg.query('SELECT pubname FROM pg_publication WHERE pubname=$1', [config.cdc.publication]);
  await pg.end();
  log.info('Postgres OK. tables:', tbls.map((r) => r.table_name).join(', '), '| publication:', pub.length ? pub[0].pubname : 'MISSING');
  if (tbls.length !== config.cdc.tables.length || !pub.length) throw new Error('schema/publication missing');

  const mc = new MongoClient(config.mongo.url);
  await mc.connect();
  const res = await mc.db(config.mongo.db).command({ ping: 1 });
  await mc.close();
  log.info('Mongo OK: ping =', res.ok);
  log.info('Wiring check passed.');
}

async function status() {
  const pg = new Client(config.pg);
  await pg.connect();
  const sink = new MongoSink(config.mongo);
  await sink.connect();

  const slot = await slotInfo(pg, config.cdc.slotName);
  const cur = await currentWalLsn(pg);
  const cp = await sink.getCheckpoint();

  log.info('=== CDC status ===');
  log.info('current_wal_lsn :', cur);
  log.info('slot            :', slot ? JSON.stringify(slot) : '(none)');
  log.info('checkpoint      :', cp ? JSON.stringify(cp) : '(none)');
  if (slot && slot.confirmed_flush_lsn) {
    const lag = Number(lsnToBigInt(cur) - lsnToBigInt(slot.confirmed_flush_lsn));
    log.info('wal_lag_bytes   :', lag, `(${(lag / 1048576).toFixed(2)} MB)`);
  }
  for (const t of config.cdc.tables) {
    log.info(`mongo ${t}: live=${await sink.countDocs(t, false)} total=${await sink.countDocs(t, true)}`);
  }
  await pg.end();
  await sink.close();
}

async function main() {
  const cmd = process.argv[2] || 'run';
  switch (cmd) {
    case 'run': {
      const p = new Pipeline(config);
      const shutdown = () => p.stop().then(() => process.exit(0)).catch(() => process.exit(1));
      process.on('SIGINT', shutdown);
      process.on('SIGTERM', shutdown);
      await p.run();
      break;
    }
    case 'check':
      await check();
      process.exit(0);
      break;
    case 'status':
      await status();
      process.exit(0);
      break;
    case 'schema-sync':
      await schemaSync(config);
      process.exit(0);
      break;
    default:
      console.error(`Unknown command: ${cmd}`);
      process.exit(1);
  }
}

main().catch((err) => {
  log.error('FATAL:', err.stack || err.message);
  process.exit(1);
});
