'use strict';

// Entry point + command dispatch.
//   node src/index.js            -> run the pipeline (snapshot then stream)
//   node src/index.js schema-sync -> align Mongo schema with current PG schema
//   node src/index.js status      -> print replication status and exit
//
// Phase 0: this only verifies end-to-end wiring (PG + Mongo connectivity and
// that the schema/publication exist). The real snapshot+stream logic is added
// in Phase 2 and will replace the idle loop in run().

const { Client } = require('pg');
const { MongoClient } = require('mongodb');
const { config } = require('./config');

function log(...args) {
  console.log(new Date().toISOString(), ...args);
}

async function checkPostgres() {
  const client = new Client(config.pg);
  await client.connect();
  const { rows: ver } = await client.query('SELECT version()');
  const { rows: tbls } = await client.query(
    `SELECT table_name FROM information_schema.tables
     WHERE table_schema = 'public' AND table_name = ANY($1)
     ORDER BY table_name`,
    [config.cdc.tables]
  );
  const { rows: pub } = await client.query(
    'SELECT pubname FROM pg_publication WHERE pubname = $1',
    [config.cdc.publication]
  );
  await client.end();
  log('Postgres OK:', ver[0].version.split(',')[0]);
  log('  tables found:', tbls.map((r) => r.table_name).join(', ') || '(none)');
  log('  publication:', pub.length ? pub[0].pubname : '(MISSING)');
  if (tbls.length !== config.cdc.tables.length) {
    throw new Error('Expected source tables are missing — did the schema init run?');
  }
  if (!pub.length) throw new Error(`Publication ${config.cdc.publication} is missing`);
}

async function checkMongo() {
  const client = new MongoClient(config.mongo.url);
  await client.connect();
  const res = await client.db(config.mongo.db).command({ ping: 1 });
  await client.close();
  log('Mongo OK: ping =', res.ok);
}

async function run() {
  log('Pipeline starting (Phase 0 wiring check)...');
  await checkPostgres();
  await checkMongo();
  log('All connections healthy. Idle until pipeline logic is added in Phase 2.');
  // Keep the container alive so compose shows it healthy/running.
  setInterval(() => log('heartbeat: waiting for pipeline implementation'), 30000);
}

async function main() {
  const cmd = process.argv[2] || 'run';
  switch (cmd) {
    case 'run':
      await run();
      break;
    case 'check':
      // One-shot wiring verification (used by the Phase 0 test), then exit.
      await checkPostgres();
      await checkMongo();
      log('Wiring check passed.');
      process.exit(0);
      break;
    case 'status':
    case 'schema-sync':
      log(`'${cmd}' not implemented yet (added in a later phase)`);
      process.exit(0);
      break;
    default:
      console.error(`Unknown command: ${cmd}`);
      process.exit(1);
  }
}

main().catch((err) => {
  log('FATAL:', err.message);
  process.exit(1);
});
