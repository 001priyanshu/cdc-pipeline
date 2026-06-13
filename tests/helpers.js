'use strict';

// Shared test helpers. The suite runs on the HOST against the live compose
// stack (it needs `docker compose` to restart the pipeline for T6), so it
// connects via the host-mapped ports (5433 / 27018). All overridable by env.

const { Client } = require('pg');
const { MongoClient } = require('mongodb');

const PG = {
  host: process.env.TEST_PGHOST || 'localhost',
  port: Number(process.env.TEST_PGPORT || 5433),
  user: process.env.TEST_PGUSER || 'cdc',
  password: process.env.TEST_PGPASSWORD || 'cdc',
  database: process.env.TEST_PGDATABASE || 'shop',
};
const MONGO_URL = process.env.TEST_MONGO_URL || 'mongodb://localhost:27018';
const MONGO_DB = process.env.TEST_MONGO_DB || 'shop';

async function pgConnect() {
  const c = new Client(PG);
  await c.connect();
  return c;
}
async function mongoConnect() {
  const c = new MongoClient(MONGO_URL);
  await c.connect();
  return { client: c, db: c.db(MONGO_DB) };
}

// Poll until fn() returns truthy or timeout. Returns the truthy value or false.
async function poll(fn, { timeoutMs = 45000, intervalMs = 250 } = {}) {
  const start = Date.now();
  for (;;) {
    const r = await fn();
    if (r) return r;
    if (Date.now() - start > timeoutMs) return false;
    await new Promise((res) => setTimeout(res, intervalMs));
  }
}

// Insert n orders, return their order_ids (as JS numbers — safe at test scale).
async function insertOrders(pg, n, email = 'test@test') {
  const { rows } = await pg.query(
    `INSERT INTO orders (customer_email, status, total_amount, is_priority)
       SELECT $1, 'pending', 1.00, false FROM generate_series(1, $2)
     RETURNING order_id`,
    [email, n]
  );
  return rows.map((r) => Number(r.order_id));
}

// Type-aware field comparison for parity (T5).
function valuesMatch(dataType, pgVal, mongoVal) {
  const pgNull = pgVal === null || pgVal === undefined;
  const moNull = mongoVal === null || mongoVal === undefined;
  if (pgNull || moNull) return pgNull === moNull;
  switch (dataType) {
    case 'bigint':
      return String(pgVal) === String(mongoVal); // PG string vs BSON Long
    case 'numeric':
      return String(pgVal) === mongoVal.toString(); // PG string vs Decimal128
    case 'timestamp with time zone':
    case 'timestamp without time zone':
    case 'date':
      return new Date(pgVal).getTime() === new Date(mongoVal).getTime();
    case 'boolean':
      return Boolean(pgVal) === Boolean(mongoVal);
    case 'integer':
    case 'smallint':
    case 'double precision':
    case 'real':
      return Number(pgVal) === Number(mongoVal);
    default:
      return String(pgVal) === String(mongoVal); // text, enum, uuid
  }
}

module.exports = { PG, MONGO_URL, MONGO_DB, pgConnect, mongoConnect, poll, insertOrders, valuesMatch };
