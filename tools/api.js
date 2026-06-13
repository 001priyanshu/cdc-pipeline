'use strict';

// ---------------------------------------------------------------------------
// LOCAL DEMO API — a dev/testing convenience, NOT part of the CDC pipeline.
// The assignment is backend-only (no UI/dashboard); this little HTTP server
// just lets you drive the SOURCE (Postgres) with curl/Postman and read the
// DESTINATION (Mongo) so you can watch changes propagate.
//
// Run on the host:   node tools/api.js          (listens on http://localhost:3000)
// Requires the Docker stack to be up; connects to the host-mapped ports
// (Postgres 5433, Mongo 27018) by default — override with env vars.
//
// Endpoints:
//   (listens on :4545 by default — override with API_PORT)
//   GET    /health                 liveness
//   GET    /counts                 PG vs Mongo row counts (both tables) + inSync
//   GET    /status                 replication slot lag + checkpoint + counts
//   POST   /orders                 insert an order  (body: customer_email,status,total_amount,is_priority)
//   GET    /orders/:id             read the SAME row from BOTH PG and Mongo, side by side
//   PATCH  /orders/:id             update an order  (body: any of the 4 fields above)
//   DELETE /orders/:id             delete an order in PG (becomes a soft-delete in Mongo)
//   POST   /orders/:id/items       insert an order_item for that order (FK demo)
// ---------------------------------------------------------------------------

const http = require('http');
const { Pool } = require('pg');
const { MongoClient } = require('mongodb');

const PORT = Number(process.env.API_PORT || 4545);
const pg = new Pool({
  host: process.env.PGHOST || 'localhost',
  port: Number(process.env.PGPORT || 5433),
  user: process.env.PGUSER || 'cdc',
  password: process.env.PGPASSWORD || 'cdc',
  database: process.env.PGDATABASE || 'shop',
  max: 5,
});
const mongoClient = new MongoClient(process.env.MONGO_URL || 'mongodb://localhost:27018');
let db;

const UPDATABLE = ['customer_email', 'status', 'total_amount', 'is_priority'];

function send(res, code, obj) {
  res.writeHead(code, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(obj, null, 2));
}
function readBody(req) {
  return new Promise((resolve) => {
    let data = '';
    req.on('data', (c) => (data += c));
    req.on('end', () => {
      try {
        resolve(data ? JSON.parse(data) : {});
      } catch {
        resolve({});
      }
    });
  });
}
// Render a Mongo doc as plain JSON (BSON Long/Decimal128/ObjectId -> string, Date -> ISO).
function norm(doc) {
  if (!doc) return null;
  const out = {};
  for (const [k, v] of Object.entries(doc)) {
    if (v && v._bsontype) out[k] = v.toString();
    else if (v instanceof Date) out[k] = v.toISOString();
    else out[k] = v;
  }
  return out;
}

async function handle(req, res) {
  const url = new URL(req.url, `http://localhost:${PORT}`);
  const path = url.pathname;
  const m = req.method;

  // GET /health
  if (m === 'GET' && path === '/health') return send(res, 200, { ok: true });

  // GET /counts
  if (m === 'GET' && path === '/counts') {
    const pgC = (
      await pg.query(
        'SELECT (SELECT count(*) FROM orders)::int AS orders, (SELECT count(*) FROM order_items)::int AS items'
      )
    ).rows[0];
    const moOrders = await db.collection('orders').countDocuments({ _deleted: { $ne: true } });
    const moItems = await db.collection('order_items').countDocuments({ _deleted: { $ne: true } });
    return send(res, 200, {
      postgres: pgC,
      mongo: { orders: moOrders, items: moItems },
      inSync: pgC.orders === moOrders && pgC.items === moItems,
    });
  }

  // GET /status
  if (m === 'GET' && path === '/status') {
    const slot = (
      await pg.query(
        `SELECT slot_name, active, restart_lsn::text, confirmed_flush_lsn::text,
                pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained_wal
           FROM pg_replication_slots WHERE slot_name='cdc_slot'`
      )
    ).rows[0] || null;
    const cp = await db.collection('_cdc_state').findOne({ _id: 'offset' });
    return send(res, 200, { slot, checkpoint: cp });
  }

  // POST /orders
  if (m === 'POST' && path === '/orders') {
    const b = await readBody(req);
    const { rows } = await pg.query(
      `INSERT INTO orders (customer_email, status, total_amount, is_priority)
       VALUES ($1,$2,$3,$4) RETURNING order_id`,
      [b.customer_email || 'api@test', b.status || 'pending', b.total_amount ?? 0, b.is_priority ?? false]
    );
    const id = Number(rows[0].order_id);
    return send(res, 201, { order_id: id, note: `created in Postgres — GET /orders/${id} to see it appear in Mongo (~1s)` });
  }

  // /orders/:id  and  /orders/:id/items
  const itemMatch = path.match(/^\/orders\/(\d+)\/items$/);
  const idMatch = path.match(/^\/orders\/(\d+)$/);

  if (m === 'POST' && itemMatch) {
    const orderId = Number(itemMatch[1]);
    const b = await readBody(req);
    const { rows } = await pg.query(
      `INSERT INTO order_items (order_id, product_name, quantity, unit_price, is_gift)
       VALUES ($1,$2,$3,$4,$5) RETURNING item_id`,
      [orderId, b.product_name || 'API Widget', b.quantity ?? 1, b.unit_price ?? 0, b.is_gift ?? false]
    );
    const itemId = Number(rows[0].item_id);
    return send(res, 201, { item_id: itemId, order_id: orderId, note: `GET /orders/${orderId} won't show items; query Mongo order_items by _id ${itemId}` });
  }

  if (idMatch) {
    const id = Number(idMatch[1]);

    if (m === 'GET') {
      const pgRow = (await pg.query('SELECT * FROM orders WHERE order_id=$1', [id])).rows[0] || null;
      const moDoc = norm(await db.collection('orders').findOne({ _id: id }));
      const pgExists = !!pgRow;
      const moLive = !!moDoc && moDoc._deleted !== true;
      return send(res, 200, {
        order_id: id,
        postgres: pgRow,
        mongo: moDoc,
        inSync: pgExists === moLive,
        note: pgExists === moLive ? 'source and destination agree' : 'changing — re-GET in ~1s (replication lag)',
      });
    }

    if (m === 'PATCH') {
      const b = await readBody(req);
      const cols = UPDATABLE.filter((c) => c in b);
      if (!cols.length) return send(res, 400, { error: `provide one of: ${UPDATABLE.join(', ')}` });
      const sets = cols.map((c, i) => `${c}=$${i + 1}`).concat(['updated_at=now()']);
      const vals = cols.map((c) => b[c]);
      const { rows } = await pg.query(
        `UPDATE orders SET ${sets.join(', ')} WHERE order_id=$${cols.length + 1} RETURNING *`,
        [...vals, id]
      );
      if (!rows.length) return send(res, 404, { error: `order ${id} not found in Postgres` });
      return send(res, 200, { updated: rows[0], note: `GET /orders/${id} to see the $set reflected in Mongo (~1s)` });
    }

    if (m === 'DELETE') {
      const { rowCount } = await pg.query('DELETE FROM orders WHERE order_id=$1', [id]);
      if (!rowCount) return send(res, 404, { error: `order ${id} not found in Postgres` });
      return send(res, 200, { deleted: id, note: `GET /orders/${id} to see it soft-deleted ( _deleted:true ) in Mongo (~1s)` });
    }
  }

  send(res, 404, { error: 'not found', see: 'GET /health for usage' });
}

async function main() {
  await mongoClient.connect();
  db = mongoClient.db(process.env.MONGO_DB || 'shop');
  // fail fast if the source isn't reachable
  await pg.query('SELECT 1');

  http
    .createServer((req, res) =>
      handle(req, res).catch((e) => send(res, 500, { error: e.message }))
    )
    .listen(PORT, () => {
      console.log(`demo API on http://localhost:${PORT}  (PG ${pg.options.host}:${pg.options.port}, Mongo ${process.env.MONGO_URL || 'mongodb://localhost:27018'})`);
      console.log('try:  curl http://localhost:' + PORT + '/counts');
    });
}

main().catch((e) => {
  console.error('API failed to start:', e.message);
  console.error('Is the Docker stack up? (docker compose up -d)');
  process.exit(1);
});
