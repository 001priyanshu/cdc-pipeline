'use strict';

// Load simulation (assignment 5.1). Drives a continuous mixed workload against
// Postgres at configurable target rates and prints a summary at the end.
//
//   node load/load_test.js --duration 120 \
//        --insert-rate 4000 --update-rate 1500 --delete-rate 300
//
// Rates are rows/sec. INSERTs go to both tables maintaining FK integrity
// (items reference orders inserted in the same batch). DELETEs target
// order_items (leaf rows) to avoid deleting rows with live FK dependents.

const { Pool } = require('pg');
const { config } = require('../src/config');

function arg(name, def) {
  const hit = process.argv.find((a) => a.startsWith(`--${name}=`));
  if (hit) return Number(hit.split('=')[1]);
  const idx = process.argv.indexOf(`--${name}`);
  if (idx >= 0 && process.argv[idx + 1]) return Number(process.argv[idx + 1]);
  return def;
}

const DURATION = arg('duration', 60);
const INSERT_RATE = arg('insert-rate', 4000);
const UPDATE_RATE = arg('update-rate', 1500);
const DELETE_RATE = arg('delete-rate', 300);
const TICK_MS = 50;

const pool = new Pool({ ...config.pg, max: 24 });
const stats = { insert: 0, update: 0, delete: 0, errors: 0 };
let maxOrder = 0;
let maxItem = 0;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
function randIds(n, max) {
  const a = new Array(n);
  for (let i = 0; i < n; i++) a[i] = 1 + Math.floor(Math.random() * max);
  return a;
}

// INSERT: split the per-tick budget ~1:3 between orders and their items.
async function insertBatch(total) {
  const O = Math.max(1, Math.round(total / 4));
  const I = total - O;
  const ins = await pool.query(
    `INSERT INTO orders (customer_email, status, total_amount, is_priority)
       SELECT 'load@test', 'pending', round((random()*1000)::numeric, 2), random() < 0.2
       FROM generate_series(1, $1)
     RETURNING order_id`,
    [O]
  );
  const oids = ins.rows.map((r) => r.order_id);
  if (I > 0) {
    const itemOids = new Array(I);
    for (let i = 0; i < I; i++) itemOids[i] = oids[i % oids.length];
    await pool.query(
      `INSERT INTO order_items (order_id, product_name, quantity, unit_price, is_gift)
         SELECT oid, 'load-item', 1 + floor(random()*5)::int, round((random()*100)::numeric, 2), false
         FROM unnest($1::bigint[]) AS oid`,
      [itemOids]
    );
  }
  return O + I;
}

// UPDATE: random existing orders, 2 columns (status + total_amount + updated_at).
async function updateBatch(n) {
  const res = await pool.query(
    `UPDATE orders SET status='shipped', total_amount=round((random()*1000)::numeric,2), updated_at=now()
      WHERE order_id = ANY($1::bigint[])`,
    [randIds(n, maxOrder)]
  );
  return res.rowCount;
}

// DELETE: random leaf rows (order_items) — never a row with live FK dependents.
async function deleteBatch(n) {
  const res = await pool.query(`DELETE FROM order_items WHERE item_id = ANY($1::bigint[])`, [randIds(n, maxItem)]);
  return res.rowCount;
}

async function worker(name, rate, fn, stopAt) {
  if (rate <= 0) return;
  const perTick = Math.max(1, Math.round((rate * TICK_MS) / 1000));
  while (Date.now() < stopAt) {
    const t0 = Date.now();
    try {
      stats[name] += await fn(perTick);
    } catch (e) {
      stats.errors++;
      if (stats.errors <= 5) console.error(`${name} error:`, e.message);
    }
    const wait = TICK_MS - (Date.now() - t0);
    if (wait > 0) await sleep(wait);
  }
}

async function main() {
  const m = await pool.query(
    'SELECT (SELECT coalesce(max(order_id),0) FROM orders)::bigint AS o, (SELECT coalesce(max(item_id),0) FROM order_items)::bigint AS i'
  );
  maxOrder = Number(m.rows[0].o);
  maxItem = Number(m.rows[0].i);

  console.log(`Load test: duration=${DURATION}s  insert=${INSERT_RATE}/s  update=${UPDATE_RATE}/s  delete=${DELETE_RATE}/s`);
  console.log(`Targeting existing key ranges: orders[1..${maxOrder}]  items[1..${maxItem}]\n`);

  const start = Date.now();
  const stopAt = start + DURATION * 1000;
  await Promise.all([
    worker('insert', INSERT_RATE, insertBatch, stopAt),
    worker('update', UPDATE_RATE, updateBatch, stopAt),
    worker('delete', DELETE_RATE, deleteBatch, stopAt),
  ]);
  const secs = (Date.now() - start) / 1000;
  const total = stats.insert + stats.update + stats.delete;

  console.log('\n==== LOAD TEST SUMMARY ====');
  console.log(`duration:    ${secs.toFixed(1)}s`);
  console.log(`insert rows: ${stats.insert.toLocaleString()} (${(stats.insert / secs).toFixed(0)}/s)`);
  console.log(`update rows: ${stats.update.toLocaleString()} (${(stats.update / secs).toFixed(0)}/s)`);
  console.log(`delete rows: ${stats.delete.toLocaleString()} (${(stats.delete / secs).toFixed(0)}/s)`);
  console.log(`TOTAL ops:   ${total.toLocaleString()} (${(total / secs).toFixed(0)}/s)`);
  console.log(`errors:      ${stats.errors}`);
  await pool.end();
}

main().catch((e) => {
  console.error('LOAD TEST FAILED:', e);
  process.exit(1);
});
