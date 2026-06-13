'use strict';

// Seed script (assignment 3.2): populate the source tables with a realistic
// volume — 500,000 orders + 2..5 items each (~1.5M order_items) — using COPY
// for speed (single COPY stream loads ~10x faster than row INSERTs).
//
// Run:  node seed/seed.js [--orders=500000] [--min-items=2] [--max-items=5]
// Idempotent: TRUNCATE ... RESTART IDENTITY makes order_id deterministic 1..N.

const { Client } = require('pg');
const { from: copyFrom } = require('pg-copy-streams');
const { Readable } = require('stream');
const { pipeline } = require('stream/promises');
const { config } = require('../src/config');

function arg(name, def) {
  const hit = process.argv.find((a) => a.startsWith(`--${name}=`));
  return hit ? Number(hit.split('=')[1]) : def;
}

const TOTAL_ORDERS = arg('orders', 500000);
const MIN_ITEMS = arg('min-items', 2);
const MAX_ITEMS = arg('max-items', 5);

const STATUSES = ['pending', 'paid', 'shipped', 'delivered', 'cancelled'];
const PRODUCTS = [
  'Wireless Mouse', 'Mechanical Keyboard', 'USB-C Cable', 'Laptop Stand',
  'HD Webcam', 'Desk Lamp', 'Notebook', 'Water Bottle', 'Phone Case',
  'Noise-Cancelling Headphones', 'Monitor Arm', 'Ergonomic Chair',
];

// Deterministic-ish base time so created_at values look realistic (last 90 days).
const NOW = Date.now();
const NINETY_DAYS = 90 * 24 * 3600 * 1000;

function pick(arr) {
  return arr[(Math.random() * arr.length) | 0];
}
function randTs() {
  return new Date(NOW - Math.random() * NINETY_DAYS).toISOString();
}
function money(max) {
  return (Math.random() * max).toFixed(2);
}

// Text-format COPY row (tab-separated, \n-terminated). Generated data contains
// no tabs/newlines/backslashes, so no escaping needed. Booleans are t/f.
function orderRow(i) {
  const email = `customer${i % 100000}@example.com`;
  const ts = randTs();
  return `${email}\t${pick(STATUSES)}\t${money(1000)}\t${Math.random() < 0.2 ? 't' : 'f'}\t${ts}\t${ts}\n`;
}
function itemRow(orderId) {
  const qty = 1 + ((Math.random() * 5) | 0);
  return `${orderId}\t${pick(PRODUCTS)}\t${qty}\t${money(200)}\t${Math.random() < 0.15 ? 't' : 'f'}\t${randTs()}\n`;
}

// Readable that generates `total` rows on demand (respects backpressure).
function makeRowStream(total, makeRow) {
  let i = 0;
  return new Readable({
    read() {
      let ok = true;
      // push up to ~2000 rows per read tick to keep memory flat
      for (let n = 0; n < 2000 && i < total && ok; n++, i++) {
        ok = this.push(makeRow(i + 1)); // i+1 so order ids align to 1..N
      }
      if (i >= total) this.push(null);
    },
  });
}

// Readable for items: iterate orders 1..N, emit 2..5 items per order.
function makeItemStream(totalOrders) {
  let order = 1;
  let remainingForOrder = 0;
  let produced = 0;
  return {
    stream: new Readable({
      read() {
        let ok = true;
        for (let n = 0; n < 2000 && order <= totalOrders && ok; n++) {
          if (remainingForOrder === 0) {
            remainingForOrder = MIN_ITEMS + ((Math.random() * (MAX_ITEMS - MIN_ITEMS + 1)) | 0);
          }
          ok = this.push(itemRow(order));
          produced++;
          remainingForOrder--;
          if (remainingForOrder === 0) order++;
        }
        if (order > totalOrders) this.push(null);
      },
    }),
    count: () => produced,
  };
}

async function copyInto(client, sql, source, label) {
  const t0 = Date.now();
  const dest = client.query(copyFrom(sql));
  await pipeline(source, dest);
  console.log(`  ${label}: done in ${((Date.now() - t0) / 1000).toFixed(1)}s`);
}

async function main() {
  const client = new Client(config.pg);
  await client.connect();
  console.log(`Seeding ${TOTAL_ORDERS.toLocaleString()} orders, ${MIN_ITEMS}-${MAX_ITEMS} items each...`);

  console.log('Truncating existing data (RESTART IDENTITY)...');
  await client.query('TRUNCATE order_items, orders RESTART IDENTITY CASCADE');

  await copyInto(
    client,
    'COPY orders (customer_email, status, total_amount, is_priority, created_at, updated_at) FROM STDIN',
    makeRowStream(TOTAL_ORDERS, orderRow),
    'orders'
  );

  const items = makeItemStream(TOTAL_ORDERS);
  await copyInto(
    client,
    'COPY order_items (order_id, product_name, quantity, unit_price, is_gift, added_at) FROM STDIN',
    items.stream,
    'order_items'
  );

  const { rows } = await client.query(
    'SELECT (SELECT count(*) FROM orders) AS orders, (SELECT count(*) FROM order_items) AS items'
  );
  console.log(`Final counts -> orders: ${Number(rows[0].orders).toLocaleString()}, order_items: ${Number(rows[0].items).toLocaleString()}`);
  await client.end();
}

main().catch((err) => {
  console.error('SEED FAILED:', err);
  process.exit(1);
});
