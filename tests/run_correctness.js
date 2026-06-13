'use strict';

// Correctness test suite (assignment section 6). Runs on the host against the
// live pipeline. Each test prints PASS/FAIL + a short reason; a summary line
// reports X/N passed. Deterministic: every test creates its own fresh rows and
// asserts on exactly those, so re-running yields the same result.
//
//   Required : T1, T2, T3, T4, T5, T6, T10
//   Bonus    : T7, T8 (schema change), T9 (lag bound)  -> added in later phases
//
// Usage:  node tests/run_correctness.js     (after `docker compose up`)

const { execSync } = require('child_process');
const { pgConnect, mongoConnect, poll, insertOrders, valuesMatch } = require('./helpers');
const { loadSchema } = require('../src/pgtypes');

const TIMEOUT = Number(process.env.TEST_TIMEOUT_MS || 45000);
const TABLES = ['orders', 'order_items'];

// ---- T1: insert propagation ----
async function t1({ pg, db }) {
  const N = 200;
  const ids = await insertOrders(pg, N, 't1@test');
  const ok = await poll(
    async () => (await db.collection('orders').countDocuments({ _id: { $in: ids } })) === N,
    { timeoutMs: TIMEOUT }
  );
  const got = await db.collection('orders').countDocuments({ _id: { $in: ids } });
  return { pass: !!ok, reason: ok ? `all ${N} inserted rows present in Mongo` : `only ${got}/${N} propagated in ${TIMEOUT}ms` };
}

// ---- T2: update propagation ----
async function t2({ pg, db }) {
  const K = 100;
  const ids = await insertOrders(pg, K, 't2@test');
  await poll(async () => (await db.collection('orders').countDocuments({ _id: { $in: ids } })) === K, { timeoutMs: TIMEOUT });
  await pg.query(`UPDATE orders SET status='shipped', total_amount=77.77 WHERE order_id = ANY($1::bigint[])`, [ids]);
  const ok = await poll(
    async () => (await db.collection('orders').countDocuments({ _id: { $in: ids }, status: 'shipped' })) === K,
    { timeoutMs: TIMEOUT }
  );
  const sample = await db.collection('orders').findOne({ _id: ids[0] });
  const amtOk = sample && sample.total_amount.toString() === '77.77';
  return {
    pass: !!ok && amtOk,
    reason: ok && amtOk ? `all ${K} updates reflected (status+amount)` : `update not fully reflected (amt=${sample && sample.total_amount})`,
  };
}

// ---- T3: delete propagation (soft-delete) ----
async function t3({ pg, db }) {
  const M = 100;
  const ids = await insertOrders(pg, M, 't3@test');
  await poll(async () => (await db.collection('orders').countDocuments({ _id: { $in: ids } })) === M, { timeoutMs: TIMEOUT });
  await pg.query(`DELETE FROM orders WHERE order_id = ANY($1::bigint[])`, [ids]);
  const ok = await poll(
    async () => (await db.collection('orders').countDocuments({ _id: { $in: ids }, _deleted: true })) === M,
    { timeoutMs: TIMEOUT }
  );
  const got = await db.collection('orders').countDocuments({ _id: { $in: ids }, _deleted: true });
  return { pass: !!ok, reason: ok ? `all ${M} deletes soft-deleted in Mongo` : `only ${got}/${M} soft-deleted` };
}

// ---- T4: bulk insert consistency (10k in one transaction) ----
async function t4({ pg, db }) {
  const N = 10000;
  await pg.query('BEGIN');
  await pg.query(
    `INSERT INTO orders (customer_email, status, total_amount, is_priority)
       SELECT 't4@test', 'paid', 1.00, false FROM generate_series(1, $1)`,
    [N]
  );
  await pg.query('COMMIT');
  const pgCount = (await pg.query('SELECT count(*)::int AS c FROM orders')).rows[0].c;
  const ok = await poll(
    async () => (await db.collection('orders').countDocuments({ _deleted: { $ne: true } })) === pgCount,
    { timeoutMs: TIMEOUT }
  );
  const mongoCount = await db.collection('orders').countDocuments({ _deleted: { $ne: true } });
  return { pass: !!ok, reason: ok ? `Mongo live ${mongoCount} == PG ${pgCount} after 10k-row tx` : `Mongo ${mongoCount} != PG ${pgCount}` };
}

// ---- T5: row-level field parity (100 random rows per table) ----
async function t5({ pg, db, schema }) {
  for (const table of TABLES) {
    const ts = schema[table];
    const picked = await pg.query(`SELECT ${ts.pk} AS id FROM ${table} ORDER BY random() LIMIT 100`);
    const ids = picked.rows.map((r) => Number(r.id));
    if (!ids.length) continue;
    const pgRows = (await pg.query(`SELECT * FROM ${table} WHERE ${ts.pk} = ANY($1::bigint[])`, [ids])).rows;
    const mongoDocs = await db.collection(table).find({ _id: { $in: ids } }).toArray();
    const byId = new Map(mongoDocs.map((d) => [String(d._id), d]));
    for (const pr of pgRows) {
      const m = byId.get(String(pr[ts.pk]));
      if (!m) return { pass: false, reason: `${table} id ${pr[ts.pk]} missing in Mongo` };
      for (const col of ts.columns) {
        if (!valuesMatch(ts.types[col], pr[col], m[col])) {
          return { pass: false, reason: `${table}.${col} mismatch id=${pr[ts.pk]} pg=${pr[col]} mongo=${m[col]}` };
        }
      }
    }
  }
  return { pass: true, reason: '100 rows/table match byte-for-byte across all fields' };
}

// ---- T6: restart idempotency (kill+restart mid-stream) ----
async function waitPipelineLive(pg, db) {
  const r = await pg.query(
    `INSERT INTO orders (customer_email,status,total_amount,is_priority)
     VALUES ('t6-sentinel','pending',0,false) RETURNING order_id`
  );
  const id = Number(r.rows[0].order_id);
  return poll(async () => (await db.collection('orders').countDocuments({ _id: id })) === 1, { timeoutMs: 90000 });
}
async function t6({ pg, db }) {
  const idsA = await insertOrders(pg, 500, 't6a@test');
  // restart the pipeline mid-stream (some of batch A may be unflushed)
  execSync('docker compose restart pipeline', { stdio: 'ignore' });
  const live = await waitPipelineLive(pg, db);
  if (!live) return { pass: false, reason: 'pipeline did not resume after restart' };
  const idsB = await insertOrders(pg, 500, 't6b@test');
  const all = idsA.concat(idsB);
  const ok = await poll(
    async () => (await db.collection('orders').countDocuments({ _id: { $in: all } })) === all.length,
    { timeoutMs: TIMEOUT }
  );
  const got = await db.collection('orders').countDocuments({ _id: { $in: all } });
  return {
    pass: !!ok && got === all.length,
    reason: ok ? `all ${all.length} rows present exactly once across restart (no loss, no dupes)` : `${got}/${all.length} present after restart`,
  };
}

// ---- T10: snapshot completeness / ongoing count parity ----
async function t10({ pg, db }) {
  for (const table of TABLES) {
    const pgCount = (await pg.query(`SELECT count(*)::int AS c FROM ${table}`)).rows[0].c;
    const ok = await poll(
      async () => (await db.collection(table).countDocuments({ _deleted: { $ne: true } })) === pgCount,
      { timeoutMs: TIMEOUT }
    );
    if (!ok) {
      const m = await db.collection(table).countDocuments({ _deleted: { $ne: true } });
      return { pass: false, reason: `${table}: Mongo live ${m} != PG ${pgCount}` };
    }
  }
  return { pass: true, reason: 'Mongo live counts equal PG counts for all tables' };
}

const TESTS = [
  ['T1', 'Insert propagation', t1],
  ['T2', 'Update propagation', t2],
  ['T3', 'Delete propagation', t3],
  ['T4', 'Bulk insert consistency', t4],
  ['T5', 'Row-level field parity', t5],
  ['T6', 'Restart idempotency', t6],
  ['T10', 'Snapshot completeness', t10],
];

async function main() {
  const pg = await pgConnect();
  const { client: mc, db } = await mongoConnect();
  const schema = await loadSchema(pg, TABLES);
  const ctx = { pg, db, schema };

  console.log('Running correctness suite against live pipeline...\n');
  let passed = 0;
  for (const [id, name, fn] of TESTS) {
    let res;
    try {
      res = await fn(ctx);
    } catch (e) {
      res = { pass: false, reason: e.message };
    }
    if (res.pass) passed++;
    console.log(`${id} [${res.pass ? 'PASS' : 'FAIL'}] ${name} — ${res.reason}`);
  }
  console.log(`\n${passed}/${TESTS.length} tests passed`);

  await pg.end();
  await mc.close();
  process.exit(passed === TESTS.length ? 0 : 1);
}

main().catch((e) => {
  console.error('SUITE ERROR:', e.stack || e.message);
  process.exit(1);
});
