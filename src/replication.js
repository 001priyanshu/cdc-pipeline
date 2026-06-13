'use strict';

// Replication-slot lifecycle + WAL position helpers, run over a normal pg
// connection (the streaming connection is owned by LogicalReplicationService).

async function slotExists(pg, slot) {
  const { rows } = await pg.query('SELECT 1 FROM pg_replication_slots WHERE slot_name = $1', [slot]);
  return rows.length > 0;
}

// Create a logical slot for pgoutput. Creating the slot BEFORE the snapshot is
// what makes the snapshot->stream handoff lossless: from this LSN onward, WAL is
// retained, so any change made during the snapshot window is replayed on stream
// start and absorbed by idempotent upserts (assignment 4.1).
async function createSlot(pg, slot) {
  const { rows } = await pg.query(
    "SELECT lsn::text AS lsn FROM pg_create_logical_replication_slot($1, 'pgoutput')",
    [slot]
  );
  return rows[0].lsn;
}

async function dropSlot(pg, slot) {
  await pg.query('SELECT pg_drop_replication_slot($1)', [slot]);
}

async function currentWalLsn(pg) {
  const { rows } = await pg.query('SELECT pg_current_wal_lsn()::text AS lsn');
  return rows[0].lsn;
}

async function slotInfo(pg, slot) {
  const { rows } = await pg.query(
    `SELECT restart_lsn::text AS restart_lsn,
            confirmed_flush_lsn::text AS confirmed_flush_lsn,
            active
       FROM pg_replication_slots WHERE slot_name = $1`,
    [slot]
  );
  return rows[0] || null;
}

module.exports = { slotExists, createSlot, dropSlot, currentWalLsn, slotInfo };
