'use strict';

// Batcher: accumulates change events and collapses to last-write-wins per
// primary key within a flush window, so at most one operation per _id reaches
// the sink per batch — which is exactly what makes an unordered bulkWrite safe.
//
// It is deliberately storage-agnostic: it holds neutral
// { table, op, id, fields?, commitTimeMs } events and knows nothing about
// MongoDB or Postgres. That keeps the source-decode, batching, and sink-write
// concerns in separate units.

class Batcher {
  constructor(tables) {
    this.tables = tables; // FK-safe apply order: parents before children
    this.map = new Map(); // `${table}:${id}` -> latest event for that key
  }

  get size() {
    return this.map.size;
  }

  add(event) {
    this.map.set(`${event.table}:${event.id.toString()}`, event);
  }

  // Drain everything buffered. Returns events grouped by table in FK-safe order,
  // the total row count, and the latest commit time. Clears synchronously (the
  // caller relies on the batch being empty immediately after this returns).
  drain() {
    const entries = [...this.map.values()];
    this.map.clear();

    const byTable = new Map();
    let maxCommitMs = 0;
    for (const e of entries) {
      if (!byTable.has(e.table)) byTable.set(e.table, []);
      byTable.get(e.table).push(e);
      if (e.commitTimeMs && e.commitTimeMs > maxCommitMs) maxCommitMs = e.commitTimeMs;
    }

    const groups = this.tables.filter((t) => byTable.has(t)).map((t) => [t, byTable.get(t)]);
    return { groups, count: entries.length, maxCommitMs };
  }
}

module.exports = { Batcher };
