'use strict';

// Central config. Every meaningful knob is an env var so it can be changed
// live during the interview without touching code (assignment 5.3 / 10).

function num(name, def) {
  const v = process.env[name];
  return v === undefined || v === '' ? def : Number(v);
}
function str(name, def) {
  const v = process.env[name];
  return v === undefined || v === '' ? def : v;
}

const config = {
  pg: {
    host: str('PGHOST', 'localhost'),
    port: num('PGPORT', 5432),
    user: str('PGUSER', 'cdc'),
    password: str('PGPASSWORD', 'cdc'),
    database: str('PGDATABASE', 'shop'),
  },
  mongo: {
    url: str('MONGO_URL', 'mongodb://localhost:27017'),
    db: str('MONGO_DB', 'shop'),
    writeConcern: str('MONGO_WRITE_CONCERN', '1'), // "1" or "majority"
    poolSize: num('MONGO_POOL_SIZE', 10),
  },
  cdc: {
    slotName: str('SLOT_NAME', 'cdc_slot'),
    publication: str('PUBLICATION_NAME', 'cdc_pub'),
    // Tables captured, in FK-safe order (parents before children) for inserts.
    tables: ['orders', 'order_items'],
  },
  tuning: {
    batchSize: num('BATCH_SIZE', 1000),
    flushIntervalMs: num('FLUSH_INTERVAL_MS', 200),
    queueMax: num('QUEUE_MAX', 20000),
    snapshotChunkSize: num('SNAPSHOT_CHUNK_SIZE', 10000),
    metricsIntervalMs: num('METRICS_INTERVAL_MS', 5000),
    statusIntervalMs: num('STATUS_INTERVAL_MS', 10000),
  },
};

// Per-table primary key + the column we treat as Mongo _id.
config.cdc.tableKeys = {
  orders: 'order_id',
  order_items: 'item_id',
};

// Write concern as the mongodb driver expects it ("majority" string or int).
config.mongo.writeConcernValue =
  config.mongo.writeConcern === 'majority' ? 'majority' : Number(config.mongo.writeConcern);

module.exports = { config };
