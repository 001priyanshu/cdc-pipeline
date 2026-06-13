'use strict';

// Type fidelity: convert PostgreSQL values into the right BSON types so that
// row-level field parity (assignment test T5) holds. Both the snapshot (normal
// pg query) and the stream (pgoutput parser) deliver values already parsed by
// node-postgres' type parsers, so by the time we see them: numeric -> string,
// bigint(int8) -> string, int4 -> number, timestamptz -> Date, bool -> boolean,
// text/enum/uuid -> string. We map those to BSON deliberately.

const { Long, Decimal128 } = require('mongodb');

const PG_EPOCH_MS = 946684800000; // 2000-01-01T00:00:00Z in ms since unix epoch

// Load column data types + primary key for each table from the catalog.
async function loadSchema(pgClient, tables) {
  const schema = {};
  for (const table of tables) {
    const { rows: cols } = await pgClient.query(
      `SELECT column_name, data_type
         FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = $1
        ORDER BY ordinal_position`,
      [table]
    );
    const { rows: pk } = await pgClient.query(
      `SELECT a.attname AS col
         FROM pg_index i
         JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
        WHERE i.indrelid = $1::regclass AND i.indisprimary`,
      [table]
    );
    if (!cols.length) throw new Error(`Table ${table} has no columns (missing?)`);
    if (!pk.length) throw new Error(`Table ${table} has no primary key`);
    schema[table] = {
      pk: pk[0].col,
      types: Object.fromEntries(cols.map((c) => [c.column_name, c.data_type])),
      columns: cols.map((c) => c.column_name),
    };
  }
  return schema;
}

function toBson(dataType, val) {
  if (val === null || val === undefined) return null;
  switch (dataType) {
    case 'bigint':
      return Long.fromString(String(val));
    case 'numeric':
      return Decimal128.fromString(String(val));
    case 'timestamp with time zone':
    case 'timestamp without time zone':
    case 'date':
      return val instanceof Date ? val : new Date(val);
    case 'boolean':
      return typeof val === 'boolean' ? val : val === true || val === 't' || val === 'true';
    case 'integer':
    case 'smallint':
      return typeof val === 'number' ? val : Number(val);
    case 'double precision':
    case 'real':
      return Number(val);
    case 'json':
    case 'jsonb':
      return typeof val === 'string' ? JSON.parse(val) : val;
    default:
      return val; // text, character varying, USER-DEFINED (enum), uuid -> keep as string
  }
}

// Build { id, fields } for a PG row, emitting only approved columns.
// `fields` includes the PK column as a normal field (so parity tests can match
// it by name); `id` is the BSON value used as Mongo _id.
function rowToDoc(tableSchema, approvedCols, row) {
  const fields = {};
  for (const col of approvedCols) {
    if (col in row) fields[col] = toBson(tableSchema.types[col], row[col]);
  }
  const id = toBson(tableSchema.types[tableSchema.pk], row[tableSchema.pk]);
  return { id, fields };
}

// LSN "0/1A2B3C4" -> BigInt, for lag math and monotonic comparisons.
function lsnToBigInt(lsn) {
  if (!lsn) return 0n;
  const [h, l] = lsn.split('/');
  return (BigInt('0x' + h) << 32n) + BigInt('0x' + l);
}

// The pg-logical-replication reader already normalizes commit time to
// microseconds since the Unix epoch (it adds the 2000->1970 offset internally),
// so we only divide microseconds -> milliseconds. Do NOT add the epoch again.
function commitTimeToMs(bigintMicros) {
  return Number(bigintMicros / 1000n);
}

module.exports = { loadSchema, toBson, rowToDoc, lsnToBigInt, commitTimeToMs, PG_EPOCH_MS };
