-- =====================================================================
-- Source schema: e-commerce (orders + order_items, FK relationship)
-- Satisfies assignment 3.1: 2 tables, FK, 6+ mixed-type columns each,
-- realistic names, enum, numeric/monetary, timestamps, boolean.
-- =====================================================================

CREATE TYPE order_status AS ENUM ('pending', 'paid', 'shipped', 'delivered', 'cancelled');

CREATE TABLE orders (
    order_id       BIGSERIAL PRIMARY KEY,
    customer_email TEXT          NOT NULL,
    status         order_status  NOT NULL DEFAULT 'pending',
    total_amount   NUMERIC(12,2) NOT NULL DEFAULT 0,
    is_priority    BOOLEAN       NOT NULL DEFAULT false,
    created_at     TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE TABLE order_items (
    item_id      BIGSERIAL     PRIMARY KEY,
    order_id     BIGINT        NOT NULL REFERENCES orders(order_id) ON DELETE CASCADE,
    product_name TEXT          NOT NULL,
    quantity     INT           NOT NULL DEFAULT 1,
    unit_price   NUMERIC(10,2) NOT NULL DEFAULT 0,
    is_gift      BOOLEAN       NOT NULL DEFAULT false,
    added_at     TIMESTAMPTZ   NOT NULL DEFAULT now()
);

-- Index for FK-side lookups (used by load test deletes and joins).
CREATE INDEX idx_order_items_order_id ON order_items (order_id);

-- ---------------------------------------------------------------------
-- Logical replication wiring.
-- REPLICA IDENTITY stays DEFAULT (primary key) on purpose: the brief's
-- sink is a PK-keyed upsert, so the PK in UPDATE/DELETE WAL records is
-- sufficient. We deliberately avoid REPLICA IDENTITY FULL, which would
-- write the whole old row (incl. TOAST) into WAL on every UPDATE/DELETE
-- and inflate WAL volume/decode CPU under load (see DESIGN.md 7.4).
--
-- pgoutput needs a PUBLICATION naming the tables to capture.
-- ---------------------------------------------------------------------
CREATE PUBLICATION cdc_pub FOR TABLE orders, order_items;
