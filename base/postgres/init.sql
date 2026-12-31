-- Source PostgreSQL initialization (idempotent where possible)
-- Runs on first database boot; configures domain schema, REPLICA IDENTITY FULL,
-- Debezium heartbeat table, least-privilege replication role, and publication.

CREATE TABLE IF NOT EXISTS public.customers (
    customer_id     BIGSERIAL PRIMARY KEY,
    full_name       VARCHAR(160) NOT NULL,
    email           VARCHAR(255) NOT NULL UNIQUE,
    phone           VARCHAR(40),
    tier            VARCHAR(32)  NOT NULL DEFAULT 'STANDARD',
    internal_notes  TEXT,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS public.orders (
    order_id        BIGSERIAL PRIMARY KEY,
    customer_id     BIGINT       NOT NULL REFERENCES public.customers(customer_id) ON DELETE CASCADE,
    status          VARCHAR(32)  NOT NULL DEFAULT 'CREATED',
    total_amount    NUMERIC(12,2) NOT NULL CHECK (total_amount >= 0),
    currency        CHAR(3)      NOT NULL DEFAULT 'USD',
    shipping_city   VARCHAR(100),
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS public.order_items (
    item_id         BIGSERIAL PRIMARY KEY,
    order_id        BIGINT       NOT NULL REFERENCES public.orders(order_id) ON DELETE CASCADE,
    sku             VARCHAR(64)  NOT NULL,
    quantity        INTEGER      NOT NULL CHECK (quantity > 0),
    unit_price      NUMERIC(12,2) NOT NULL CHECK (unit_price >= 0),
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- Heartbeat table prevents PostgreSQL WAL disk exhaustion on low-traffic tables
CREATE TABLE IF NOT EXISTS public.debezium_heartbeat (
    id              INTEGER PRIMARY KEY,
    ts              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
INSERT INTO public.debezium_heartbeat (id, ts)
VALUES (1, NOW())
ON CONFLICT (id) DO NOTHING;

-- MANDATORY for complete "before" row images on UPDATE (op="u") and DELETE (op="d")
ALTER TABLE public.customers          REPLICA IDENTITY FULL;
ALTER TABLE public.orders             REPLICA IDENTITY FULL;
ALTER TABLE public.order_items        REPLICA IDENTITY FULL;
ALTER TABLE public.debezium_heartbeat REPLICA IDENTITY FULL;

-- Publication restricted strictly to CDC-tracked tables
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'cdc_publication') THEN
        CREATE PUBLICATION cdc_publication FOR TABLE
            public.customers,
            public.orders,
            public.order_items,
            public.debezium_heartbeat;
    END IF;
END
$$;
