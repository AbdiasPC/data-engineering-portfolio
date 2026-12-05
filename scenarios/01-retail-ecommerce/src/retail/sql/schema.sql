-- Store database for the retail scenario: what the shop's own application
-- would keep. The data team only reads from it.
--
-- Two kinds of time:
--   * business timestamps (purchased_at, shipped_at, ...) are *simulated*
--     local time, carried over from Olist and shifted forward;
--   * updated_at is *technical* time: the real moment a row last changed,
--     set by the database. Incremental extraction uses it as a watermark.
--
-- Rows are never hard-deleted: deleted_at marks soft deletes, so watermark
-- extraction can see them.

CREATE SCHEMA IF NOT EXISTS shop;

CREATE OR REPLACE FUNCTION shop.touch_updated_at() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END;
$$;

CREATE TABLE shop.customers (
    customer_id        text PRIMARY KEY,
    customer_unique_id text NOT NULL,   -- the real person; customer_id is per order
    zip_prefix         text,
    city               text,
    state              text,
    updated_at         timestamptz NOT NULL DEFAULT now(),
    deleted_at         timestamptz
);

-- Reference data: one map point per zip-code prefix (from Olist's location file).
CREATE TABLE shop.zip_codes (
    zip_prefix text PRIMARY KEY,
    lat        double precision NOT NULL,
    lng        double precision NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz
);

CREATE TABLE shop.sellers (
    seller_id  text PRIMARY KEY,
    zip_prefix text,
    city       text,
    state      text,
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz
);

CREATE TABLE shop.products (
    product_id  text PRIMARY KEY,
    category    text,
    category_en text,
    list_price  numeric(12, 2),        -- changes over time in the replay
    price_updated_at timestamp,        -- simulated time of the last price change (null: original)
    weight_g    integer,
    length_cm   integer,
    height_cm   integer,
    width_cm    integer,
    updated_at  timestamptz NOT NULL DEFAULT now(),
    deleted_at  timestamptz
);

CREATE TABLE shop.orders (
    order_id              text PRIMARY KEY,
    customer_id           text NOT NULL REFERENCES shop.customers,
    status                text NOT NULL CHECK (status IN (
                              'created', 'approved', 'shipped', 'delivered',
                              'canceled', 'unavailable', 'invoiced', 'processing')),
    purchased_at          timestamp NOT NULL,
    approved_at           timestamp,
    shipped_at            timestamp,
    delivered_at          timestamp,
    estimated_delivery_at timestamp,
    updated_at            timestamptz NOT NULL DEFAULT now(),
    deleted_at            timestamptz
);

CREATE TABLE shop.order_items (
    order_id          text NOT NULL REFERENCES shop.orders,
    order_item_id     integer NOT NULL,
    product_id        text NOT NULL REFERENCES shop.products,
    seller_id         text NOT NULL REFERENCES shop.sellers,
    shipping_limit_at timestamp,
    price             numeric(12, 2) NOT NULL,
    freight_value     numeric(12, 2) NOT NULL,
    updated_at        timestamptz NOT NULL DEFAULT now(),
    deleted_at        timestamptz,
    PRIMARY KEY (order_id, order_item_id)
);

CREATE TABLE shop.payments (
    order_id     text NOT NULL REFERENCES shop.orders,
    payment_seq  integer NOT NULL,
    payment_type text NOT NULL,
    installments integer,
    amount       numeric(12, 2) NOT NULL,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    deleted_at   timestamptz,
    PRIMARY KEY (order_id, payment_seq)
);

CREATE TABLE shop.reviews (
    review_id   text NOT NULL,          -- not unique on its own in Olist
    order_id    text NOT NULL REFERENCES shop.orders,
    score       integer NOT NULL CHECK (score BETWEEN 1 AND 5),
    created_at  timestamp NOT NULL,
    answered_at timestamp,
    updated_at  timestamptz NOT NULL DEFAULT now(),
    deleted_at  timestamptz,
    PRIMARY KEY (review_id, order_id)
);

-- Append-only log of status changes. changed_at is simulated time;
-- updated_at is when the row was written, used for extraction like elsewhere.
CREATE TABLE shop.order_status_history (
    id         bigserial PRIMARY KEY,
    order_id   text NOT NULL REFERENCES shop.orders,
    status     text NOT NULL,
    changed_at timestamp NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- Where the simulation stands: one row, read and updated by the replay.
CREATE TABLE shop.sim_state (
    id          integer PRIMARY KEY CHECK (id = 1),
    base_seed   bigint NOT NULL,
    offset_days integer NOT NULL,       -- whole-week shift applied to Olist
    clock       jsonb NOT NULL,         -- desim.SimClock.to_dict()
    updated_at  timestamptz NOT NULL DEFAULT now()
);

DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY[
        'zip_codes', 'customers', 'sellers', 'products', 'orders',
        'order_items', 'payments', 'reviews', 'sim_state']
    LOOP
        EXECUTE format(
            'CREATE TRIGGER %I BEFORE UPDATE ON shop.%I '
            'FOR EACH ROW EXECUTE FUNCTION shop.touch_updated_at()',
            t || '_touch_updated_at', t);
        IF t <> 'sim_state' THEN
            EXECUTE format('CREATE INDEX %I ON shop.%I (updated_at)', t || '_updated_at_idx', t);
        END IF;
    END LOOP;
END;
$$;

CREATE INDEX order_status_history_changed_at_idx ON shop.order_status_history (changed_at);
CREATE INDEX order_status_history_order_id_idx ON shop.order_status_history (order_id);
CREATE INDEX order_status_history_updated_at_idx ON shop.order_status_history (updated_at);
