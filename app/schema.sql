CREATE TABLE IF NOT EXISTS users (
  id            text PRIMARY KEY,
  role          text NOT NULL CHECK (role IN ('customer','restaurant','rider','admin')),
  email         text UNIQUE,
  password_hash text,
  name          text NOT NULL,
  lat           double precision,
  lng           double precision,
  created_at    timestamptz NOT NULL DEFAULT now()
);

-- load = number of live offers (pending or accepted) held by this rider.
-- The CHECK makes "more orders than capacity" impossible at database level.
CREATE TABLE IF NOT EXISTS riders (
  id       text PRIMARY KEY REFERENCES users(id),
  capacity int  NOT NULL DEFAULT 2 CHECK (capacity >= 1),
  load     int  NOT NULL DEFAULT 0,
  CONSTRAINT load_within_capacity CHECK (load >= 0 AND load <= capacity)
);

CREATE TABLE IF NOT EXISTS orders (
  id              text PRIMARY KEY,
  customer_id     text NOT NULL REFERENCES users(id),
  restaurant_id   text NOT NULL REFERENCES users(id),
  rider_id        text REFERENCES riders(id),
  status          text NOT NULL DEFAULT 'PLACED'
                  CHECK (status IN ('PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED','CANCELLED')),
  payment_status  text NOT NULL DEFAULT 'PENDING'
                  CHECK (payment_status IN ('PENDING','PAID','REFUND_DUE')),
  total           numeric(12,2) NOT NULL CHECK (total > 0),
  items           jsonb NOT NULL,
  pickup_lat      double precision NOT NULL,
  pickup_lng      double precision NOT NULL,
  drop_lat        double precision NOT NULL,
  drop_lng        double precision NOT NULL,
  idempotency_key text NOT NULL,
  request_hash    text NOT NULL,
  created_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
  updated_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (customer_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS orders_waiting ON orders (created_at) WHERE status = 'READY' AND rider_id IS NULL;
CREATE INDEX IF NOT EXISTS orders_by_rider ON orders (rider_id);
CREATE INDEX IF NOT EXISTS orders_by_customer ON orders (customer_id, created_at DESC);

CREATE TABLE IF NOT EXISTS offers (
  id         text PRIMARY KEY,
  order_id   text NOT NULL REFERENCES orders(id),
  rider_id   text NOT NULL REFERENCES riders(id),
  status     text NOT NULL DEFAULT 'PENDING'
             CHECK (status IN ('PENDING','ACCEPTED','COMPLETED','EXPIRED','CANCELLED')),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  expires_at timestamptz NOT NULL
);
-- One order can never be held by two riders.
CREATE UNIQUE INDEX IF NOT EXISTS one_live_offer_per_order
  ON offers (order_id) WHERE status IN ('PENDING','ACCEPTED','COMPLETED');
CREATE INDEX IF NOT EXISTS offers_pending_by_rider ON offers (rider_id) WHERE status = 'PENDING';
CREATE INDEX IF NOT EXISTS offers_pending_expiry ON offers (expires_at) WHERE status = 'PENDING';
CREATE INDEX IF NOT EXISTS offers_by_order ON offers (order_id);

CREATE TABLE IF NOT EXISTS order_events (
  id       bigserial PRIMARY KEY,
  order_id text NOT NULL REFERENCES orders(id),
  event    text NOT NULL,
  actor    text NOT NULL,
  at       timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS order_events_by_order ON order_events (order_id, id);

CREATE TABLE IF NOT EXISTS webhook_events (
  id          text PRIMARY KEY,
  order_id    text NOT NULL,
  received_at timestamptz NOT NULL DEFAULT now()
);
