-- Event delivery platform schema. Idempotent: safe to run on every deploy.

CREATE TABLE IF NOT EXISTS tenants (
  id            text PRIMARY KEY CHECK (id ~ '^[a-z0-9][a-z0-9_-]{0,62}$'),
  name          text NOT NULL,
  weight        integer NOT NULL DEFAULT 1 CHECK (weight BETWEEN 1 AND 100),
  api_key_hash  text NOT NULL UNIQUE,
  created_at    timestamptz NOT NULL DEFAULT now()
);

-- An endpoint is a partner URL owned by one tenant. The columns after "burst" are
-- shared control state (token bucket, Retry-After pause, circuit breaker). Every
-- replica reads and writes them under a row lock, so limits hold across workers.
CREATE TABLE IF NOT EXISTS endpoints (
  id                  text PRIMARY KEY CHECK (id ~ '^[a-z0-9][a-z0-9_-]{0,62}$'),
  tenant_id           text NOT NULL REFERENCES tenants(id),
  url                 text NOT NULL,
  event_types         text[],                 -- NULL = subscribed to every type
  enabled             boolean NOT NULL DEFAULT true,
  rate_per_sec        double precision CHECK (rate_per_sec IS NULL OR rate_per_sec > 0),
  burst               integer NOT NULL DEFAULT 10 CHECK (burst >= 1),
  tokens              double precision NOT NULL DEFAULT 0,
  tokens_at           timestamptz NOT NULL DEFAULT now(),
  paused_until        timestamptz,
  circuit_state       text NOT NULL DEFAULT 'closed'
                        CHECK (circuit_state IN ('closed', 'open', 'half_open')),
  circuit_open_until  timestamptz,
  probe_deadline      timestamptz,
  recent_failures     timestamptz[] NOT NULL DEFAULT '{}',
  last_status         integer,
  last_error          text,
  created_at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS endpoints_tenant ON endpoints (tenant_id);

-- Every key that has not expired is valid; deliveries carry one signature per valid key.
CREATE TABLE IF NOT EXISTS signing_keys (
  endpoint_id  text NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
  version      integer NOT NULL,
  secret       text NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now(),
  expires_at   timestamptz,
  PRIMARY KEY (endpoint_id, version)
);

CREATE TABLE IF NOT EXISTS events (
  id               bigserial PRIMARY KEY,
  tenant_id        text NOT NULL REFERENCES tenants(id),
  idempotency_key  text NOT NULL,
  partition_key    text NOT NULL,
  event_type       text NOT NULL,
  payload          jsonb NOT NULL,
  accepted_at      timestamptz NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, idempotency_key)
);

CREATE SEQUENCE IF NOT EXISTS lease_token_seq;

-- A lane is the unit of ordering: one (endpoint, partition_key) pair. Only the
-- worker holding a lane's lease may deliver its head event. "ready_at" doubles as
-- the lease expiry while leased and as the retry/backoff gate otherwise.
CREATE TABLE IF NOT EXISTS lanes (
  endpoint_id    text NOT NULL REFERENCES endpoints(id),
  partition_key  text NOT NULL,
  tenant_id      text NOT NULL REFERENCES tenants(id),
  next_seq       bigint NOT NULL,              -- last sequence number assigned
  pending        integer NOT NULL DEFAULT 0 CHECK (pending >= 0),
  parked         boolean NOT NULL DEFAULT false, -- true while the lane's events sit in the DLQ
  ready_at       timestamptz NOT NULL DEFAULT now(),
  lease_owner    text,
  lease_token    bigint,
  PRIMARY KEY (endpoint_id, partition_key)
);
CREATE INDEX IF NOT EXISTS lanes_claimable ON lanes (endpoint_id, ready_at)
  WHERE pending > 0 AND NOT parked;
CREATE INDEX IF NOT EXISTS lanes_tenant_active ON lanes (tenant_id)
  WHERE pending > 0 OR parked;

-- One row per (event, endpoint). Its id is the delivery id sent to partners; it
-- never changes across retries, so partners can de-duplicate on it.
CREATE TABLE IF NOT EXISTS deliveries (
  id                uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  event_id          bigint NOT NULL REFERENCES events(id),
  endpoint_id       text NOT NULL,
  partition_key     text NOT NULL,
  tenant_id         text NOT NULL,
  seq               bigint NOT NULL,
  status            text NOT NULL CHECK (status IN ('pending', 'delivered', 'dead')),
  attempts          integer NOT NULL DEFAULT 0,
  accepted_at       timestamptz NOT NULL,
  last_attempt_at   timestamptz,
  last_status       integer,
  last_error        text,
  last_duration_ms  integer,
  delivered_at      timestamptz,
  dead_at           timestamptz,
  dead_reason       text,
  UNIQUE (endpoint_id, partition_key, seq)
);
CREATE INDEX IF NOT EXISTS deliveries_head ON deliveries (endpoint_id, partition_key, seq)
  WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS deliveries_dead ON deliveries (tenant_id, endpoint_id, partition_key, seq)
  WHERE status = 'dead';
CREATE INDEX IF NOT EXISTS deliveries_pending_age ON deliveries (tenant_id, accepted_at)
  WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS deliveries_delivered_at ON deliveries (delivered_at)
  WHERE delivered_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS deliveries_event ON deliveries (event_id);

-- Worker heartbeats: lets the dashboard show which workers are alive or draining.
CREATE TABLE IF NOT EXISTS workers (
  id          text PRIMARY KEY,
  state       text NOT NULL,
  in_flight   integer NOT NULL DEFAULT 0,
  started_at  timestamptz NOT NULL DEFAULT now(),
  last_seen   timestamptz NOT NULL DEFAULT now()
);
