-- Up Migration
-- TCMB daily exchange rates (Turkish central bank), partitioned by year.
CREATE TABLE fx_rates (
  rate_date      date          NOT NULL,
  currency       char(3)       NOT NULL,
  unit           integer       NOT NULL DEFAULT 1 CHECK (unit > 0),
  forex_buying   numeric(18,6) CHECK (forex_buying > 0),
  forex_selling  numeric(18,6) CHECK (forex_selling > 0),
  banknote_buying  numeric(18,6) CHECK (banknote_buying > 0),
  banknote_selling numeric(18,6) CHECK (banknote_selling > 0),
  fetched_at     timestamptz   NOT NULL DEFAULT now(),
  PRIMARY KEY (currency, rate_date)
);
SELECT create_hypertable('fx_rates', 'rate_date', chunk_time_interval => INTERVAL '365 days');

-- One row per ingestor, upserted every few seconds: lets the gateway/UI show throughput and drops.
CREATE TABLE ingestor_status (
  name           text PRIMARY KEY,
  source         text        NOT NULL,
  received       bigint      NOT NULL DEFAULT 0,
  written        bigint      NOT NULL DEFAULT 0,
  duplicates     bigint      NOT NULL DEFAULT 0,
  dropped        bigint      NOT NULL DEFAULT 0,
  queue_depth    integer     NOT NULL DEFAULT 0,
  ticks_per_sec  double precision NOT NULL DEFAULT 0,
  updated_at     timestamptz NOT NULL DEFAULT now()
);

-- Down Migration
DROP TABLE ingestor_status;
DROP TABLE fx_rates;
