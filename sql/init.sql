CREATE TABLE IF NOT EXISTS measurements (
    station_id TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    temperature_c DOUBLE PRECISION NOT NULL,
    humidity_pct DOUBLE PRECISION,
    wind_kmh DOUBLE PRECISION,
    source TEXT NOT NULL CHECK (source IN ('archive', 'current', 'simulation')),
    PRIMARY KEY (station_id, observed_at),
    CHECK (humidity_pct IS NULL OR humidity_pct BETWEEN 0 AND 100),
    CHECK (wind_kmh IS NULL OR wind_kmh >= 0)
);

CREATE TABLE IF NOT EXISTS rejected_measurements (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    source TEXT NOT NULL,
    reason TEXT NOT NULL,
    payload JSONB NOT NULL
);
