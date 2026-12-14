CREATE TABLE IF NOT EXISTS jobs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind text NOT NULL,
    input text NOT NULL,
    priority text NOT NULL CHECK (priority IN ('high', 'normal', 'low')),
    max_attempts integer NOT NULL CHECK (max_attempts BETWEEN 1 AND 10),
    status text NOT NULL DEFAULT 'queued',
    attempts integer NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL,
    available_at timestamptz NOT NULL,
    result text NOT NULL DEFAULT '',
    last_error text NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS jobs_ready ON jobs
    ((CASE priority WHEN 'high' THEN 0 WHEN 'normal' THEN 1 ELSE 2 END), id)
    INCLUDE (available_at) WHERE status = 'queued';
