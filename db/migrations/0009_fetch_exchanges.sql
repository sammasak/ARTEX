-- Exchanges of the manifest-bound WebFetch (homelab patch 4b). A row is
-- written when a request is admitted, before its dial, and completed when the
-- answer is read; status stays NULL until then and is 0 when no answer came.
-- Response headers and the body prefix are the target's bytes, stored as
-- bytes and capped in size. run_id is the manifest's run: the run's totals are
-- read back from these rows after a restart, so no foreign key may delete a
-- row: task_id is history, like llm_usage, and outlives its task.
CREATE TABLE IF NOT EXISTS fetch_exchanges (
    id               BIGSERIAL PRIMARY KEY,
    run_id           TEXT NOT NULL,
    task_id          BIGINT NOT NULL,
    at               TIMESTAMPTZ NOT NULL,
    listener         TEXT NOT NULL,
    scheme           TEXT NOT NULL,
    host             TEXT NOT NULL,
    address          TEXT NOT NULL,
    port             INTEGER NOT NULL,
    url              TEXT NOT NULL,
    status           INTEGER,
    error            TEXT NOT NULL DEFAULT '',
    response_headers BYTEA NOT NULL DEFAULT '',
    header_bytes     BIGINT NOT NULL DEFAULT 0,
    body_length      BIGINT NOT NULL DEFAULT 0,
    body_sha256      BYTEA,
    body_prefix      BYTEA NOT NULL DEFAULT '',
    CHECK (octet_length(response_headers) <= 65536),
    CHECK (octet_length(body_prefix) <= 65536),
    CHECK (port BETWEEN 1 AND 65535)
);
CREATE INDEX IF NOT EXISTS fetch_exchanges_task_idx ON fetch_exchanges (task_id, id);
CREATE INDEX IF NOT EXISTS fetch_exchanges_run_idx ON fetch_exchanges (run_id);

-- The exchanges a finding rests on. A finding's service, host and port are
-- those of its exchanges. A task with exchanges is not archived (an archive
-- deletes and renumbers its findings), so a binding lives as long as its
-- finding.
CREATE TABLE IF NOT EXISTS finding_fetch_exchanges (
    finding_id  BIGINT NOT NULL REFERENCES findings(id) ON DELETE CASCADE,
    exchange_id BIGINT NOT NULL REFERENCES fetch_exchanges(id) ON DELETE CASCADE,
    PRIMARY KEY (finding_id, exchange_id)
);
