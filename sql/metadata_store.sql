-- Postgres metadata store for ingestion. Design: not yet run against a server.

CREATE SCHEMA ingest;

CREATE TABLE ingest.source (
    source      text    PRIMARY KEY,
    type        text    NOT NULL CHECK (type IN ('api', 'database', 'file')),
    connection  text    NOT NULL,      -- host or base URL
    secret_name text    NOT NULL,      -- name in Key Vault, never the password
    enabled     boolean NOT NULL DEFAULT true
);

CREATE TABLE ingest.dataset (
    source    text NOT NULL REFERENCES ingest.source,
    dataset   text NOT NULL,
    format    text NOT NULL,
    object    text NOT NULL,           -- folder, endpoint or table to pull
    watermark text NOT NULL DEFAULT '1900-01-01',
    load_group text NOT NULL,          -- which schedule pulls it: reference, prices, positions
    PRIMARY KEY (source, dataset)
);

CREATE TABLE ingest.run_log (
    run_id      bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source      text        NOT NULL,
    dataset     text        NOT NULL,
    started_at  timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    status      text        NOT NULL DEFAULT 'running' CHECK (status IN ('running', 'succeeded', 'failed')),
    rows        bigint,
    file_path   text,
    FOREIGN KEY (source, dataset) REFERENCES ingest.dataset
);

-- What should be loaded now?
CREATE FUNCTION ingest.datasets_to_load(p_group text DEFAULT 'all')
RETURNS TABLE (source text, dataset text, type text, format text, connection text,
               secret_name text, object text, watermark text)
LANGUAGE sql AS $$
    SELECT s.source, d.dataset, s.type, d.format, s.connection, s.secret_name, d.object, d.watermark
    FROM ingest.source s JOIN ingest.dataset d USING (source)
    WHERE s.enabled AND p_group IN ('all', d.load_group)
    ORDER BY 1, 2
$$;

CREATE FUNCTION ingest.start_run(p_source text, p_dataset text)
RETURNS bigint LANGUAGE sql AS $$
    INSERT INTO ingest.run_log (source, dataset) VALUES (p_source, p_dataset) RETURNING run_id
$$;

-- The watermark moves only when the run succeeded, so a failed run is pulled again.
CREATE FUNCTION ingest.finish_run(p_run_id bigint, p_status text, p_rows bigint, p_file_path text,
                                  p_watermark text DEFAULT NULL)
RETURNS text LANGUAGE sql AS $$
    UPDATE ingest.run_log
    SET finished_at = now(), status = p_status, rows = p_rows, file_path = p_file_path
    WHERE run_id = p_run_id;

    UPDATE ingest.dataset d SET watermark = p_watermark
    FROM ingest.run_log r
    WHERE r.run_id = p_run_id AND p_status = 'succeeded' AND p_watermark IS NOT NULL
      AND d.source = r.source AND d.dataset = r.dataset;

    SELECT p_status
$$;

INSERT INTO ingest.source (source, type, connection, secret_name) VALUES
    ('bloomberg',      'file',     'sftp.example.com',        'sftp-bloomberg'),
    ('refinitiv',      'api',      'https://api.example.com', 'api-refinitiv'),
    ('ice',            'file',     'sftp.example.com',        'sftp-ice'),
    ('account_master', 'database', 'db.example.com',          'db-account-master'),
    ('custodian',      'file',     'sftp.example.com',        'sftp-custodian');

INSERT INTO ingest.dataset (source, dataset, format, object, load_group) VALUES
    ('bloomberg',      'securities', 'csv',     '/outbound/securities', 'reference'),
    ('refinitiv',      'securities', 'json',    '/v1/securities', 'reference'),
    ('ice',            'prices',     'csv',     '/outbound/prices', 'prices'),
    ('account_master', 'accounts',   'parquet', 'public.accounts', 'reference'),
    ('custodian',      'positions',  'csv',     '/outbound/positions', 'positions');
