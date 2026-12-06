-- +goose Up
-- Collapse triple-split timestamps in labeled_records (16 columns -> 10) into
-- single integer microsecond timestamps, shrinking repo sort indexes.
DROP INDEX IF EXISTS labeled_records_uri;
DROP INDEX IF EXISTS labeled_records_lookup;
DROP INDEX IF EXISTS labeled_records_repo_sort;
DROP INDEX IF EXISTS labeled_records_repo_collection_sort;

CREATE TABLE labeled_records_v19 (
    id INTEGER PRIMARY KEY,
    uri TEXT NOT NULL,
    repo TEXT NOT NULL GENERATED ALWAYS AS (substr(uri, 6, instr(substr(uri, 6), '/') - 1)) VIRTUAL,
    collection_id INTEGER NOT NULL REFERENCES record_collections(id),
    cid TEXT NOT NULL DEFAULT '',
    created_us INTEGER,
    latest_us INTEGER NOT NULL DEFAULT 0,
    sort_us INTEGER NOT NULL DEFAULT 0,
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
    next_lookup INTEGER NOT NULL DEFAULT (unixepoch())
);

INSERT INTO labeled_records_v19 (
    id, uri, collection_id, cid,
    created_us, latest_us, sort_us,
    deleted, next_lookup
)
SELECT
    id, uri, collection_id, cid,
    CASE
        WHEN created_sec IS NULL THEN NULL
        ELSE created_sec * 1000000 + created_nsec / 1000
    END,
    latest_sec * 1000000 + latest_nsec / 1000,
    sort_sec * 1000000 + sort_nsec / 1000,
    deleted, next_lookup
FROM labeled_records;

DROP TABLE labeled_records;
ALTER TABLE labeled_records_v19 RENAME TO labeled_records;

CREATE UNIQUE INDEX labeled_records_uri
    ON labeled_records (uri);
CREATE INDEX labeled_records_lookup
    ON labeled_records (next_lookup, id);
CREATE INDEX labeled_records_repo_sort
    ON labeled_records (repo, deleted, sort_us DESC, id DESC);
CREATE INDEX labeled_records_repo_collection_sort
    ON labeled_records (repo, collection_id, deleted, sort_us DESC, id DESC);

-- +goose Down
SELECT 1;
