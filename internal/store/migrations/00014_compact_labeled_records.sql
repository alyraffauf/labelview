-- +goose Up
-- Compact labeled_records: make repo VIRTUAL instead of STORED, intern
-- collection into record_collections(id, nsid), and store created/latest/sort
-- timestamps as compact integers instead of 30-byte RFC 3339 TEXT strings.
-- Create all indexes (including UNIQUE uri) after the bulk copy so SQLite
-- sorts keys sequentially instead of performing random B-tree inserts.
DROP TRIGGER IF EXISTS queue_labeled_record;
DROP INDEX IF EXISTS labeled_records_lookup;
DROP INDEX IF EXISTS labeled_records_repo_sort;
DROP INDEX IF EXISTS labeled_records_repo_collection_sort;

CREATE TABLE record_collections (
    id INTEGER PRIMARY KEY,
    nsid TEXT NOT NULL UNIQUE
);

INSERT OR IGNORE INTO record_collections (nsid)
SELECT DISTINCT collection FROM labeled_records;

CREATE TABLE labeled_records_v14 (
    id INTEGER PRIMARY KEY,
    uri TEXT NOT NULL,
    repo TEXT NOT NULL GENERATED ALWAYS AS (substr(uri, 6, instr(substr(uri, 6), '/') - 1)) VIRTUAL,
    collection_id INTEGER NOT NULL REFERENCES record_collections(id),
    cid TEXT NOT NULL DEFAULT '',
    created_sec INTEGER,
    created_nsec INTEGER NOT NULL DEFAULT 0,
    created_sub TEXT NOT NULL DEFAULT '',
    latest_sec INTEGER NOT NULL DEFAULT 0,
    latest_nsec INTEGER NOT NULL DEFAULT 0,
    latest_sub TEXT NOT NULL DEFAULT '',
    sort_sec INTEGER NOT NULL DEFAULT 0,
    sort_nsec INTEGER NOT NULL DEFAULT 0,
    sort_sub TEXT NOT NULL DEFAULT '',
    deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
    next_lookup INTEGER NOT NULL DEFAULT (unixepoch())
);

INSERT INTO labeled_records_v14 (
    id, uri, collection_id, cid,
    created_sec, created_nsec, created_sub,
    latest_sec, latest_nsec, latest_sub,
    sort_sec, sort_nsec, sort_sub,
    deleted, next_lookup
)
SELECT
    r.id,
    r.uri,
    c.id,
    r.cid,
    CASE WHEN r.created_at != '' THEN unixepoch(substr(r.created_at, 1, 19)) ELSE NULL END,
    CASE
        WHEN r.created_at != '' AND substr(r.created_at, 20, 1) = '.'
        THEN CAST(substr(rtrim(substr(r.created_at, 21), 'Z') || '000000000', 1, 9) AS INTEGER)
        ELSE 0
    END,
    CASE
        WHEN r.created_at != '' AND substr(r.created_at, 20, 1) = '.' AND length(rtrim(substr(r.created_at, 21), 'Z')) > 9
        THEN rtrim(substr(rtrim(substr(r.created_at, 21), 'Z'), 10), '0')
        ELSE ''
    END,
    CASE WHEN r.latest_label_at != '' THEN coalesce(unixepoch(substr(r.latest_label_at, 1, 19)), 0) ELSE 0 END,
    CASE
        WHEN r.latest_label_at != '' AND substr(r.latest_label_at, 20, 1) = '.'
        THEN CAST(substr(rtrim(substr(r.latest_label_at, 21), 'Z') || '000000000', 1, 9) AS INTEGER)
        ELSE 0
    END,
    CASE
        WHEN r.latest_label_at != '' AND substr(r.latest_label_at, 20, 1) = '.' AND length(rtrim(substr(r.latest_label_at, 21), 'Z')) > 9
        THEN rtrim(substr(rtrim(substr(r.latest_label_at, 21), 'Z'), 10), '0')
        ELSE ''
    END,
    CASE WHEN r.sort_key != '' THEN coalesce(unixepoch(substr(r.sort_key, 1, 19)), 0) ELSE 0 END,
    CASE
        WHEN r.sort_key != '' AND substr(r.sort_key, 20, 1) = '.'
        THEN CAST(substr(rtrim(substr(r.sort_key, 21), 'Z') || '000000000', 1, 9) AS INTEGER)
        ELSE 0
    END,
    CASE
        WHEN r.sort_key != '' AND substr(r.sort_key, 20, 1) = '.' AND length(rtrim(substr(r.sort_key, 21), 'Z')) > 9
        THEN rtrim(substr(rtrim(substr(r.sort_key, 21), 'Z'), 10), '0')
        ELSE ''
    END,
    r.deleted,
    r.next_lookup
FROM labeled_records r
JOIN record_collections c ON c.nsid = r.collection;

DROP TABLE labeled_records;
ALTER TABLE labeled_records_v14 RENAME TO labeled_records;

CREATE UNIQUE INDEX labeled_records_uri
    ON labeled_records (uri);
CREATE INDEX labeled_records_lookup
    ON labeled_records (next_lookup, id);
CREATE INDEX labeled_records_repo_sort
    ON labeled_records (repo, deleted, sort_sec DESC, sort_nsec DESC, sort_sub DESC, id DESC);
CREATE INDEX labeled_records_repo_collection_sort
    ON labeled_records (repo, collection_id, deleted, sort_sec DESC, sort_nsec DESC, sort_sub DESC, id DESC);

-- +goose StatementBegin
CREATE TRIGGER queue_labeled_record AFTER INSERT ON label_events
WHEN NEW.subject_uri GLOB 'at://did:*/*/*'
  AND instr(substr(NEW.subject_uri, 6), '/') > 1
  AND instr(substr(NEW.subject_uri, instr(substr(NEW.subject_uri, 6), '/') + 6), '/') > 1
  AND length(substr(NEW.subject_uri, instr(substr(NEW.subject_uri, 6), '/') + 6))
      > instr(substr(NEW.subject_uri, instr(substr(NEW.subject_uri, 6), '/') + 6), '/')
BEGIN
    INSERT OR IGNORE INTO record_collections (nsid)
    VALUES (
        substr(
            substr(NEW.subject_uri, instr(substr(NEW.subject_uri, 6), '/') + 6),
            1,
            instr(substr(NEW.subject_uri, instr(substr(NEW.subject_uri, 6), '/') + 6), '/') - 1
        )
    );
    INSERT INTO labeled_records (
        uri, collection_id,
        latest_sec, latest_nsec, latest_sub,
        sort_sec, sort_nsec, sort_sub
    )
    VALUES (
        NEW.subject_uri,
        (
            SELECT id FROM record_collections
            WHERE nsid = substr(
                substr(NEW.subject_uri, instr(substr(NEW.subject_uri, 6), '/') + 6),
                1,
                instr(substr(NEW.subject_uri, instr(substr(NEW.subject_uri, 6), '/') + 6), '/') - 1
            )
        ),
        NEW.created_sec, NEW.created_nsec, NEW.created_sub,
        NEW.created_sec, NEW.created_nsec, NEW.created_sub
    )
    ON CONFLICT (uri) DO UPDATE SET
        latest_sec = CASE
            WHEN (excluded.latest_sec, excluded.latest_nsec, excluded.latest_sub)
               > (labeled_records.latest_sec, labeled_records.latest_nsec, labeled_records.latest_sub)
            THEN excluded.latest_sec
            ELSE labeled_records.latest_sec
        END,
        latest_nsec = CASE
            WHEN (excluded.latest_sec, excluded.latest_nsec, excluded.latest_sub)
               > (labeled_records.latest_sec, labeled_records.latest_nsec, labeled_records.latest_sub)
            THEN excluded.latest_nsec
            ELSE labeled_records.latest_nsec
        END,
        latest_sub = CASE
            WHEN (excluded.latest_sec, excluded.latest_nsec, excluded.latest_sub)
               > (labeled_records.latest_sec, labeled_records.latest_nsec, labeled_records.latest_sub)
            THEN excluded.latest_sub
            ELSE labeled_records.latest_sub
        END,
        sort_sec = CASE
            WHEN labeled_records.created_sec IS NOT NULL THEN labeled_records.created_sec
            WHEN (excluded.latest_sec, excluded.latest_nsec, excluded.latest_sub)
               > (labeled_records.sort_sec, labeled_records.sort_nsec, labeled_records.sort_sub)
            THEN excluded.latest_sec
            ELSE labeled_records.sort_sec
        END,
        sort_nsec = CASE
            WHEN labeled_records.created_sec IS NOT NULL THEN labeled_records.created_nsec
            WHEN (excluded.latest_sec, excluded.latest_nsec, excluded.latest_sub)
               > (labeled_records.sort_sec, labeled_records.sort_nsec, labeled_records.sort_sub)
            THEN excluded.latest_nsec
            ELSE labeled_records.sort_nsec
        END,
        sort_sub = CASE
            WHEN labeled_records.created_sec IS NOT NULL THEN labeled_records.created_sub
            WHEN (excluded.latest_sec, excluded.latest_nsec, excluded.latest_sub)
               > (labeled_records.sort_sec, labeled_records.sort_nsec, labeled_records.sort_sub)
            THEN excluded.latest_sub
            ELSE labeled_records.sort_sub
        END;
END;
-- +goose StatementEnd

-- +goose Down
SELECT 1;
