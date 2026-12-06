-- +goose Up
-- Simplify label_events: intern value into label_values(id), collapse 7 split
-- timestamp columns into 3 integer microsecond columns (created_us, expires_us,
-- received_us), add a VIRTUAL subject_did column for clean account filtering,
-- and rebuild indexes sequentially after the bulk copy.
DROP INDEX IF EXISTS label_events_canonical_hash;
DROP INDEX IF EXISTS label_events_sequence_batch;
DROP INDEX IF EXISTS label_events_labeler_created;
DROP INDEX IF EXISTS label_events_subject_created;
DROP INDEX IF EXISTS label_events_record_applications;

CREATE TABLE label_events_v20 (
    id INTEGER PRIMARY KEY,
    sequence INTEGER,
    upstream_sequence INTEGER NOT NULL,
    batch_position INTEGER NOT NULL CHECK (batch_position >= 0),
    labeler_id INTEGER NOT NULL REFERENCES labeler_ids(id),
    subject_did TEXT NOT NULL GENERATED ALWAYS AS (
        CASE
            WHEN subject_uri GLOB 'did:*' AND instr(subject_uri, '/') = 0 THEN subject_uri
            WHEN subject_uri GLOB 'at://did:*/*' THEN substr(subject_uri, 6, instr(substr(subject_uri, 6), '/') - 1)
            ELSE ''
        END
    ) VIRTUAL,
    subject_uri TEXT NOT NULL CHECK (length(subject_uri) > 0),
    subject_cid TEXT NOT NULL,
    value_id INTEGER NOT NULL REFERENCES label_values(id),
    negated INTEGER NOT NULL,
    created_us INTEGER NOT NULL,
    expires_us INTEGER,
    received_us INTEGER NOT NULL,
    signature BLOB,
    raw_cbor BLOB,
    via INTEGER NOT NULL DEFAULT 0 CHECK (via IN (0, 1)),
    canonical_hash BLOB NOT NULL
);

INSERT INTO label_events_v20 (
    id, sequence, upstream_sequence, batch_position, labeler_id,
    subject_uri, subject_cid, value_id, negated,
    created_us, expires_us, received_us,
    signature, raw_cbor, via, canonical_hash
)
SELECT
    e.id, e.sequence, e.upstream_sequence, e.batch_position, e.labeler_id,
    e.subject_uri, e.subject_cid, v.id, e.negated,
    e.created_sec * 1000000 + e.created_nsec / 1000,
    CASE
        WHEN e.expires_sec IS NULL THEN NULL
        WHEN e.expires_sec >= 9223372036854 THEN 9223372036854775807
        ELSE e.expires_sec * 1000000 + e.expires_nsec / 1000
    END,
    e.received_sec * 1000000 + e.received_nsec / 1000,
    e.signature, e.raw_cbor, e.via, e.canonical_hash
FROM label_events e
JOIN label_values v ON v.value = e.value;

DROP TABLE label_events;
ALTER TABLE label_events_v20 RENAME TO label_events;

CREATE UNIQUE INDEX label_events_canonical_hash
    ON label_events (canonical_hash);
CREATE UNIQUE INDEX label_events_sequence_batch
    ON label_events (sequence, batch_position)
    WHERE sequence IS NOT NULL;
CREATE INDEX label_events_labeler_created
    ON label_events (labeler_id, created_us DESC, id DESC);
CREATE INDEX label_events_subject_created
    ON label_events (subject_uri, created_us DESC, id DESC);
CREATE INDEX label_events_record_applications
    ON label_events (labeler_id, value_id, created_us DESC, id DESC)
    WHERE negated = 0
      AND subject_uri GLOB 'at://*/*/*'
      AND subject_uri NOT GLOB 'at://*/app.bsky.actor.profile/self';

-- +goose Down
SELECT 1;
