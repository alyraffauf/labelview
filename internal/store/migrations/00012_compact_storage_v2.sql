-- +goose Up
-- Compact database storage without dropping any query capability:
-- 1. Make label_events_sequence_batch a partial unique index (WHERE sequence IS NOT NULL)
--    so millions of origin-backfilled rows (sequence IS NULL) store zero entries.
-- 2. Intern account_label_state.value into label_values(id, value) so the value
--    string is no longer duplicated across account_label_state and its 5 indexes.
-- 3. Compact labeled_records: make repo VIRTUAL instead of STORED, intern
--    collection into record_collections(id, nsid), and store created/latest/sort
--    timestamps as compact integers instead of 30-byte RFC 3339 TEXT strings.

-- 1. Partial unique index for relay-sequenced label events.
DROP INDEX IF EXISTS label_events_sequence_batch;
CREATE UNIQUE INDEX label_events_sequence_batch
    ON label_events (sequence, batch_position)
    WHERE sequence IS NOT NULL;

-- 2. Intern value strings in account_label_state.
DROP TRIGGER IF EXISTS account_label_state_on_did;
DROP TRIGGER IF EXISTS account_label_state_on_profile;
DROP INDEX IF EXISTS account_label_state_ever;
DROP INDEX IF EXISTS account_label_state_active;
DROP INDEX IF EXISTS account_label_did_applications;
DROP INDEX IF EXISTS account_label_profile_applications;

CREATE TABLE label_values (
    id INTEGER PRIMARY KEY,
    value TEXT NOT NULL UNIQUE
);

INSERT OR IGNORE INTO label_values (value)
SELECT DISTINCT value FROM labeler_values;

INSERT OR IGNORE INTO label_values (value)
SELECT DISTINCT value FROM account_label_state;

CREATE TABLE account_label_state_v12 (
    id INTEGER PRIMARY KEY,
    labeler_id INTEGER NOT NULL REFERENCES labeler_ids(id),
    value_id INTEGER NOT NULL REFERENCES label_values(id),
    account_did TEXT NOT NULL,

    did_sec INTEGER NOT NULL DEFAULT 0,
    did_nsec INTEGER NOT NULL DEFAULT 0,
    did_sub TEXT NOT NULL DEFAULT '',
    did_upstream_seq INTEGER NOT NULL DEFAULT 0,
    did_batch_pos INTEGER NOT NULL DEFAULT 0,
    did_event_id INTEGER NOT NULL DEFAULT 0,
    did_until_sec INTEGER,
    did_until_nsec INTEGER NOT NULL DEFAULT 0,

    profile_sec INTEGER NOT NULL DEFAULT 0,
    profile_nsec INTEGER NOT NULL DEFAULT 0,
    profile_sub TEXT NOT NULL DEFAULT '',
    profile_upstream_seq INTEGER NOT NULL DEFAULT 0,
    profile_batch_pos INTEGER NOT NULL DEFAULT 0,
    profile_event_id INTEGER NOT NULL DEFAULT 0,
    profile_until_sec INTEGER,
    profile_until_nsec INTEGER NOT NULL DEFAULT 0,

    latest_sec INTEGER NOT NULL,
    latest_nsec INTEGER NOT NULL DEFAULT 0,
    latest_sub TEXT NOT NULL DEFAULT '',

    active_until_sec INTEGER,
    active_until_nsec INTEGER NOT NULL DEFAULT 0,

    UNIQUE (labeler_id, value_id, account_did)
);

INSERT INTO account_label_state_v12 (
    id, labeler_id, value_id, account_did,
    did_sec, did_nsec, did_sub, did_upstream_seq, did_batch_pos, did_event_id,
    did_until_sec, did_until_nsec,
    profile_sec, profile_nsec, profile_sub, profile_upstream_seq, profile_batch_pos, profile_event_id,
    profile_until_sec, profile_until_nsec,
    latest_sec, latest_nsec, latest_sub,
    active_until_sec, active_until_nsec
)
SELECT
    a.id, a.labeler_id, v.id, a.account_did,
    a.did_sec, a.did_nsec, a.did_sub, a.did_upstream_seq, a.did_batch_pos, a.did_event_id,
    a.did_until_sec, a.did_until_nsec,
    a.profile_sec, a.profile_nsec, a.profile_sub, a.profile_upstream_seq, a.profile_batch_pos, a.profile_event_id,
    a.profile_until_sec, a.profile_until_nsec,
    a.latest_sec, a.latest_nsec, a.latest_sub,
    a.active_until_sec, a.active_until_nsec
FROM account_label_state a
JOIN label_values v ON v.value = a.value;

DROP TABLE account_label_state;
ALTER TABLE account_label_state_v12 RENAME TO account_label_state;

CREATE INDEX account_label_state_ever
    ON account_label_state (labeler_id, value_id, latest_sec DESC, latest_nsec DESC, latest_sub DESC, id DESC);
CREATE INDEX account_label_state_active
    ON account_label_state (labeler_id, value_id, latest_sec DESC, latest_nsec DESC, latest_sub DESC, id DESC)
    WHERE active_until_sec IS NOT NULL;
CREATE INDEX account_label_did_applications
    ON account_label_state (labeler_id, value_id, did_sec DESC, did_nsec DESC, did_sub DESC, id DESC)
    WHERE did_until_sec IS NOT NULL;
CREATE INDEX account_label_profile_applications
    ON account_label_state (labeler_id, value_id, profile_sec DESC, profile_nsec DESC, profile_sub DESC, id DESC)
    WHERE profile_until_sec IS NOT NULL;

-- +goose StatementBegin
CREATE TRIGGER account_label_state_on_did AFTER INSERT ON label_events
WHEN NEW.subject_uri GLOB 'did:?*:?*'
  AND instr(NEW.subject_uri, '/') = 0
BEGIN
    INSERT OR IGNORE INTO label_values (value) VALUES (NEW.value);
    INSERT INTO account_label_state (
        labeler_id, value_id, account_did,
        did_sec, did_nsec, did_sub, did_upstream_seq, did_batch_pos, did_event_id,
        did_until_sec, did_until_nsec,
        latest_sec, latest_nsec, latest_sub,
        active_until_sec, active_until_nsec
    ) VALUES (
        NEW.labeler_id,
        (SELECT id FROM label_values WHERE value = NEW.value),
        NEW.subject_uri,
        NEW.created_sec,
        NEW.created_nsec,
        NEW.created_sub,
        NEW.upstream_sequence,
        NEW.batch_position,
        NEW.id,
        CASE
            WHEN NEW.negated != 0 THEN NULL
            WHEN NEW.expires_sec IS NULL THEN 9223372036854775807
            ELSE NEW.expires_sec
        END,
        CASE
            WHEN NEW.negated = 0 AND NEW.expires_sec IS NOT NULL THEN NEW.expires_nsec
            ELSE 0
        END,
        NEW.created_sec,
        NEW.created_nsec,
        NEW.created_sub,
        CASE
            WHEN NEW.negated != 0 THEN NULL
            WHEN NEW.expires_sec IS NULL THEN 9223372036854775807
            ELSE NEW.expires_sec
        END,
        CASE
            WHEN NEW.negated = 0 AND NEW.expires_sec IS NOT NULL THEN NEW.expires_nsec
            ELSE 0
        END
    )
    ON CONFLICT (labeler_id, value_id, account_did) DO UPDATE SET
        did_sec = excluded.did_sec,
        did_nsec = excluded.did_nsec,
        did_sub = excluded.did_sub,
        did_upstream_seq = excluded.did_upstream_seq,
        did_batch_pos = excluded.did_batch_pos,
        did_event_id = excluded.did_event_id,
        did_until_sec = excluded.did_until_sec,
        did_until_nsec = excluded.did_until_nsec,
        latest_sec = CASE
            WHEN account_label_state.profile_event_id = 0
              OR (excluded.did_sec, excluded.did_nsec, excluded.did_sub)
              >= (account_label_state.profile_sec, account_label_state.profile_nsec, account_label_state.profile_sub)
            THEN excluded.did_sec
            ELSE account_label_state.profile_sec
        END,
        latest_nsec = CASE
            WHEN account_label_state.profile_event_id = 0
              OR (excluded.did_sec, excluded.did_nsec, excluded.did_sub)
              >= (account_label_state.profile_sec, account_label_state.profile_nsec, account_label_state.profile_sub)
            THEN excluded.did_nsec
            ELSE account_label_state.profile_nsec
        END,
        latest_sub = CASE
            WHEN account_label_state.profile_event_id = 0
              OR (excluded.did_sec, excluded.did_nsec, excluded.did_sub)
              >= (account_label_state.profile_sec, account_label_state.profile_nsec, account_label_state.profile_sub)
            THEN excluded.did_sub
            ELSE account_label_state.profile_sub
        END,
        active_until_sec = CASE
            WHEN excluded.did_until_sec IS NULL THEN account_label_state.profile_until_sec
            WHEN account_label_state.profile_until_sec IS NULL THEN excluded.did_until_sec
            WHEN (excluded.did_until_sec, excluded.did_until_nsec)
              >= (account_label_state.profile_until_sec, account_label_state.profile_until_nsec)
            THEN excluded.did_until_sec
            ELSE account_label_state.profile_until_sec
        END,
        active_until_nsec = CASE
            WHEN excluded.did_until_sec IS NULL THEN account_label_state.profile_until_nsec
            WHEN account_label_state.profile_until_sec IS NULL THEN excluded.did_until_nsec
            WHEN (excluded.did_until_sec, excluded.did_until_nsec)
              >= (account_label_state.profile_until_sec, account_label_state.profile_until_nsec)
            THEN excluded.did_until_nsec
            ELSE account_label_state.profile_until_nsec
        END
    WHERE account_label_state.did_event_id = 0
       OR (excluded.did_sec, excluded.did_nsec, excluded.did_sub, excluded.did_upstream_seq, excluded.did_batch_pos, excluded.did_event_id)
        > (account_label_state.did_sec, account_label_state.did_nsec, account_label_state.did_sub, account_label_state.did_upstream_seq, account_label_state.did_batch_pos, account_label_state.did_event_id);
END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER account_label_state_on_profile AFTER INSERT ON label_events
WHEN NEW.subject_uri GLOB 'at://did:?*:?*/app.bsky.actor.profile/self'
  AND length(NEW.subject_uri) > 37
  AND substr(NEW.subject_uri, length(NEW.subject_uri) - 27) = '/app.bsky.actor.profile/self'
  AND instr(substr(NEW.subject_uri, 6, length(NEW.subject_uri) - 33), '/') = 0
BEGIN
    INSERT OR IGNORE INTO label_values (value) VALUES (NEW.value);
    INSERT INTO account_label_state (
        labeler_id, value_id, account_did,
        profile_sec, profile_nsec, profile_sub, profile_upstream_seq, profile_batch_pos, profile_event_id,
        profile_until_sec, profile_until_nsec,
        latest_sec, latest_nsec, latest_sub,
        active_until_sec, active_until_nsec
    ) VALUES (
        NEW.labeler_id,
        (SELECT id FROM label_values WHERE value = NEW.value),
        substr(NEW.subject_uri, 6, length(NEW.subject_uri) - 33),
        NEW.created_sec,
        NEW.created_nsec,
        NEW.created_sub,
        NEW.upstream_sequence,
        NEW.batch_position,
        NEW.id,
        CASE
            WHEN NEW.negated != 0 THEN NULL
            WHEN NEW.expires_sec IS NULL THEN 9223372036854775807
            ELSE NEW.expires_sec
        END,
        CASE
            WHEN NEW.negated = 0 AND NEW.expires_sec IS NOT NULL THEN NEW.expires_nsec
            ELSE 0
        END,
        NEW.created_sec,
        NEW.created_nsec,
        NEW.created_sub,
        CASE
            WHEN NEW.negated != 0 THEN NULL
            WHEN NEW.expires_sec IS NULL THEN 9223372036854775807
            ELSE NEW.expires_sec
        END,
        CASE
            WHEN NEW.negated = 0 AND NEW.expires_sec IS NOT NULL THEN NEW.expires_nsec
            ELSE 0
        END
    )
    ON CONFLICT (labeler_id, value_id, account_did) DO UPDATE SET
        profile_sec = excluded.profile_sec,
        profile_nsec = excluded.profile_nsec,
        profile_sub = excluded.profile_sub,
        profile_upstream_seq = excluded.profile_upstream_seq,
        profile_batch_pos = excluded.profile_batch_pos,
        profile_event_id = excluded.profile_event_id,
        profile_until_sec = excluded.profile_until_sec,
        profile_until_nsec = excluded.profile_until_nsec,
        latest_sec = CASE
            WHEN account_label_state.did_event_id = 0
              OR (excluded.profile_sec, excluded.profile_nsec, excluded.profile_sub)
              >= (account_label_state.did_sec, account_label_state.did_nsec, account_label_state.did_sub)
            THEN excluded.profile_sec
            ELSE account_label_state.did_sec
        END,
        latest_nsec = CASE
            WHEN account_label_state.did_event_id = 0
              OR (excluded.profile_sec, excluded.profile_nsec, excluded.profile_sub)
              >= (account_label_state.did_sec, account_label_state.did_nsec, account_label_state.did_sub)
            THEN excluded.profile_nsec
            ELSE account_label_state.did_nsec
        END,
        latest_sub = CASE
            WHEN account_label_state.did_event_id = 0
              OR (excluded.profile_sec, excluded.profile_nsec, excluded.profile_sub)
              >= (account_label_state.did_sec, account_label_state.did_nsec, account_label_state.did_sub)
            THEN excluded.profile_sub
            ELSE account_label_state.did_sub
        END,
        active_until_sec = CASE
            WHEN excluded.profile_until_sec IS NULL THEN account_label_state.did_until_sec
            WHEN account_label_state.did_until_sec IS NULL THEN excluded.profile_until_sec
            WHEN (excluded.profile_until_sec, excluded.profile_until_nsec)
              >= (account_label_state.did_until_sec, account_label_state.did_until_nsec)
            THEN excluded.profile_until_sec
            ELSE account_label_state.did_until_sec
        END,
        active_until_nsec = CASE
            WHEN excluded.profile_until_sec IS NULL THEN account_label_state.did_until_nsec
            WHEN account_label_state.did_until_sec IS NULL THEN excluded.profile_until_nsec
            WHEN (excluded.profile_until_sec, excluded.profile_until_nsec)
              >= (account_label_state.did_until_sec, account_label_state.did_until_nsec)
            THEN excluded.profile_until_nsec
            ELSE account_label_state.did_until_nsec
        END
    WHERE account_label_state.profile_event_id = 0
       OR (excluded.profile_sec, excluded.profile_nsec, excluded.profile_sub, excluded.profile_upstream_seq, excluded.profile_batch_pos, excluded.profile_event_id)
        > (account_label_state.profile_sec, account_label_state.profile_nsec, account_label_state.profile_sub, account_label_state.profile_upstream_seq, account_label_state.profile_batch_pos, account_label_state.profile_event_id);
END;
-- +goose StatementEnd

-- 3. Compact labeled_records: VIRTUAL repo, interned collection_id, integer timestamps.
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

CREATE TABLE labeled_records_v12 (
    id INTEGER PRIMARY KEY,
    uri TEXT NOT NULL UNIQUE,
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

INSERT INTO labeled_records_v12 (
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
ALTER TABLE labeled_records_v12 RENAME TO labeled_records;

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
DROP INDEX IF EXISTS label_events_sequence_batch;
CREATE UNIQUE INDEX label_events_sequence_batch
    ON label_events (sequence, batch_position);
