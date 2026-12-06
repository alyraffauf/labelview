-- +goose Up
-- Collapse triple-split timestamps in account_label_state (25 columns -> 16)
-- into single integer microsecond timestamps, shrinking every index from 6
-- columns to 4.
DROP INDEX IF EXISTS account_label_state_key;
DROP INDEX IF EXISTS account_label_state_ever;
DROP INDEX IF EXISTS account_label_state_active;
DROP INDEX IF EXISTS account_label_did_applications;
DROP INDEX IF EXISTS account_label_profile_applications;

CREATE TABLE account_label_state_v18 (
    id INTEGER PRIMARY KEY,
    labeler_id INTEGER NOT NULL REFERENCES labeler_ids(id),
    value_id INTEGER NOT NULL REFERENCES label_values(id),
    account_did TEXT NOT NULL,

    did_us INTEGER NOT NULL DEFAULT 0,
    did_upstream_seq INTEGER NOT NULL DEFAULT 0,
    did_batch_pos INTEGER NOT NULL DEFAULT 0,
    did_event_id INTEGER NOT NULL DEFAULT 0,
    did_until_us INTEGER,

    profile_us INTEGER NOT NULL DEFAULT 0,
    profile_upstream_seq INTEGER NOT NULL DEFAULT 0,
    profile_batch_pos INTEGER NOT NULL DEFAULT 0,
    profile_event_id INTEGER NOT NULL DEFAULT 0,
    profile_until_us INTEGER,

    latest_us INTEGER NOT NULL,
    active_until_us INTEGER
);

INSERT INTO account_label_state_v18 (
    id, labeler_id, value_id, account_did,
    did_us, did_upstream_seq, did_batch_pos, did_event_id, did_until_us,
    profile_us, profile_upstream_seq, profile_batch_pos, profile_event_id, profile_until_us,
    latest_us, active_until_us
)
SELECT
    id, labeler_id, value_id, account_did,
    did_sec * 1000000 + did_nsec / 1000,
    did_upstream_seq, did_batch_pos, did_event_id,
    CASE
        WHEN did_until_sec IS NULL THEN NULL
        WHEN did_until_sec >= 9223372036854 THEN 9223372036854775807
        ELSE did_until_sec * 1000000 + did_until_nsec / 1000
    END,
    profile_sec * 1000000 + profile_nsec / 1000,
    profile_upstream_seq, profile_batch_pos, profile_event_id,
    CASE
        WHEN profile_until_sec IS NULL THEN NULL
        WHEN profile_until_sec >= 9223372036854 THEN 9223372036854775807
        ELSE profile_until_sec * 1000000 + profile_until_nsec / 1000
    END,
    latest_sec * 1000000 + latest_nsec / 1000,
    CASE
        WHEN active_until_sec IS NULL THEN NULL
        WHEN active_until_sec >= 9223372036854 THEN 9223372036854775807
        ELSE active_until_sec * 1000000 + active_until_nsec / 1000
    END
FROM account_label_state;

DROP TABLE account_label_state;
ALTER TABLE account_label_state_v18 RENAME TO account_label_state;

CREATE UNIQUE INDEX account_label_state_key
    ON account_label_state (labeler_id, value_id, account_did);
CREATE INDEX account_label_state_ever
    ON account_label_state (labeler_id, value_id, latest_us DESC, id DESC);
CREATE INDEX account_label_state_active
    ON account_label_state (labeler_id, value_id, latest_us DESC, id DESC)
    WHERE active_until_us IS NOT NULL;
CREATE INDEX account_label_did_applications
    ON account_label_state (labeler_id, value_id, did_us DESC, id DESC)
    WHERE did_until_us IS NOT NULL;
CREATE INDEX account_label_profile_applications
    ON account_label_state (labeler_id, value_id, profile_us DESC, id DESC)
    WHERE profile_until_us IS NOT NULL;

-- +goose Down
SELECT 1;
