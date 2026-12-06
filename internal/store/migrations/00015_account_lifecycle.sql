-- +goose Up
-- Track user-deactivated accounts so we stop serving their data without
-- deleting rows (allowing instant restoration on reactivation), and persist
-- the Jetstream cursor for account lifecycle events.
CREATE TABLE deactivated_accounts (
    did TEXT PRIMARY KEY,
    deactivated_at INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TABLE jetstream_state (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    cursor_us INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL DEFAULT 0
);

INSERT INTO jetstream_state (singleton, cursor_us, updated_at) VALUES (1, 0, 0);

-- +goose Down
DROP TABLE IF EXISTS jetstream_state;
DROP TABLE IF EXISTS deactivated_accounts;
