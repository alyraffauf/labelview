-- +goose Up
-- Make label_events_sequence_batch a partial unique index (WHERE sequence IS NOT NULL)
-- so millions of origin-backfilled rows (sequence IS NULL) store zero index entries.
DROP INDEX IF EXISTS label_events_sequence_batch;
CREATE UNIQUE INDEX label_events_sequence_batch
    ON label_events (sequence, batch_position)
    WHERE sequence IS NOT NULL;

-- +goose Down
DROP INDEX IF EXISTS label_events_sequence_batch;
CREATE UNIQUE INDEX label_events_sequence_batch
    ON label_events (sequence, batch_position);
