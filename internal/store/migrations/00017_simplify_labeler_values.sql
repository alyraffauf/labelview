-- +goose Up
-- Intern labeler_values.value into label_values(id) and collapse split
-- (sec, nsec) timestamps into single integer microsecond timestamps.
DROP INDEX IF EXISTS labeler_values_latest;

INSERT OR IGNORE INTO label_values (value)
SELECT DISTINCT value FROM labeler_values;

CREATE TABLE labeler_values_v17 (
    labeler_id INTEGER NOT NULL REFERENCES labeler_ids(id),
    value_id INTEGER NOT NULL REFERENCES label_values(id),
    applied_count INTEGER NOT NULL DEFAULT 0,
    negated_count INTEGER NOT NULL DEFAULT 0,
    first_us INTEGER NOT NULL,
    latest_us INTEGER NOT NULL,
    PRIMARY KEY (labeler_id, value_id)
) WITHOUT ROWID;

INSERT INTO labeler_values_v17 (
    labeler_id, value_id, applied_count, negated_count, first_us, latest_us
)
SELECT
    lv.labeler_id,
    v.id,
    lv.applied_count,
    lv.negated_count,
    lv.first_sec * 1000000 + lv.first_nsec / 1000,
    lv.latest_sec * 1000000 + lv.latest_nsec / 1000
FROM labeler_values lv
JOIN label_values v ON v.value = lv.value;

DROP TABLE labeler_values;
ALTER TABLE labeler_values_v17 RENAME TO labeler_values;

CREATE INDEX labeler_values_latest
    ON labeler_values (labeler_id, latest_us DESC, value_id ASC);

-- +goose Down
SELECT 1;
