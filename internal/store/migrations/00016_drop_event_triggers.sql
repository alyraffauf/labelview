-- +goose Up
-- Derived projections (account_label_state, labeled_records, labeler_values)
-- are maintained directly in Go by eventWriter using in-memory ID caches and
-- per-batch aggregation, removing ~260 lines of nested SQL triggers.
DROP TRIGGER IF EXISTS account_label_state_on_did;
DROP TRIGGER IF EXISTS account_label_state_on_profile;
DROP TRIGGER IF EXISTS labeler_values_on_event;
DROP TRIGGER IF EXISTS queue_labeled_record;

-- Park any already-deactivated accounts' labeled_records so DueRecords never
-- scans past them at the head of labeled_records_lookup.
UPDATE labeled_records
SET next_lookup = 9223372036854775807
WHERE repo IN (SELECT did FROM deactivated_accounts)
  AND next_lookup != 9223372036854775807;

-- +goose Down
SELECT 1;
