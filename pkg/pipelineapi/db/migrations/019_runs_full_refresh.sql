-- A run triggered with --full-refresh reads every input in read.mode new in full
-- again and replaces the append outputs of the components that have one.
ALTER TABLE runs ADD COLUMN full_refresh BOOLEAN NOT NULL DEFAULT false;
