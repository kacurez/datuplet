-- Warehouse FGA grants need the lakekeeper warehouse id, not the name.
ALTER TABLE previews ADD COLUMN warehouse_id TEXT NOT NULL DEFAULT '';
