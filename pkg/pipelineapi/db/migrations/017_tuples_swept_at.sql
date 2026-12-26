-- First clean sweep of a run or preview identity's FGA tuples; the final one
-- follows once its pods are gone.
ALTER TABLE run_tuples ADD COLUMN swept_at TIMESTAMPTZ;
ALTER TABLE previews ADD COLUMN swept_at TIMESTAMPTZ;
