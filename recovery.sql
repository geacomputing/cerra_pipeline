-- Apply once to an existing CERRA database before using the recovery dispatcher.
BEGIN;
ALTER TABLE downloads ADD COLUMN IF NOT EXISTS request_fingerprint text;
ALTER TABLE downloads ADD COLUMN IF NOT EXISTS retry_count integer NOT NULL DEFAULT 0;
ALTER TABLE downloads ADD COLUMN IF NOT EXISTS retry_at timestamptz;
ALTER TABLE downloads ADD COLUMN IF NOT EXISTS last_submission_at timestamptz;
ALTER TABLE blocks ADD COLUMN IF NOT EXISTS checkpoint text NOT NULL DEFAULT 'PENDING';
ALTER TABLE blocks ADD COLUMN IF NOT EXISTS dispatch_after timestamptz;
ALTER TABLE blocks ADD COLUMN IF NOT EXISTS hold_reason text;
UPDATE blocks SET checkpoint=status
WHERE checkpoint='PENDING' AND status IN ('DOWNLOADED','INTERPOLATED','MERGED','VERIFIED','VALIDATED','COMPLETED');
UPDATE blocks SET hold_reason=COALESCE(error_message, 'Block requires intervention')
WHERE hold_reason IS NULL AND (status='BLOCKED' OR starts_with(error_message, 'Deferred by dispatcher: '));
COMMIT;
