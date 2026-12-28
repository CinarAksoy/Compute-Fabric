ALTER TABLE attempts ADD COLUMN profile_revision text CHECK (profile_revision IS NULL OR profile_revision ~ '^[0-9a-f]{64}$');
ALTER TABLE attempts ADD COLUMN image_digest text CHECK (image_digest IS NULL OR image_digest ~ '^sha256:[0-9a-f]{64}$');
