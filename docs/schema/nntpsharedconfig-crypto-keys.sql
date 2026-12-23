-- Additive nntpsharedconfig columns for the centrally managed X-Trace and Redis account-cache AES-256 keys.
-- Operator-applied only (no application migration runner). Safe to re-run.
-- Each key is generated inside MySQL with RANDOM_BYTES(32) and stored as 64 lowercase hex characters.
-- An existing non-empty key is never replaced. The two keys are generated independently.
--
-- After applying, every VectorNNTPD host that reads nntpsharedconfig expects these columns on SELECT.

DELIMITER //

DROP PROCEDURE IF EXISTS vectornntpd_add_nntpsharedconfig_crypto_keys //
CREATE PROCEDURE vectornntpd_add_nntpsharedconfig_crypto_keys()
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'nntpsharedconfig'
      AND COLUMN_NAME = 'xtracekey'
  ) THEN
    ALTER TABLE nntpsharedconfig
      ADD COLUMN xtracekey VARCHAR(64) NULL DEFAULT NULL
        COMMENT 'Central POST X-Trace AES-256 key as 64 hex characters'
        AFTER maxartsize;
  END IF;

  IF NOT EXISTS (
    SELECT 1 FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'nntpsharedconfig'
      AND COLUMN_NAME = 'accountcacheencryptionkey'
  ) THEN
    ALTER TABLE nntpsharedconfig
      ADD COLUMN accountcacheencryptionkey VARCHAR(64) NULL DEFAULT NULL
        COMMENT 'Central Redis account-cache AES-256 key as 64 hex characters'
        AFTER xtracekey;
  END IF;

  UPDATE nntpsharedconfig
     SET xtracekey = LOWER(HEX(RANDOM_BYTES(32)))
   WHERE xtracekey IS NULL OR TRIM(xtracekey) = '';

  UPDATE nntpsharedconfig
     SET accountcacheencryptionkey = LOWER(HEX(RANDOM_BYTES(32)))
   WHERE accountcacheencryptionkey IS NULL OR TRIM(accountcacheencryptionkey) = '';

  IF EXISTS (
    SELECT 1 FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'nntpsharedconfig'
      AND COLUMN_NAME = 'xtracekey'
      AND IS_NULLABLE = 'YES'
  ) AND NOT EXISTS (SELECT 1 FROM nntpsharedconfig WHERE xtracekey IS NULL) THEN
    ALTER TABLE nntpsharedconfig
      MODIFY COLUMN xtracekey VARCHAR(64) NOT NULL
        COMMENT 'Central POST X-Trace AES-256 key as 64 hex characters';
  END IF;

  IF EXISTS (
    SELECT 1 FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'nntpsharedconfig'
      AND COLUMN_NAME = 'accountcacheencryptionkey'
      AND IS_NULLABLE = 'YES'
  ) AND NOT EXISTS (SELECT 1 FROM nntpsharedconfig WHERE accountcacheencryptionkey IS NULL) THEN
    ALTER TABLE nntpsharedconfig
      MODIFY COLUMN accountcacheencryptionkey VARCHAR(64) NOT NULL
        COMMENT 'Central Redis account-cache AES-256 key as 64 hex characters';
  END IF;
END //

DELIMITER ;

CALL vectornntpd_add_nntpsharedconfig_crypto_keys();
DROP PROCEDURE IF EXISTS vectornntpd_add_nntpsharedconfig_crypto_keys;
