-- Additive nntpsharedconfig columns for shared RabbitMQ AMQP + Management connectivity.
-- Operator-applied only (no application migration runner). Safe to re-run: each ADD is guarded.
-- Does not overwrite existing credential columns (rabbitmqusername / rabbitmqpassword).
-- Defaults match the historical VectorNNTPD.RabbitMQ.json lab values so existing rows remain bootable
-- until operators update them. Review EnableSsl / Management URL for each environment before production use.
--
-- After applying, every VectorNNTPD host that reads nntpsharedconfig expects these columns on SELECT.
-- Topology / workload settings: see nntpsharedconfig-rabbitmq-exclusive.sql (MySQL exclusive).

DELIMITER //

DROP PROCEDURE IF EXISTS vectornntpd_add_nntpsharedconfig_rabbitmq_connectivity //
CREATE PROCEDURE vectornntpd_add_nntpsharedconfig_rabbitmq_connectivity()
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'nntpsharedconfig'
      AND COLUMN_NAME = 'rabbitmqhosts'
  ) THEN
    ALTER TABLE nntpsharedconfig
      ADD COLUMN rabbitmqhosts VARCHAR(1024) NOT NULL DEFAULT '198.18.0.3'
        COMMENT 'Comma-separated AMQP hosts (1-7 unique); Article Work classic vs quorum derives from count'
        AFTER rabbitmqusername,
      ADD COLUMN rabbitmqport INT NOT NULL DEFAULT 5672
        COMMENT 'AMQP TCP port 1-65535'
        AFTER rabbitmqhosts,
      ADD COLUMN rabbitmqenablessl TINYINT(1) NOT NULL DEFAULT 0
        COMMENT '1 = TLS (1.2/1.3), 0 = clear AMQP'
        AFTER rabbitmqport,
      ADD COLUMN rabbitmqvirtualhost VARCHAR(255) NOT NULL DEFAULT '/'
        COMMENT 'RabbitMQ virtual host'
        AFTER rabbitmqenablessl,
      ADD COLUMN rabbitmqmanagementbaseurl VARCHAR(512) NULL DEFAULT 'http://198.18.0.3:15672'
        COMMENT 'Absolute Management HTTP API root; NULL disables Management clients'
        AFTER rabbitmqvirtualhost,
      ADD COLUMN rabbitmqmanagementrequesttimeoutseconds INT NOT NULL DEFAULT 5
        COMMENT 'Management HTTP per-request timeout seconds 1-60'
        AFTER rabbitmqmanagementbaseurl,
      ADD COLUMN rabbitmqrequestedheartbeatseconds INT NOT NULL DEFAULT 60
        COMMENT 'AMQP heartbeat seconds 0-3600'
        AFTER rabbitmqmanagementrequesttimeoutseconds,
      ADD COLUMN rabbitmqsockettimeoutseconds INT NOT NULL DEFAULT 30
        COMMENT 'Socket and connection establishment timeout seconds 5-600'
        AFTER rabbitmqrequestedheartbeatseconds,
      ADD COLUMN rabbitmqrpctimeoutseconds INT NOT NULL DEFAULT 30
        COMMENT 'Client RPC/handshake timeout seconds 1-3600'
        AFTER rabbitmqsockettimeoutseconds,
      ADD COLUMN rabbitmqconnectionblockedtimeoutseconds INT NOT NULL DEFAULT 30
        COMMENT 'Max continuous broker-blocked seconds before generation retirement 5-3600'
        AFTER rabbitmqrpctimeoutseconds,
      ADD COLUMN rabbitmqnetworkrecoveryintervalseconds INT NOT NULL DEFAULT 5
        COMMENT 'Client recovery-interval setting seconds 1-3600 (unused while auto-recovery disabled)'
        AFTER rabbitmqconnectionblockedtimeoutseconds,
      ADD COLUMN rabbitmqpoolreconnectbasedelayms INT NOT NULL DEFAULT 250
        COMMENT 'Application reconnect base delay milliseconds 50-60000'
        AFTER rabbitmqnetworkrecoveryintervalseconds,
      ADD COLUMN rabbitmqpoolreconnectmaxdelayms INT NOT NULL DEFAULT 30000
        COMMENT 'Application reconnect max delay milliseconds 50-300000'
        AFTER rabbitmqpoolreconnectbasedelayms,
      ADD COLUMN rabbitmqrequestedchannelmax INT NOT NULL DEFAULT 2047
        COMMENT 'Requested channel max per connection 1-65535'
        AFTER rabbitmqpoolreconnectmaxdelayms;
  END IF;
END //

DELIMITER ;

CALL vectornntpd_add_nntpsharedconfig_rabbitmq_connectivity();
DROP PROCEDURE IF EXISTS vectornntpd_add_nntpsharedconfig_rabbitmq_connectivity;
