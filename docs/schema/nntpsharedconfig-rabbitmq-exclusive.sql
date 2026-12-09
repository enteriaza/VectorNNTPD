-- Additive nntpsharedconfig columns for remaining RabbitMQ workload / reserved settings
-- previously shipped in VectorNNTPD.RabbitMQ.json.
-- Operator-applied only. Safe to re-run. Does not overwrite rabbitmqusername / rabbitmqpassword
-- or previously applied connectivity columns.
--
-- Prerequisites: apply nntpsharedconfig-rabbitmq-connectivity.sql first (or ensure those columns exist).
-- Populate UPDATE uses the historical lab JSON values so behaviour matches the removed files.
--
-- After this script, VectorNNTPD hosts must not bind any RabbitMQ *broker* section from JSON/env/CLI.
-- BackFiller Serilog Logging:RabbitMQ (Enabled/Exchange/RoutingKey) remains in
-- VectorNNTPD.BackFillerService.json and is intentionally NOT stored here.
--
-- Compatibility: an earlier revision of this script also added rabbitmqlogingenabled,
-- rabbitmqloggingexchange, and rabbitmqloggingroutingkey. Those columns are unused by current
-- hosts. Fresh deployments do not create them. Existing databases may leave them in place;
-- do not DROP them automatically. Hosts no longer SELECT those columns.

DELIMITER //

DROP PROCEDURE IF EXISTS vectornntpd_add_nntpsharedconfig_rabbitmq_exclusive //
CREATE PROCEDURE vectornntpd_add_nntpsharedconfig_rabbitmq_exclusive()
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'nntpsharedconfig'
      AND COLUMN_NAME = 'rabbitmqchannelleasetimeoutseconds'
  ) THEN
    ALTER TABLE nntpsharedconfig
      ADD COLUMN rabbitmqchannelleasetimeoutseconds INT NOT NULL DEFAULT 60
        COMMENT 'Reserved channel lease timeout seconds 1-3600'
        AFTER rabbitmqrequestedchannelmax,
      ADD COLUMN rabbitmqchannelpoolsize INT NOT NULL DEFAULT 512
        COMMENT 'Reserved channel pool size 1-8192'
        AFTER rabbitmqchannelleasetimeoutseconds,
      ADD COLUMN rabbitmqminconnections INT NOT NULL DEFAULT 4
        COMMENT 'Reserved min connections 1-512'
        AFTER rabbitmqchannelpoolsize,
      ADD COLUMN rabbitmqmaxconnections INT NOT NULL DEFAULT 16
        COMMENT 'Reserved max connections 1-512'
        AFTER rabbitmqminconnections,
      ADD COLUMN rabbitmqmaxpendingleasewaiters INT NOT NULL DEFAULT 1024
        COMMENT 'Reserved max pending lease waiters 0-65536'
        AFTER rabbitmqmaxconnections,
      ADD COLUMN rabbitmqconnectionscaledownidleseconds INT NOT NULL DEFAULT 300
        COMMENT 'Reserved scale-down idle seconds 30-86400'
        AFTER rabbitmqmaxpendingleasewaiters,
      ADD COLUMN rabbitmqscaledowncooldownseconds INT NOT NULL DEFAULT 30
        COMMENT 'Reserved scale-down cooldown seconds 0-3600'
        AFTER rabbitmqconnectionscaledownidleseconds,
      ADD COLUMN rabbitmqminimumconnectionlifetimeseconds INT NOT NULL DEFAULT 300
        COMMENT 'Reserved minimum connection lifetime seconds 30-86400'
        AFTER rabbitmqscaledowncooldownseconds,
      ADD COLUMN rabbitmqpublishconfirmtimeoutseconds INT NOT NULL DEFAULT 10
        COMMENT 'Publisher confirm timeout seconds 1-3600'
        AFTER rabbitmqminimumconnectionlifetimeseconds,
      ADD COLUMN rabbitmqmaximumshutdowndraintimeoutseconds INT NOT NULL DEFAULT 30
        COMMENT 'Validated shutdown drain budget seconds 1-3600'
        AFTER rabbitmqpublishconfirmtimeoutseconds,
      ADD COLUMN rabbitmqdegradedthreshold DOUBLE NOT NULL DEFAULT 0.75
        COMMENT 'Reserved degraded health threshold (0,1]'
        AFTER rabbitmqmaximumshutdowndraintimeoutseconds,
      ADD COLUMN rabbitmqunhealthythreshold INT NOT NULL DEFAULT 5
        COMMENT 'Reserved consecutive unhealthy threshold 1-120'
        AFTER rabbitmqdegradedthreshold,
      ADD COLUMN rabbitmqworkrequestmaxpayloadbytes INT NOT NULL DEFAULT 1024
        COMMENT 'Article Work request max payload bytes 1-4096'
        AFTER rabbitmqunhealthythreshold,
      ADD COLUMN rabbitmqarticleworkdeliverylimit INT NOT NULL DEFAULT 5
        COMMENT 'Article Work x-delivery-limit / requeue cap 1-1000'
        AFTER rabbitmqworkrequestmaxpayloadbytes,
      ADD COLUMN rabbitmqarticleworkqueuemaxlength INT NOT NULL DEFAULT 10000
        COMMENT 'Article Work x-max-length 1-10000000'
        AFTER rabbitmqarticleworkdeliverylimit,
      ADD COLUMN rabbitmqarticleworkqueuemessagettlmilliseconds INT NOT NULL DEFAULT 60000
        COMMENT 'Article Work x-message-ttl milliseconds 1-86400000'
        AFTER rabbitmqarticleworkqueuemaxlength,
      ADD COLUMN rabbitmqconsumerprefetchcount INT NULL DEFAULT NULL
        COMMENT 'Optional Basic.Qos prefetch 1-65535; NULL = unset'
        AFTER rabbitmqarticleworkqueuemessagettlmilliseconds,
      ADD COLUMN rabbitmqdiagnosticpayloadcorrelationid VARCHAR(255) NULL DEFAULT NULL
        COMMENT 'Optional diagnostic CorrelationId gate; NULL = unset'
        AFTER rabbitmqconsumerprefetchcount;
  END IF;
END //

DELIMITER ;

CALL vectornntpd_add_nntpsharedconfig_rabbitmq_exclusive();
DROP PROCEDURE IF EXISTS vectornntpd_add_nntpsharedconfig_rabbitmq_exclusive;

-- Populate / refresh non-secret RabbitMQ broker/workload columns from the historical
-- VectorNNTPD.RabbitMQ.json. Does not modify rabbitmqusername / rabbitmqpassword.
-- Does not touch BackFiller Logging:RabbitMQ (JSON-owned).
UPDATE nntpsharedconfig
SET
  rabbitmqhosts = '198.18.0.3',
  rabbitmqport = 5672,
  rabbitmqenablessl = 0,
  rabbitmqvirtualhost = '/',
  rabbitmqmanagementbaseurl = 'http://198.18.0.3:15672',
  rabbitmqmanagementrequesttimeoutseconds = 5,
  rabbitmqrequestedheartbeatseconds = 60,
  rabbitmqsockettimeoutseconds = 30,
  rabbitmqrpctimeoutseconds = 30,
  rabbitmqconnectionblockedtimeoutseconds = 30,
  rabbitmqnetworkrecoveryintervalseconds = 5,
  rabbitmqpoolreconnectbasedelayms = 250,
  rabbitmqpoolreconnectmaxdelayms = 30000,
  rabbitmqrequestedchannelmax = 2047,
  rabbitmqchannelleasetimeoutseconds = 60,
  rabbitmqchannelpoolsize = 512,
  rabbitmqminconnections = 4,
  rabbitmqmaxconnections = 16,
  rabbitmqmaxpendingleasewaiters = 1024,
  rabbitmqconnectionscaledownidleseconds = 300,
  rabbitmqscaledowncooldownseconds = 30,
  rabbitmqminimumconnectionlifetimeseconds = 300,
  rabbitmqpublishconfirmtimeoutseconds = 10,
  rabbitmqmaximumshutdowndraintimeoutseconds = 30,
  rabbitmqdegradedthreshold = 0.75,
  rabbitmqunhealthythreshold = 5,
  rabbitmqworkrequestmaxpayloadbytes = 1024,
  rabbitmqarticleworkdeliverylimit = 5,
  rabbitmqarticleworkqueuemaxlength = 10000,
  rabbitmqarticleworkqueuemessagettlmilliseconds = 60000,
  rabbitmqconsumerprefetchcount = NULL,
  rabbitmqdiagnosticpayloadcorrelationid = NULL;
