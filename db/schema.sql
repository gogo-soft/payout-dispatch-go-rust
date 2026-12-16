# Payout dispatcher schema — ONE copy shared by the Go and Rust implementations.
# Sanitized/abstracted model; business rules R1..R14 live in docs/02-design.md.

SET NAMES utf8mb4;

-- Funded payout accounts (merchant-wallet abstraction)
CREATE TABLE IF NOT EXISTS accounts (
  id              BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  owner_id        BIGINT UNSIGNED NOT NULL,
  name            VARCHAR(64)     NOT NULL,
  account_no      VARCHAR(64)     NOT NULL COMMENT 'account number; used for self-transfer detection',
  balance         DECIMAL(12,2)   NOT NULL DEFAULT 0,
  per_order_limit DECIMAL(12,2)   NOT NULL DEFAULT 0 COMMENT 'per-order cap; 0 = unlimited',
  daily_limit     DECIMAL(12,2)   NOT NULL DEFAULT 0 COMMENT 'daily cap; 0 = unlimited',
  daily_paid      DECIMAL(12,2)   NOT NULL DEFAULT 0 COMMENT 'paid out so far today',
  range_min       DECIMAL(12,2)   NOT NULL DEFAULT 0 COMMENT 'payout range lower bound; 0 = unlimited',
  range_max       DECIMAL(12,2)   NOT NULL DEFAULT 0 COMMENT 'payout range upper bound; 0 = unlimited',
  enabled         TINYINT         NOT NULL DEFAULT 1,
  online          TINYINT         NOT NULL DEFAULT 1,
  payout_enabled  TINYINT         NOT NULL DEFAULT 1,
  updated_at      DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uk_account_no (account_no)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Payout orders awaiting dispatch
-- status: 0=Pending 1=Claimed 2=Parked 3=Settled -2=Rejected
CREATE TABLE IF NOT EXISTS orders (
  id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  code          VARCHAR(32)     NOT NULL,
  amount        DECIMAL(12,2)   NOT NULL,
  payee_account VARCHAR(64)     NOT NULL,
  payee_name    VARCHAR(64)     NOT NULL DEFAULT '',
  bank_code     VARCHAR(16)     NOT NULL DEFAULT '',
  status        TINYINT         NOT NULL DEFAULT 0,
  retry_count   INT             NOT NULL DEFAULT 0,
  claimed_by    VARCHAR(32)     NULL COMMENT 'dispatcher instance id; guards cross-instance requeue',
  account_id    BIGINT UNSIGNED NULL COMMENT 'executing account',
  utr           VARCHAR(64)     NULL COMMENT 'provider transaction id on success',
  accepted_at   DATETIME        NULL COMMENT 'claim time; used by stale-order recovery',
  created_at    DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uk_code (code),
  KEY idx_status_amount (status, amount DESC, created_at ASC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Transfer attempts (an order may own several; idem_key UNIQUE = idempotency fence)
-- state: 0=Sent 1=Success 2=HardFail 3=Unknown 4=Confirmed
-- MONEY_OUT = {0,1,3,4}: an order owning such an attempt is NEVER auto-requeued or auto-rejected.
CREATE TABLE IF NOT EXISTS attempts (
  id              BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  order_code      VARCHAR(32)     NOT NULL,
  idem_key        VARCHAR(64)     NOT NULL,
  account_id      BIGINT UNSIGNED NOT NULL,
  amount          DECIMAL(12,2)   NOT NULL,
  state           TINYINT         NOT NULL DEFAULT 0,
  provider_txn_id VARCHAR(64)     NULL,
  provider_code   INT             NULL,
  provider_msg    VARCHAR(255)    NOT NULL DEFAULT '',
  created_at      DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
  finished_at     DATETIME        NULL,
  PRIMARY KEY (id),
  UNIQUE KEY uk_idem (idem_key),
  KEY idx_order_state (order_code, state)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Merchant notifications: written INSIDE the settlement transaction,
-- published only AFTER commit, deleted only after successful publish.
CREATE TABLE IF NOT EXISTS outbox (
  id         BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  order_code VARCHAR(32)     NOT NULL,
  payload    JSON            NOT NULL,
  created_at DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_order (order_code)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Simplified ledger entries (written inside the settlement transaction)
CREATE TABLE IF NOT EXISTS ledger_entries (
  id         BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  order_code VARCHAR(32)     NOT NULL,
  account_id BIGINT UNSIGNED NOT NULL,
  amount     DECIMAL(12,2)   NOT NULL,
  kind       VARCHAR(16)     NOT NULL COMMENT 'settle | refund',
  created_at DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_order (order_code)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
