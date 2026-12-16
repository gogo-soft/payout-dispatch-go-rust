//! MySQL 8 store adapter (L1) — mirror of `go/internal/store/mysql.go`.
//!
//! Same SQL semantics as the Go side: CAS claim (affected rows), FOR UPDATE
//! transactional settlement with outbox in the same transaction, MONEY_OUT
//! guard on release/reject, stale recovery queries. Deadlock (1213) and
//! lock-wait timeout (1205) are retried here with exponential backoff —
//! the engine must not know MySQL error codes (comparison point 5).

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use sqlx::mysql::{MySqlPool, MySqlPoolOptions};
use sqlx::{Error as SqlxError, Row};
use std::time::Duration;

use crate::domain::{Account, Attempt, AttemptState, Order, OrderStatus};
use crate::port::{CandidateSnapshot, OutboxRow, Store, StoreError};

/// MONEY_OUT attempt states: {Sent, Success, Unknown, Confirmed}. An order
/// owning such an attempt is never auto-requeued or auto-rejected (R7).
const MONEY_OUT_SQL: &str = "a.state IN (0, 1, 3, 4)";

/// Maps a DB status byte to the domain enum. Unknown values map to Pending
/// defensively (a bad status must never look "settled").
fn order_status(v: i8) -> OrderStatus {
    match v {
        1 => OrderStatus::Claimed,
        2 => OrderStatus::Parked,
        3 => OrderStatus::Settled,
        -2 => OrderStatus::Rejected,
        _ => OrderStatus::Pending,
    }
}

// Used by the M4 recovery reads (stuck orders carry their attempt state);
// kept now so the scan mapping lives next to order_status.
#[allow(dead_code)]
fn attempt_state(v: i8) -> AttemptState {
    match v {
        1 => AttemptState::Success,
        2 => AttemptState::HardFail,
        3 => AttemptState::Unknown,
        4 => AttemptState::Confirmed,
        _ => AttemptState::Sent,
    }
}

fn is_retryable(err: &SqlxError) -> bool {
    // MySQL 1213 deadlock / 1205 lock-wait timeout. sqlx 0.8 exposes the
    // database error number via code() (as a string) and message(); match both
    // so a driver version bump cannot silently disable the retry.
    match err {
        SqlxError::Database(d) => {
            let msg = d.message();
            msg.contains("Deadlock")
                || msg.contains("Lock wait timeout")
                || matches!(d.code().as_deref(), Some("1213") | Some("1205"))
        }
        _ => false,
    }
}

fn is_duplicate(err: &SqlxError) -> bool {
    matches!(
        err,
        SqlxError::Database(d) if d.message().contains("Duplicate entry")
    )
}

/// Retry wrapper: exponential backoff (100/200/400ms), 3 attempts, only for
/// deadlock / lock-wait errors. Everything else returns immediately.
async fn with_retry<F, Fut, T>(mut f: F) -> Result<T, StoreError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, SqlxError>>,
{
    let mut attempt = 0;
    loop {
        match f().await {
            Ok(v) => return Ok(v),
            Err(e) => {
                if attempt >= 2 || !is_retryable(&e) {
                    return Err(StoreError::Sql(e));
                }
                attempt += 1;
                tokio::time::sleep(Duration::from_millis(100 << attempt)).await;
            }
        }
    }
}

/// Real MySQL adapter.
pub struct MySqlStore {
    pool: MySqlPool,
}

impl MySqlStore {
    /// Connect to MySQL. `dsn` comes from DATABASE_URL.
    pub async fn connect(dsn: &str) -> Result<Self, StoreError> {
        let pool = MySqlPoolOptions::new()
            .max_connections(16)
            .acquire_timeout(Duration::from_secs(5))
            .connect(dsn)
            .await?;
        Ok(Self { pool })
    }

    /// Pool handle (integration tests reset fixtures through it).
    pub fn pool(&self) -> &MySqlPool {
        &self.pool
    }
}

const ORDER_COLS: &str = "id, code, amount, payee_account, payee_name, bank_code, status, \
    retry_count, COALESCE(claimed_by,'') AS claimed_by, COALESCE(account_id,0) AS account_id, \
    COALESCE(utr,'') AS utr, accepted_at, created_at";

fn scan_order(row: &sqlx::mysql::MySqlRow) -> Result<Order, SqlxError> {
    Ok(Order {
        id: row.try_get("id")?,
        code: row.try_get("code")?,
        amount: row.try_get("amount")?,
        payee_account: row.try_get("payee_account")?,
        payee_name: row.try_get("payee_name")?,
        bank_code: row.try_get("bank_code")?,
        status: order_status(row.try_get::<i8, _>("status")?),
        retry_count: row.try_get("retry_count")?,
        claimed_by: row.try_get("claimed_by")?,
        account_id: row.try_get("account_id")?,
        utr: row.try_get("utr")?,
        accepted_at: row.try_get("accepted_at")?,
        created_at: row.try_get("created_at")?,
    })
}

#[async_trait]
impl Store for MySqlStore {
    /// Read-only snapshot (plain SELECT, no locks).
    async fn read_candidates(&self) -> Result<CandidateSnapshot, StoreError> {
        let accounts = sqlx::query(
            "SELECT id, owner_id, name, account_no, balance, per_order_limit, daily_limit, \
             daily_paid, range_min, range_max, enabled, online, payout_enabled \
             FROM accounts ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(|r| {
            Ok(Account {
                id: r.try_get("id").unwrap_or(0),
                owner_id: r.try_get("owner_id").unwrap_or(0),
                name: r.try_get("name").unwrap_or_default(),
                account_no: r.try_get("account_no").unwrap_or_default(),
                balance: r.try_get("balance").unwrap_or_else(|_| Decimal::ZERO),
                per_order_limit: r.try_get("per_order_limit").unwrap_or_else(|_| Decimal::ZERO),
                daily_limit: r.try_get("daily_limit").unwrap_or_else(|_| Decimal::ZERO),
                daily_paid: r.try_get("daily_paid").unwrap_or_else(|_| Decimal::ZERO),
                range_min: r.try_get("range_min").unwrap_or_else(|_| Decimal::ZERO),
                range_max: r.try_get("range_max").unwrap_or_else(|_| Decimal::ZERO),
                enabled: r.try_get::<i8, _>("enabled").unwrap_or(0) == 1,
                online: r.try_get::<i8, _>("online").unwrap_or(0) == 1,
                payout_enabled: r.try_get::<i8, _>("payout_enabled").unwrap_or(0) == 1,
            })
        })
        .collect::<Result<Vec<Account>, SqlxError>>()?;

        let orders = sqlx::query(&format!(
            "SELECT {} FROM orders WHERE status = 0 ORDER BY amount DESC, created_at ASC",
            ORDER_COLS
        ))
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(scan_order)
        .collect::<Result<Vec<Order>, SqlxError>>()?;

        Ok(CandidateSnapshot { accounts, orders })
    }

    /// CAS claim (R2): affected = 1 means this caller won.
    async fn claim_order(&self, order_id: i64, claimed_by: &str) -> Result<bool, StoreError> {
        let id = order_id;
        let by = claimed_by.to_string();
        let won = with_retry(|| {
            let (id, by) = (id, by.clone());
            async move {
                let res = sqlx::query(
                    "UPDATE orders SET status = 1, claimed_by = ?, accepted_at = UTC_TIMESTAMP() \
                     WHERE id = ? AND status = 0 AND claimed_by IS NULL",
                )
                .bind(by)
                .bind(id)
                .execute(&self.pool)
                .await?;
                Ok(res.rows_affected() == 1)
            }
        })
        .await?;
        Ok(won)
    }

    /// Persist the attempt row BEFORE the transfer (R12). Duplicate
    /// idem_key surfaces as StoreError::DuplicateAttempt.
    async fn insert_attempt(&self, a: &Attempt) -> Result<(), StoreError> {
        let res = sqlx::query(
            "INSERT INTO attempts (order_code, idem_key, account_id, amount, state, \
             provider_code, provider_msg) VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&a.order_code)
        .bind(&a.idem_key)
        .bind(a.account_id)
        .bind(a.amount)
        .bind(a.state as i8)
        .bind(a.provider_code)
        .bind(&a.provider_msg)
        .execute(&self.pool)
        .await;
        match res {
            Ok(_) => Ok(()),
            Err(e) if is_duplicate(&e) => Err(StoreError::DuplicateAttempt),
            Err(e) => Err(StoreError::Sql(e)),
        }
    }

    /// Record the channel outcome on the attempt row.
    async fn update_attempt_result(
        &self,
        idem_key: &str,
        state: AttemptState,
        provider_txn_id: &str,
        provider_code: i32,
        provider_msg: &str,
    ) -> Result<(), StoreError> {
        sqlx::query(
            "UPDATE attempts SET state = ?, \
             provider_txn_id = NULLIF(?, ''), provider_code = NULLIF(?, 0), \
             provider_msg = ?, finished_at = UTC_TIMESTAMP() WHERE idem_key = ?",
        )
        .bind(state as i8)
        .bind(provider_txn_id)
        .bind(provider_code)
        .bind(provider_msg)
        .bind(idem_key)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Transactional settlement (R11): FOR UPDATE -> state check -> status
    /// update + ledger + outbox in ONE transaction -> commit. Notify only
    /// after this returns true.
    async fn settle(
        &self,
        order_id: i64,
        account_id: i64,
        utr: &str,
        payload: &[u8],
    ) -> Result<bool, StoreError> {
        let settled = with_retry(|| {
            let pool = self.pool.clone();
            async move {
                let mut tx = pool.begin().await?;
                let row = sqlx::query("SELECT code, amount, status FROM orders WHERE id = ? FOR UPDATE")
                    .bind(order_id)
                    .fetch_optional(&mut *tx)
                    .await?;
                let Some(row) = row else {
                    tx.rollback().await.ok();
                    return Ok(false);
                };
                let status = order_status(row.try_get::<i8, _>("status")?);
                // State check: only Claimed or Parked may settle.
                if status != OrderStatus::Claimed && status != OrderStatus::Parked {
                    tx.rollback().await.ok();
                    return Ok(false);
                }
                let code: String = row.try_get("code")?;
                let amount: Decimal = row.try_get("amount")?;
                sqlx::query("UPDATE orders SET status = 3, account_id = ?, utr = ? WHERE id = ?")
                    .bind(account_id)
                    .bind(utr)
                    .bind(order_id)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query(
                    "INSERT INTO ledger_entries (order_code, account_id, amount, kind) \
                     VALUES (?, ?, ?, 'settle')",
                )
                .bind(&code)
                .bind(account_id)
                .bind(amount)
                .execute(&mut *tx)
                    .await?;
                sqlx::query("INSERT INTO outbox (order_code, payload) VALUES (?, ?)")
                    .bind(&code)
                    // payload is a JSON column: bind as &str so the driver
                    // sends it with the connection charset (utf8mb4). A
                    // &[u8] bind arrives as CHARACTER SET 'binary' and MySQL
                    // rejects JSON construction from binary strings (err 3144).
                    .bind(std::str::from_utf8(payload).map_err(|e| {
                        sqlx::Error::Decode(Box::new(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            e,
                        )))
                    })?)
                    .execute(&mut *tx)
                    .await?;
                tx.commit().await?;
                Ok(true)
            }
        })
        .await?;
        Ok(settled)
    }

    /// Return a Claimed order to Pending (R7). The MONEY_OUT guard makes the
    /// UPDATE affect 0 rows when the order owns a money-out attempt.
    async fn release_order(&self, order_id: i64, bump_retry: bool) -> Result<bool, StoreError> {
        let released = with_retry(|| {
            let pool = self.pool.clone();
            async move {
                let retry_clause = if bump_retry { "retry_count = retry_count + 1" } else { "retry_count = retry_count" };
                let sql = format!(
                    "UPDATE orders SET status = 0, claimed_by = NULL, accepted_at = NULL, {retry_clause} \
                     WHERE id = ? AND status = 1 \
                     AND NOT EXISTS (SELECT 1 FROM attempts a WHERE a.order_code = orders.code AND {MONEY_OUT_SQL})"
                );
                let res = sqlx::query(&sql).bind(order_id).execute(&pool).await?;
                Ok(res.rows_affected() == 1)
            }
        })
        .await?;
        Ok(released)
    }

    /// Mark a Claimed order Rejected under the same guardrail.
    async fn reject_order(&self, order_id: i64) -> Result<bool, StoreError> {
        let rejected = with_retry(|| {
            let pool = self.pool.clone();
            async move {
                let sql = format!(
                    "UPDATE orders SET status = -2, claimed_by = NULL, accepted_at = NULL \
                     WHERE id = ? AND status = 1 \
                     AND NOT EXISTS (SELECT 1 FROM attempts a WHERE a.order_code = orders.code AND {MONEY_OUT_SQL})"
                );
                let res = sqlx::query(&sql).bind(order_id).execute(&pool).await?;
                Ok(res.rows_affected() == 1)
            }
        })
        .await?;
        Ok(rejected)
    }

    /// Move a Claimed order to Parked with retry+1 (R7: unknown outcome).
    /// Park is always allowed — parking is the safe direction.
    async fn park_order(&self, order_id: i64) -> Result<bool, StoreError> {
        let res = sqlx::query(
            "UPDATE orders SET status = 2, retry_count = retry_count + 1, \
             claimed_by = NULL, accepted_at = NULL WHERE id = ? AND status IN (0, 1)",
        )
        .bind(order_id)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected() == 1)
    }

    /// Claimed before `before` with NO money-out attempt (R10 step 1).
    /// Callers must still probe the order lock before releasing.
    async fn recoverable_stale(&self, before: DateTime<Utc>) -> Result<Vec<Order>, StoreError> {
        let sql = format!(
            "SELECT {ORDER_COLS} FROM orders \
             WHERE status = 1 AND accepted_at IS NOT NULL AND accepted_at < ? \
               AND NOT EXISTS (SELECT 1 FROM attempts a WHERE a.order_code = orders.code AND {MONEY_OUT_SQL})"
        );
        let rows = sqlx::query(&sql).bind(before).fetch_all(&self.pool).await?;
        Ok(rows.iter().map(scan_order).collect::<Result<Vec<Order>, SqlxError>>()?)
    }

    /// Claimed before `before` WITH a money-out attempt (R10 step 2).
    async fn stuck_with_attempt(&self, before: DateTime<Utc>) -> Result<Vec<Order>, StoreError> {
        let sql = format!(
            "SELECT {ORDER_COLS} FROM orders \
             WHERE status = 1 AND accepted_at IS NOT NULL AND accepted_at < ? \
               AND EXISTS (SELECT 1 FROM attempts a WHERE a.order_code = orders.code AND {MONEY_OUT_SQL})"
        );
        let rows = sqlx::query(&sql).bind(before).fetch_all(&self.pool).await?;
        Ok(rows.iter().map(scan_order).collect::<Result<Vec<Order>, SqlxError>>()?)
    }

    /// Outbox rows oldest-first for relay (R11).
    async fn list_unpublished_outbox(&self, limit: i64) -> Result<Vec<OutboxRow>, StoreError> {
        let limit = if limit <= 0 || limit > 500 { 100 } else { limit };
        let rows = sqlx::query("SELECT id, order_code, payload FROM outbox ORDER BY id ASC LIMIT ?")
            .bind(limit)
            .fetch_all(&self.pool)
            .await?;
        Ok(rows
            .iter()
            .map(|r| {
                Ok(OutboxRow {
                    id: r.try_get("id")?,
                    order_code: r.try_get("order_code")?,
                    payload: r.try_get("payload")?,
                })
            })
            .collect::<Result<Vec<OutboxRow>, SqlxError>>()?)
    }

    /// Remove an outbox row after successful publish.
    async fn delete_outbox(&self, id: i64) -> Result<(), StoreError> {
        sqlx::query("DELETE FROM outbox WHERE id = ?")
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}

/// Compile-time proof the adapter satisfies the port.
#[allow(dead_code)]
fn _assert_store_impl(s: &MySqlStore) -> &dyn Store {
    s
}