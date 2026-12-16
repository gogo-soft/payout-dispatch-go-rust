//! Port layer (L2): the four interfaces the engine depends on — mirror of
//! `go/internal/port/ports.go`. The engine never knows whether the adapter
//! underneath is real MySQL/Redis or an in-memory fake.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

use crate::domain::{Account, Attempt, AttemptState, Order};

/// Read-only snapshot pairing works on (R2: pairing is snapshot-based; the
/// CAS claim is what makes it safe).
#[derive(Debug, Default, Clone)]
pub struct CandidateSnapshot {
    pub accounts: Vec<Account>,
    pub orders: Vec<Order>,
}

/// One unpublished merchant notification (R11).
#[derive(Debug, Clone)]
pub struct OutboxRow {
    pub id: i64,
    pub order_code: String,
    pub payload: Vec<u8>,
}

/// Orders/accounts/attempts/outbox persistence. Semantics the adapter MUST
/// honor (same contract as the Go port — see go/internal/port/ports.go):
///
/// - `claim_order` is a CAS: only affected=1 may proceed.
/// - `insert_attempt` enforces the idem_key unique constraint; a duplicate
///   must surface as `StoreError::DuplicateAttempt` and the caller must NOT
///   transfer (R12).
/// - `settle` is ONE transaction: SELECT ... FOR UPDATE -> state check ->
///   status update + ledger + outbox -> COMMIT. Notify only after `true`.
/// - `release_order` / `reject_order` carry the MONEY_OUT guard.
#[async_trait]
pub trait Store: Send + Sync {
    async fn read_candidates(&self) -> Result<CandidateSnapshot, StoreError>;
    /// CAS claim (R2). Returns true iff this caller won (affected = 1).
    async fn claim_order(&self, order_id: i64, claimed_by: &str) -> Result<bool, StoreError>;
    /// Persist the attempt row BEFORE the transfer (R12).
    async fn insert_attempt(&self, a: &Attempt) -> Result<(), StoreError>;
    /// Record the channel outcome on the attempt row.
    async fn update_attempt_result(
        &self,
        idem_key: &str,
        state: AttemptState,
        provider_txn_id: &str,
        provider_code: i32,
        provider_msg: &str,
    ) -> Result<(), StoreError>;
    /// Transactional settlement (R11). true = settled in this call;
    /// false = state check failed, transaction rolled back.
    async fn settle(
        &self,
        order_id: i64,
        account_id: i64,
        utr: &str,
        payload: &[u8],
    ) -> Result<bool, StoreError>;
    /// Return a Claimed order to Pending (R7). MONEY_OUT guard applies.
    async fn release_order(&self, order_id: i64, bump_retry: bool) -> Result<bool, StoreError>;
    /// Mark a Claimed order Rejected (R7). MONEY_OUT guard applies.
    async fn reject_order(&self, order_id: i64) -> Result<bool, StoreError>;
    /// Move a Claimed order to Parked with retry+1 (R7: unknown outcome).
    async fn park_order(&self, order_id: i64) -> Result<bool, StoreError>;
    /// Claimed before `before` with NO money-out attempt (R10 step 1).
    async fn recoverable_stale(&self, before: DateTime<Utc>) -> Result<Vec<Order>, StoreError>;
    /// Claimed before `before` WITH a money-out attempt (R10 step 2).
    async fn stuck_with_attempt(&self, before: DateTime<Utc>) -> Result<Vec<Order>, StoreError>;
    /// Outbox rows for relay (R11).
    async fn list_unpublished_outbox(&self, limit: i64) -> Result<Vec<OutboxRow>, StoreError>;
    /// Remove an outbox row after successful publish.
    async fn delete_outbox(&self, id: i64) -> Result<(), StoreError>;
}

/// Raw channel answer; domain::classify maps it to an Outcome (R6).
#[derive(Debug, Clone)]
pub struct TransferResponse {
    pub code: i32,
    pub txn_id: String,
    pub message: String,
}

/// One channel transfer call.
#[derive(Debug, Clone)]
pub struct TransferRequest {
    pub order_code: String,
    pub idem_key: String,
    pub account_id: i64,
    pub amount: Decimal,
    pub payee_account: String,
    pub payee_name: String,
    pub bank_code: String,
}

/// The payout channel. Production swaps the simulator for real channel HTTP
/// here — engine and domain stay untouched.
#[async_trait]
pub trait Provider: Send + Sync {
    async fn query_balance(&self, account_id: i64) -> Result<Decimal, ProviderError>;
    async fn query_limits(&self, account_id: i64) -> Result<(Decimal, Decimal), ProviderError>;
    /// A missing answer (timeout) is `Err(ProviderError::Timeout)` ->
    /// maps to OutcomeUnknown, NEVER to a retryable failure.
    async fn transfer(&self, req: TransferRequest) -> Result<TransferResponse, ProviderError>;
}

/// Lease + cooldown layer (R5/R8/R13). The adapter MUST:
/// - acquire: SET key token NX EX ttl (atomic; token or None).
/// - release: compare token then delete, atomically (Lua).
#[async_trait]
pub trait Locks: Send + Sync {
    /// Returns the ownership token on success.
    async fn acquire(&self, key: &str, ttl: std::time::Duration) -> Result<Option<String>, LockError>;
    /// Compare-token-then-delete; a wrong token must never delete.
    async fn release(&self, key: &str, token: &str) -> Result<(), LockError>;
    /// Write a TTL cooldown key (R8).
    async fn set_cooldown(&self, key: &str, ttl: std::time::Duration) -> Result<(), LockError>;
    /// Whether a cooldown key exists.
    async fn cooling(&self, key: &str) -> Result<bool, LockError>;
    /// Global emergency-stop key existence (R13).
    async fn emergency_stop(&self) -> Result<bool, LockError>;
}

/// Merchant notifications. Publish only AFTER the settle transaction
/// committed (R11); failures are retried by the outbox relay, never fatal.
#[async_trait]
pub trait Notifier: Send + Sync {
    async fn publish(&self, order_code: &str, payload: &[u8]) -> Result<(), NotifierError>;
}

// ---------------------------------------------------------------------------
// Error types (thiserror — comparison point 5: error class is a type)
// ---------------------------------------------------------------------------

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("sql error: {0}")]
    Sql(#[from] sqlx::Error),
    /// idem_key unique constraint hit — the transfer must NOT be initiated (R12).
    #[error("duplicate idem_key")]
    DuplicateAttempt,
    #[error("store error: {0}")]
    Other(String),
}

#[derive(Debug, thiserror::Error)]
pub enum ProviderError {
    #[error("channel timeout: no answer")]
    Timeout,
    #[error("channel transport error: {0}")]
    Transport(String),
}

#[derive(Debug, thiserror::Error)]
pub enum LockError {
    #[error("redis error: {0}")]
    Redis(#[from] redis::RedisError),
    #[error("lock error: {0}")]
    Other(String),
}

#[derive(Debug, thiserror::Error)]
#[error("notifier error: {0}")]
pub struct NotifierError(pub String);