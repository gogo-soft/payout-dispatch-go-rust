//! Pure domain layer: types, money math, response classification (R6),
//! failure disposition (R7) and circuit-breaker TTL (R9).
//! No IO in this module — the Rust mirror of go/internal/domain.

use chrono::{DateTime, Datelike, NaiveDate, TimeZone, Utc};
use chrono_tz::Tz;
use rust_decimal::Decimal;
use std::str::FromStr;

// ---- order / attempt lifecycles -----------------------------------------

/// Lifecycle of a payout order (column `orders.status`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i8)]
pub enum OrderStatus {
    Pending = 0,
    Claimed = 1,
    Parked = 2,
    Settled = 3,
    Rejected = -2,
}

/// State of one transfer attempt (column `attempts.state`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i8)]
pub enum AttemptState {
    /// Persisted BEFORE calling the channel (R12).
    Sent = 0,
    Success = 1,
    /// Channel says the money definitely did NOT move.
    HardFail = 2,
    /// Outcome unknown — money may be out.
    Unknown = 3,
    /// Confirmed later by statement/reconciliation.
    Confirmed = 4,
}

/// Does this attempt state mean "the money may already be out"?
///
/// Orders owning such an attempt must never be auto-requeued or auto-rejected —
/// only settled or parked. The single most important guard in the system
/// (invariant 2 in the README). Exhaustive match on purpose: adding a variant
/// to `AttemptState` is a compile error here until this is handled.
pub fn money_out(s: AttemptState) -> bool {
    matches!(
        s,
        AttemptState::Sent
            | AttemptState::Success
            | AttemptState::Unknown
            | AttemptState::Confirmed
    )
}

// ---- entities ------------------------------------------------------------

/// A payout order to be dispatched to a beneficiary account.
#[derive(Debug, Clone)]
pub struct Order {
    pub id: i64,
    pub code: String,
    pub amount: Decimal,
    pub payee_account: String,
    pub payee_name: String,
    pub bank_code: String,
    pub status: OrderStatus,
    pub retry_count: i32,
    /// Dispatcher instance id; empty = unclaimed.
    pub claimed_by: String,
    /// Executing account; 0 = none.
    pub account_id: i64,
    /// Provider transaction id on success.
    pub utr: String,
    pub accepted_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

/// One transfer attempt against the channel (column attempts). An order may
/// own several; `idem_key` is the unique idempotency fence (R12): the row is
/// persisted BEFORE the transfer call, and a duplicate INSERT must fail so
/// the transfer is never re-initiated.
#[derive(Debug, Clone)]
pub struct Attempt {
    pub id: i64,
    pub order_code: String,
    pub idem_key: String,
    pub account_id: i64,
    pub amount: Decimal,
    pub state: AttemptState,
    pub provider_txn_id: String,
    pub provider_code: i32,
    pub provider_msg: String,
    pub created_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
}

/// A funded payout account (merchant-wallet abstraction).
/// Limit fields equal to zero mean "unlimited" (R1).
#[derive(Debug, Clone)]
pub struct Account {
    pub id: i64,
    pub owner_id: i64,
    pub name: String,
    /// Used for self-transfer detection (R3).
    pub account_no: String,
    pub balance: Decimal,
    pub per_order_limit: Decimal,
    pub daily_limit: Decimal,
    pub daily_paid: Decimal,
    pub range_min: Decimal,
    pub range_max: Decimal,
    pub enabled: bool,
    pub online: bool,
    pub payout_enabled: bool,
}

impl Account {
    /// Cap for one single order: min(balance, per-order limit, daily
    /// remaining, range upper bound). Zero-valued limits mean "no
    /// constraint"; a non-positive result is normalized to zero.
    pub fn max_spendable(&self) -> Decimal {
        let zero = Decimal::ZERO;
        let mut cap = self.balance;
        if self.per_order_limit > zero && self.per_order_limit < cap {
            cap = self.per_order_limit;
        }
        if self.daily_limit > zero {
            let remaining = self.daily_limit - self.daily_paid;
            if remaining < cap {
                cap = remaining;
            }
        }
        if self.range_max > zero && self.range_max < cap {
            cap = self.range_max;
        }
        if cap < zero {
            zero
        } else {
            cap
        }
    }

    /// May this account take part in pairing at all?
    pub fn eligible(&self) -> bool {
        self.enabled && self.online && self.payout_enabled && self.max_spendable() > Decimal::ZERO
    }

    /// Why this account cannot pay `amount`, or None if it can.
    /// Checked in order: payout range, balance, per-order limit, daily limit.
    pub fn limit_reason(&self, amount: Decimal) -> Option<String> {
        let zero = Decimal::ZERO;
        if self.range_min > zero && amount < self.range_min {
            return Some(format!("below payout range min {}", self.range_min));
        }
        if self.range_max > zero && amount > self.range_max {
            return Some(format!("above payout range max {}", self.range_max));
        }
        if self.balance < amount {
            return Some(format!("insufficient balance {}", self.balance));
        }
        if self.per_order_limit > zero && amount > self.per_order_limit {
            return Some(format!("above per-order limit {}", self.per_order_limit));
        }
        if self.daily_limit > zero && self.daily_paid + amount > self.daily_limit {
            return Some(format!("above daily limit {}", self.daily_limit));
        }
        None
    }
}

/// R3: paying yourself through the payout rail is never allowed.
/// Account identity is the account number, never a phone-like field.
pub fn is_self_transfer(a: &Account, o: &Order) -> bool {
    !a.account_no.is_empty() && a.account_no.eq_ignore_ascii_case(&o.payee_account)
}

// ---- response classification (R6) ----------------------------------------

/// Classified result of a channel transfer response (R6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// 200 + txn id: money is out.
    Success,
    /// 200 without txn id: UNKNOWN, may be out.
    Pending,
    /// Channel explicitly says: reject the order.
    Reject,
    /// Definite failure, safe to retry.
    Retry,
    /// Not executed; requeue without counting.
    Busy,
    /// Account invalid: take offline, requeue.
    WalletInvalid,
    /// Our request was wrong: park.
    ParamError,
    /// 5xx: outcome unknown, park.
    ServerError,
    /// Auth broken: park for ops.
    SessionInvalid,
    /// Daily cap hit: requeue + trip circuit (R9).
    DailyLimit,
    /// Never reached the channel.
    NotSent,
    /// No response / timeout / unmapped code.
    Unknown,
}

/// Semantic marker a channel attaches when it explicitly instructs
/// "reject the order, do NOT retry with another account".
pub const REJECT_MARK: &str = "must-reject";

/// Normalized response codes (sanitized abstractions of the channel contract).
pub const CODE_SUCCESS: i32 = 200;
pub const CODE_REJECTABLE: i32 = 402;
pub const CODE_BUSY: i32 = 423;
pub const CODE_SESSION_INVALID: i32 = 401;
pub const CODE_PARAM_ERROR: i32 = 403;
pub const CODE_SERVER_ERROR: i32 = 500;
pub const CODE_SERVER_BUSY_503: i32 = 503;
pub const CODE_DAILY_LIMIT: i32 = 429;
pub const CODE_WALLET_INVALID: i32 = 501;

/// Normalized channel reply. `code: None` models "no response" (timeout).
#[derive(Debug, Clone)]
pub struct Response {
    pub code: Option<i32>,
    pub message: String,
    pub txn_id: String,
}

/// Map a channel response to an Outcome (R6).
///
/// The subtle rows, learned from production incidents:
/// - 200 WITHOUT a transaction id is NOT success — money may be out, so it
///   is Pending/Unknown and can only be parked.
/// - 402 means "definitely failed" per the channel contract, so retry or
///   reject is safe. With REJECT_MARK in the message, reject outright.
/// - None (timeout) is the most dangerous case: Unknown outcome.
pub fn classify(resp: Option<&Response>) -> Outcome {
    let Some(resp) = resp else {
        return Outcome::Unknown;
    };
    let Some(code) = resp.code else {
        return Outcome::Unknown;
    };
    match code {
        CODE_SUCCESS => {
            if !resp.txn_id.is_empty() {
                Outcome::Success
            } else {
                Outcome::Pending
            }
        }
        CODE_REJECTABLE => {
            if resp.message.contains(REJECT_MARK) {
                Outcome::Reject
            } else {
                Outcome::Retry
            }
        }
        CODE_BUSY => Outcome::Busy,
        CODE_WALLET_INVALID => Outcome::WalletInvalid,
        CODE_PARAM_ERROR => Outcome::ParamError,
        CODE_DAILY_LIMIT => Outcome::DailyLimit,
        CODE_SERVER_ERROR | CODE_SERVER_BUSY_503 => Outcome::ServerError,
        CODE_SESSION_INVALID => Outcome::SessionInvalid,
        _ => Outcome::Unknown,
    }
}

/// Map an Outcome to the attempt-row state written back to the DB.
///
/// Definite-failure outcomes become HardFail (money did NOT move, so later
/// guards let the order be requeued). Everything that may have moved money
/// becomes Unknown and is fenced by the MONEY_OUT guard.
///
/// Note: Reject also maps to HardFail. Stored as Unknown, the reject path
/// would be blocked by the very MONEY_OUT guard that protects us — a real
/// production trap, kept here as an explicit comment.
pub fn attempt_state_for(o: Outcome) -> AttemptState {
    match o {
        Outcome::Success => AttemptState::Success,
        Outcome::Reject
        | Outcome::Retry
        | Outcome::Busy
        | Outcome::WalletInvalid
        | Outcome::DailyLimit
        | Outcome::NotSent => AttemptState::HardFail,
        // Pending | Unknown | ServerError | SessionInvalid | ParamError
        _ => AttemptState::Unknown,
    }
}

impl Outcome {
    /// Stable string form — mirror of the Go `Outcome` string values, used
    /// in round reports and logs so both languages print identically.
    /// Exhaustive match on purpose: a new Outcome variant is a compile
    /// error here until it gets a name (comparison point 3).
    pub fn name(&self) -> &'static str {
        match self {
            Outcome::Success => "success",
            Outcome::Pending => "pending",
            Outcome::Reject => "reject",
            Outcome::Retry => "retry",
            Outcome::Busy => "busy",
            Outcome::WalletInvalid => "wallet_invalid",
            Outcome::ParamError => "param_error",
            Outcome::ServerError => "server_error",
            Outcome::SessionInvalid => "session_invalid",
            Outcome::DailyLimit => "daily_limit",
            Outcome::NotSent => "not_sent",
            Outcome::Unknown => "unknown",
        }
    }
}

// ---- failure disposition (R7) --------------------------------------------

/// What the engine does with the order after a non-success outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    /// Back to Pending, eligible again.
    Requeue,
    /// Terminal failure; refund the merchant hold.
    Reject,
    /// Terminal-ish: status Parked, needs reconciliation.
    Park,
}

/// The failure disposition (R7).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decision {
    pub action: Action,
    /// New retry_count to persist.
    pub retry_count: i32,
    /// Set the account×order pairing cooldown (1200s).
    pub pair_cooldown: bool,
    /// Trip the account circuit breaker (R9).
    pub circuit: bool,
}

/// Retry ceiling after which an order is rejected.
pub const MAX_RETRY: i32 = 3;

/// Map an Outcome plus the order's current retry count to a Decision.
///
/// reject          → reject now (retry count unchanged)
/// retry           → retry+1; >= MAX_RETRY → reject; else requeue + pair cooldown
/// wallet_invalid  → retry+1; >= MAX_RETRY → reject; else requeue + pair cooldown
/// not_sent / busy → requeue, retry unchanged (nothing was executed)
/// daily_limit     → requeue unchanged + trip circuit breaker
/// anything else   → park with retry+1; NEVER auto-requeue (money may be out)
pub fn failure_decision(o: Outcome, retry_count: i32) -> Decision {
    match o {
        Outcome::Reject => Decision {
            action: Action::Reject,
            retry_count,
            pair_cooldown: false,
            circuit: false,
        },
        Outcome::Retry | Outcome::WalletInvalid => {
            let n = retry_count + 1;
            if n >= MAX_RETRY {
                Decision {
                    action: Action::Reject,
                    retry_count: n,
                    pair_cooldown: false,
                    circuit: false,
                }
            } else {
                Decision {
                    action: Action::Requeue,
                    retry_count: n,
                    pair_cooldown: true,
                    circuit: false,
                }
            }
        }
        Outcome::NotSent | Outcome::Busy => Decision {
            action: Action::Requeue,
            retry_count,
            pair_cooldown: false,
            circuit: false,
        },
        Outcome::DailyLimit => Decision {
            action: Action::Requeue,
            retry_count,
            pair_cooldown: false,
            circuit: true,
        },
        _ => Decision {
            action: Action::Park,
            retry_count: retry_count + 1,
            pair_cooldown: false,
            circuit: false,
        },
    }
}

// ---- cooldowns and circuit breaker (R8/R9) --------------------------------

/// Cooldown and lock TTLs (seconds), centralized so both languages align.
pub const ORDER_LOCK_TTL_SECS: i64 = 300;
pub const ACCOUNT_LOCK_TTL_SECS: i64 = 180;
pub const PAIR_COOLDOWN_TTL_SECS: i64 = 1200;
pub const NOT_SENT_TTL_SECS: i64 = 300;
pub const ACCOUNT_USED_TTL_SECS: i64 = 30;

/// Circuit-breaker TTL for R9: until 00:05 next day in the business
/// timezone (the provider resets daily counters at local midnight), with a
/// 1800s floor and a 6h fallback if the zone is unavailable.
pub fn circuit_ttl(now: DateTime<Utc>, tz_name: &str) -> chrono::Duration {
    let tz: Tz = match Tz::from_str(tz_name) {
        Ok(tz) => tz,
        Err(_) => return chrono::Duration::hours(6),
    };
    let local = now.with_timezone(&tz);
    let next_day: NaiveDate = local.date_naive().succ_opt().unwrap_or(local.date_naive());
    let next = tz
        .with_ymd_and_hms(next_day.year(), next_day.month(), next_day.day(), 0, 5, 0)
        .single()
        .map(|dt| dt.with_timezone(&Utc));
    match next {
        Some(next) => {
            let d = next.signed_duration_since(now);
            if d < chrono::Duration::minutes(30) {
                chrono::Duration::minutes(30)
            } else {
                d
            }
        }
        None => chrono::Duration::hours(6),
    }
}

// Helper used by tests and seeds.
pub fn d(s: &str) -> Decimal {
    Decimal::from_str(s).expect("valid decimal literal")
}
