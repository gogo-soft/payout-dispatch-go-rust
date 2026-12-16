//! Dispatch engine (L3) — mirror of `go/internal/engine/engine.go`.
//!
//! Depends ONLY on the port interfaces (L2): it never knows whether the
//! adapter underneath is real MySQL/Redis or an in-memory fake. Same five
//! steps every round (docs/02-design.md §2):
//!
//! 1. emergency-stop check (R13)
//! 2. recover stale claims + resume stuck orders (R10)
//! 3. read candidates, pair them (R1/R3/R4, R8 cooldowns)
//! 4. process each pair with bounded concurrency (lock → claim → attempt →
//!    transfer → settle/fail, R5/R6/R7/R9/R12)
//! 5. relay the outbox (R11)
//!
//! Comparison points (docs/02-design.md §4):
//! 1. Concurrency: Go errgroup + semaphore channel vs tokio `Semaphore` +
//!    `JoinSet` here.
//! 2. Lock release: Go `defer Release(token)` vs the explicit single-exit
//!    release below (the RAII `locks::LeaseGuard` alternative).
//! 3. Transfer state machine: Go `switch` vs exhaustive `match` on
//!    `domain::Action` / `domain::Outcome`.
//! 4. Money: Go shopspring/decimal vs `rust_decimal::Decimal`.
//! 5. Errors: Go `if err != nil` vs `Result` + thiserror; a missing channel
//!    answer is `Err(ProviderError::Timeout)`, never a nil response.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::domain::{self, Account, Action, Attempt, AttemptState, Order, Outcome};
use crate::matcher::{self, Assignment, Filters};
use crate::port::{Locks, Notifier, Provider, Store, StoreError, TransferRequest};

/// Maximum number of pairs processed concurrently in one round.
pub const DEFAULT_CONCURRENCY: usize = 20;

/// Hard deadline for one channel transfer call (R6). Exceeding it means
/// "no answer": Outcome::Unknown, never a retryable failure.
pub const TRANSFER_TIMEOUT: Duration = Duration::from_secs(60);

/// A Claimed order older than this with NO money-out attempt is stale (R10).
pub const STALE_AFTER: Duration = Duration::from_secs(120);

/// A Claimed order older than this WITH a money-out attempt is stuck (R10).
pub const STUCK_AFTER: Duration = Duration::from_secs(300);

/// Outcome of processing one order×account pair.
#[derive(Debug, Clone)]
pub struct PairResult {
    pub order_id: i64,
    pub order_code: String,
    pub account_id: i64,
    /// `domain::Outcome::name()` of the channel answer ("" when the channel
    /// was never reached, e.g. lock busy or claim lost).
    pub outcome: String,
    /// What the engine did: settle / release / reject / park / skip / error.
    pub action: String,
    /// Human-readable detail for the round report.
    pub detail: String,
}

/// Aggregate of one dispatch round (printed by the dispatcher scenarios).
#[derive(Debug, Default, Clone)]
pub struct RoundReport {
    /// True when the round was skipped by the emergency-stop key (R13).
    pub stopped: bool,
    /// Pairs the matcher produced this round.
    pub pairs: Vec<Assignment>,
    /// One entry per processed pair.
    pub results: Vec<PairResult>,
    /// Orders settled (status Settled, outbox row written).
    pub settled: usize,
    /// Outbox rows published and deleted this round.
    pub relayed: usize,
    /// Orders no eligible account could pay.
    pub unmatched: Vec<Order>,
    /// account_id → skip reason (account failed eligibility checks).
    pub account_skip: HashMap<i64, String>,
    /// Non-fatal errors worth surfacing.
    pub errors: Vec<String>,
}

/// The dispatch engine. Cheap to clone (all shared state is Arc'd); each
/// pair task gets its own clone.
#[derive(Clone)]
pub struct Engine {
    pub store: Arc<dyn Store>,
    pub locks: Arc<dyn Locks>,
    pub provider: Arc<dyn Provider>,
    pub notifier: Arc<dyn Notifier>,
    /// This dispatcher's identity, written into `orders.claimed_by` (R2).
    pub instance_id: String,
    /// Business timezone for the circuit-breaker TTL (R9).
    pub tz_name: String,
    /// Bounded concurrency (step 4).
    pub concurrency: usize,
    /// Injectable clock; None → `Utc::now`.
    pub now: Option<Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>>,
    /// Injectable logger; None → silent.
    pub log: Option<Arc<dyn Fn(&str) + Send + Sync>>,
}

impl Engine {
    /// Wire an engine from the four port adapters.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        store: Arc<dyn Store>,
        locks: Arc<dyn Locks>,
        provider: Arc<dyn Provider>,
        notifier: Arc<dyn Notifier>,
        instance_id: &str,
        tz_name: &str,
        concurrency: usize,
    ) -> Self {
        Self {
            store,
            locks,
            provider,
            notifier,
            instance_id: instance_id.to_string(),
            tz_name: tz_name.to_string(),
            concurrency,
            now: None,
            log: None,
        }
    }

    /// Current time (injectable for tests).
    pub fn now(&self) -> DateTime<Utc> {
        match &self.now {
            Some(f) => f(),
            None => Utc::now(),
        }
    }

    /// Log a line (injectable; silent by default).
    pub fn logf(&self, msg: &str) {
        if let Some(f) = &self.log {
            f(msg);
        }
    }

    /// Run one full dispatch round. Returns the round report.
    pub async fn run_round(&self) -> Result<RoundReport, StoreError> {
        let mut rep = RoundReport::default();

        // ---- step 1: emergency stop (R13) -------------------------------
        // A present kill key skips the whole round. A lock error is fatal for
        // the round (mirror Go: return it). LockError has no From into
        // StoreError, so map it explicitly instead of `?`.
        match self.locks.emergency_stop().await {
            Ok(true) => {
                rep.stopped = true;
                self.logf("round skipped: emergency stop key exists");
                return Ok(rep);
            }
            Ok(false) => {}
            Err(e) => return Err(StoreError::Other(format!("emergency stop check: {e}"))),
        }

        // ---- step 2: recover stale claims, resume stuck orders (R10) ----
        self.recover_stale().await;
        self.resume_stuck().await;

        // ---- step 3: read candidates + pair (R1/R3/R4, R8) --------------
        let snap = self.store.read_candidates().await?;

        // Pre-compute the cooldown/blocked sets so the matcher filters stay
        // synchronous closures (one Redis EXISTS per candidate, cheap keys).
        let blocked = self.blocked_accounts(&snap.accounts).await;
        let cooling = self.cooling_pairs(&snap.accounts, &snap.orders).await;

        // Bind filter closures to named variables: a `&dyn Fn` field must not
        // borrow a temporary closure (it would be dropped at the end of the
        // `let`). `HashSet::contains` takes `&Q`, hence `&id`.
        let account_blocked = |id: i64| blocked.contains(&id);
        let pair_cooling = |acc: i64, ord: i64| cooling.contains(&(acc, ord));
        let filters = Filters {
            account_blocked: Some(&account_blocked),
            order_cooling: None,
            pair_cooling: Some(&pair_cooling),
        };
        let res = matcher::match_orders(&snap.accounts, &snap.orders, &filters);
        rep.pairs = res.pairs;
        rep.unmatched = res.unmatched;
        rep.account_skip = res.account_skip;

        // ---- step 4: bounded-concurrency pair processing -----------------
        // Comparison point 1: Go uses errgroup + a semaphore channel; here a
        // tokio Semaphore bounds in-flight tasks and a JoinSet collects them.
        let sem = Arc::new(Semaphore::new(self.concurrency));
        let mut set = JoinSet::new();
        for p in rep.pairs.clone() {
            let Some(order) = snap.orders.iter().find(|o| o.id == p.order_id).cloned() else {
                continue;
            };
            let Some(account) = snap.accounts.iter().find(|a| a.id == p.account_id).cloned()
            else {
                continue;
            };
            let permit = sem.clone().acquire_owned().await.expect("semaphore closed");
            let eng = self.clone();
            set.spawn(async move {
                let _permit = permit;
                eng.process_pair(order, account).await
            });
        }
        while let Some(joined) = set.join_next().await {
            match joined {
                Ok(r) => {
                    if r.action == "settle" {
                        rep.settled += 1;
                    }
                    rep.results.push(r);
                }
                Err(e) => rep.errors.push(format!("pair task failed: {e}")),
            }
        }

        // ---- step 5: relay the outbox (R11) ------------------------------
        match self.relay_outbox().await {
            Ok(n) => rep.relayed = n,
            Err(e) => rep.errors.push(format!("relay outbox: {e}")),
        }

        for r in &rep.results {
            self.logf(&format!(
                "order {} acc={} → outcome={} action={} {}",
                r.order_code, r.account_id, r.outcome, r.action, r.detail
            ));
        }
        Ok(rep)
    }

    /// Process one claimed order-account pair end to end (R1-R8, R12).
    ///
    /// Lock discipline (comparison point 2): Go uses `defer release(...)`; Rust
    /// has no defer, so every exit path releases explicitly. Order lock is
    /// acquired first, account lock second (fixed order = no deadlock), and
    /// released in reverse.
    async fn process_pair(&self, order: Order, account: Account) -> PairResult {
        let mut r = PairResult {
            order_id: order.id,
            order_code: order.code.clone(),
            account_id: account.id,
            outcome: String::new(),
            action: String::new(),
            detail: String::new(),
        };

        // 1. Order lock — one dispatcher per order at a time.
        let o_key = Self::order_lock_key(order.id);
        let o_ttl = Duration::from_secs(domain::ORDER_LOCK_TTL_SECS.max(0) as u64);
        let o_tok = match self.locks.acquire(&o_key, o_ttl).await {
            Ok(Some(t)) => t,
            Ok(None) => {
                r.action = "skipped".into();
                r.detail = "order lock held by another dispatcher".into();
                return r;
            }
            Err(e) => {
                r.action = "error".into();
                r.detail = format!("order lock: {e}");
                return r;
            }
        };

        // 2. CAS claim (R2): the pairing was a snapshot; THIS is the safety
        //    point. Losing the CAS is normal contention, not an error.
        match self.store.claim_order(order.id, &self.instance_id).await {
            Ok(true) => {}
            Ok(false) => {
                r.action = "skipped".into();
                r.detail = "claim lost (another dispatcher won the CAS)".into();
                let _ = self.locks.release(&o_key, &o_tok).await;
                return r;
            }
            Err(e) => {
                r.action = "error".into();
                r.detail = format!("claim: {e}");
                let _ = self.locks.release(&o_key, &o_tok).await;
                return r;
            }
        }

        // 3. Account lock (second in the fixed order).
        let a_key = Self::account_lock_key(account.id);
        let a_ttl = Duration::from_secs(domain::ACCOUNT_LOCK_TTL_SECS.max(0) as u64);
        let a_tok = match self.locks.acquire(&a_key, a_ttl).await {
            Ok(Some(t)) => t,
            Ok(None) => {
                // Account busy: put the order back, no retry bump (nothing ran).
                let _ = self.store.release_order(order.id, false).await;
                r.outcome = "not_sent".into();
                r.action = "skipped".into();
                r.detail = "account lock held".into();
                let _ = self.locks.release(&o_key, &o_tok).await;
                return r;
            }
            Err(e) => {
                r.action = "error".into();
                r.detail = format!("account lock: {e}");
                let _ = self.locks.release(&o_key, &o_tok).await;
                return r;
            }
        };

        // From here BOTH locks are held; every exit releases both.

        // 4. Balance re-check against the live spendable amount (R4).
        let bal = match self.provider.query_balance(account.id).await {
            Ok(b) => b,
            Err(e) => {
                r.action = "error".into();
                r.detail = format!("query balance: {e}");
                self.release_both(&o_key, &o_tok, &a_key, &a_tok).await;
                return r;
            }
        };
        if bal < order.amount {
            let _ = self.store.release_order(order.id, false).await;
            let _ = self
                .locks
                .set_cooldown(
                    &Self::not_sent_key(account.id),
                    Duration::from_secs(domain::NOT_SENT_TTL_SECS.max(0) as u64),
                )
                .await;
            r.outcome = "not_sent".into();
            r.action = "release".into();
            r.detail = format!("balance {} < amount {}", bal, order.amount);
            self.release_both(&o_key, &o_tok, &a_key, &a_tok).await;
            return r;
        }

        // 5. Attempt row FIRST, transfer second (R12): crash-safe idempotency.
        let idem = format!("{}-{}-{}", order.code, account.id, order.retry_count + 1);
        let attempt = Attempt {
            id: 0,
            order_code: order.code.clone(),
            idem_key: idem.clone(),
            account_id: account.id,
            amount: order.amount,
            state: AttemptState::Sent,
            provider_txn_id: String::new(),
            provider_code: 0,
            provider_msg: String::new(),
            created_at: self.now(),
            finished_at: None,
        };
        match self.store.insert_attempt(&attempt).await {
            Ok(()) => {}
            Err(StoreError::DuplicateAttempt) => {
                // A row with this idem_key already exists: the transfer was
                // already initiated once. Park, never re-send (R12).
                let _ = self.store.park_order(order.id).await;
                r.outcome = "unknown".into();
                r.action = "park".into();
                r.detail = "duplicate idem_key: transfer NOT initiated".into();
                self.release_both(&o_key, &o_tok, &a_key, &a_tok).await;
                return r;
            }
            Err(e) => {
                r.action = "error".into();
                r.detail = format!("insert attempt: {e}");
                self.release_both(&o_key, &o_tok, &a_key, &a_tok).await;
                return r;
            }
        }

        // 6. Transfer with a hard timeout (R6). Timeout or channel error means
        //    "no answer" = UNKNOWN — never assume failure (money may be out).
        let req = TransferRequest {
            order_code: order.code.clone(),
            idem_key: idem.clone(),
            account_id: account.id,
            amount: order.amount,
            payee_account: order.payee_account.clone(),
            payee_name: order.payee_name.clone(),
            bank_code: order.bank_code.clone(),
        };
        let provider = self.provider.clone();
        let resp_fut = provider.transfer(req);
        let resp = match tokio::time::timeout(TRANSFER_TIMEOUT, resp_fut).await {
            Ok(Ok(resp)) => Some(resp),
            Ok(Err(_)) => None,
            Err(_elapsed) => None,
        };

        // 7. Classify (R6) → attempt state → settle or failure decision (R7).
        let dr = resp.as_ref().map(|resp| domain::Response {
            code: Some(resp.code),
            message: resp.message.clone(),
            txn_id: resp.txn_id.clone(),
        });
        let outcome = domain::classify(dr.as_ref());
        let state = domain::attempt_state_for(outcome);
        r.outcome = outcome.name().to_string();

        let (utr, code, msg) = match &resp {
            Some(resp) => (resp.txn_id.clone(), resp.code, resp.message.clone()),
            None => (String::new(), 0, String::new()),
        };
        if let Err(e) = self
            .store
            .update_attempt_result(&idem, state, &utr, code, &msg)
            .await
        {
            // Outcome already decided; log and keep going (mirror Go).
            self.logf(&format!("update attempt {idem}: {e}"));
        }

        if outcome == Outcome::Success {
            self.settle(&order, &account, &utr, &mut r).await;
            self.release_both(&o_key, &o_tok, &a_key, &a_tok).await;
            return r;
        }

        // 8. Failure decision (R7): reject / requeue / park, plus circuit (R8).
        let dec = domain::failure_decision(outcome, order.retry_count);
        match dec.action {
            Action::Reject => match self.store.reject_order(order.id).await {
                Ok(_) => r.action = "reject".into(),
                Err(e) => {
                    r.action = "error".into();
                    r.detail = format!("reject: {e}");
                    self.release_both(&o_key, &o_tok, &a_key, &a_tok).await;
                    return r;
                }
            },
            Action::Requeue => {
                let bump = dec.retry_count > order.retry_count;
                match self.store.release_order(order.id, bump).await {
                    Ok(_) => {
                        r.action = "release".into();
                        if dec.pair_cooldown {
                            let _ = self
                                .locks
                                .set_cooldown(
                                    &Self::pair_cooldown_key(account.id, order.id),
                                    Duration::from_secs(domain::PAIR_COOLDOWN_TTL_SECS.max(0) as u64),
                                )
                                .await;
                        }
                    }
                    Err(e) => {
                        r.action = "error".into();
                        r.detail = format!("release: {e}");
                        self.release_both(&o_key, &o_tok, &a_key, &a_tok).await;
                        return r;
                    }
                }
            }
            Action::Park => match self.store.park_order(order.id).await {
                Ok(_) => r.action = "park".into(),
                Err(e) => {
                    r.action = "error".into();
                    r.detail = format!("park: {e}");
                    self.release_both(&o_key, &o_tok, &a_key, &a_tok).await;
                    return r;
                }
            },
        }
        if dec.circuit {
            let ttl = domain::circuit_ttl(self.now(), &self.tz_name);
            let _ = self
                .locks
                .set_cooldown(
                    &Self::circuit_key(account.id, "daily_limit"),
                    Duration::from_secs(ttl.num_seconds().max(0) as u64),
                )
                .await;
            r.detail = format!("circuit tripped ttl={}s", ttl.num_seconds());
        }

        self.release_both(&o_key, &o_tok, &a_key, &a_tok).await;
        r
    }

    /// Settle a successful transfer (R11): ledger + order settlement + outbox
    /// in ONE transaction (the store adapter does that). Merchant notify happens
    /// only via the outbox relay at the end of the round — never inline here.
    async fn settle(&self, order: &Order, account: &Account, utr: &str, r: &mut PairResult) {
        let payload = serde_json::to_vec(&serde_json::json!({
            "order_code": order.code,
            "utr": utr,
            "amount": order.amount.to_string(),
            "account_id": account.id,
        }))
        .unwrap_or_default();
        match self.store.settle(order.id, account.id, utr, &payload).await {
            Ok(true) => {
                r.action = "settle".into();
                r.detail = format!("utr={utr}");
                // Success cooldown is account-level (used key), R8.
                let _ = self
                    .locks
                    .set_cooldown(
                        &Self::used_key(account.id),
                        Duration::from_secs(domain::ACCOUNT_USED_TTL_SECS.max(0) as u64),
                    )
                    .await;
            }
            Ok(false) => {
                // State check failed (order no longer ours / already settled).
                // Park conservatively; park_order's own guard keeps this safe.
                match self.store.park_order(order.id).await {
                    Ok(_) => {
                        r.action = "park".into();
                        r.detail = "settle state-check failed; parked".into();
                    }
                    Err(e) => {
                        r.action = "error".into();
                        r.detail = format!("settle state-check failed, park errored: {e}");
                    }
                }
            }
            Err(e) => {
                r.action = "error".into();
                r.detail = format!("settle: {e}");
            }
        }
    }

    /// R10 step 1: orders claimed by a dead dispatcher that produced NO
    /// money-out attempt are stale; release them back to Pending. A live order
    /// lock means the owner is still alive — skip (R10's two-condition rule).
    async fn recover_stale(&self) {
        let before = self.now() - chrono::Duration::seconds(STALE_AFTER.as_secs() as i64);
        let orders = match self.store.recoverable_stale(before).await {
            Ok(o) => o,
            Err(e) => {
                self.logf(&format!("recover_stale: {e}"));
                return;
            }
        };
        for o in orders {
            let locked = match self.locks.cooling(&Self::order_lock_key(o.id)).await {
                Ok(l) => l,
                Err(e) => {
                    self.logf(&format!("recover_stale: lock probe order {}: {e}", o.id));
                    continue;
                }
            };
            if locked {
                self.logf(&format!("recover_stale: order {} still locked, skipped", o.code));
                continue;
            }
            match self.store.release_order(o.id, false).await {
                Ok(released) => self.logf(&format!(
                    "recover_stale: order {} released to Pending: {released}",
                    o.code
                )),
                Err(e) => self.logf(&format!("recover_stale: order {} release: {e}", o.id)),
            }
        }
    }

    /// R10 step 2: orders claimed before the stuck threshold that DO own a
    /// money-out attempt. With a UTR, settle from the stuck attempt; otherwise
    /// park — money may already be out, so never auto-requeue.
    async fn resume_stuck(&self) {
        let before = self.now() - chrono::Duration::seconds(STUCK_AFTER.as_secs() as i64);
        let orders = match self.store.stuck_with_attempt(before).await {
            Ok(o) => o,
            Err(e) => {
                self.logf(&format!("resume_stuck: {e}"));
                return;
            }
        };
        for o in orders {
            if !o.utr.is_empty() {
                let payload = serde_json::to_vec(&serde_json::json!({
                    "order_code": o.code,
                    "utr": o.utr,
                }))
                .unwrap_or_default();
                if let Ok(true) = self
                    .store
                    .settle(o.id, o.account_id, &o.utr, &payload)
                    .await
                {
                    self.logf(&format!(
                        "resume_stuck: order {} settled from stuck attempt",
                        o.code
                    ));
                    continue;
                }
            }
            match self.store.park_order(o.id).await {
                Ok(_) => self.logf(&format!(
                    "resume_stuck: order {} parked (money may be out)",
                    o.code
                )),
                Err(e) => self.logf(&format!("resume_stuck: order {} park: {e}", o.id)),
            }
        }
    }

    /// R11: publish pending outbox rows, then delete. At-least-once; a publish
    /// failure leaves the row in place for the next round (never fatal).
    async fn relay_outbox(&self) -> Result<usize, StoreError> {
        let rows = self.store.list_unpublished_outbox(100).await?;
        let mut n = 0;
        for row in rows {
            if let Err(e) = self.notifier.publish(&row.order_code, &row.payload).await {
                self.logf(&format!(
                    "relay: publish {} failed: {e} (retry next round)",
                    row.order_code
                ));
                continue;
            }
            match self.store.delete_outbox(row.id).await {
                Ok(()) => n += 1,
                Err(e) => self.logf(&format!("relay: delete outbox {}: {e}", row.id)),
            }
        }
        Ok(n)
    }

    // ---- pairing filters (mirror of accountBlocked / pairCooling) --------

    /// Circuit / used / not-sent keys on the account (R8/R14). One Redis
    /// EXISTS per key per round — cheap at this scale; results are
    /// pre-computed so the matcher filters stay synchronous closures.
    async fn blocked_accounts(&self, accounts: &[Account]) -> HashSet<i64> {
        let mut blocked = HashSet::new();
        for acc in accounts {
            for key in [
                Self::used_key(acc.id),
                Self::not_sent_key(acc.id),
                Self::circuit_key(acc.id, "daily_limit"),
            ] {
                if let Ok(true) = self.locks.cooling(&key).await {
                    blocked.insert(acc.id);
                    break;
                }
            }
        }
        blocked
    }

    /// Account×order pairing cooldown (R8): pre-compute the existing pair
    /// keys over the candidate cross-product.
    async fn cooling_pairs(&self, accounts: &[Account], orders: &[Order]) -> HashSet<(i64, i64)> {
        let mut cooling = HashSet::new();
        for acc in accounts {
            for ord in orders {
                let key = Self::pair_cooldown_key(acc.id, ord.id);
                if let Ok(true) = self.locks.cooling(&key).await {
                    cooling.insert((acc.id, ord.id));
                }
            }
        }
        cooling
    }

    /// Release both leases, order lock LAST (reverse of the fixed acquire
    /// order); errors are swallowed deliberately — the lease TTL is the
    /// backstop, a failed release only delays the next attempt.
    async fn release_both(&self, o_key: &str, o_tok: &str, a_key: &str, a_tok: &str) {
        let _ = self.locks.release(a_key, a_tok).await;
        let _ = self.locks.release(o_key, o_tok).await;
    }

    // Key scheme (shared with the Redis integration tests).
    pub fn order_lock_key(id: i64) -> String {
        format!("payout:lock:order:{id}")
    }
    pub fn account_lock_key(id: i64) -> String {
        format!("payout:lock:account:{id}")
    }
    pub fn pair_cooldown_key(acc: i64, ord: i64) -> String {
        format!("payout:cooldown:pair:{acc}:{ord}")
    }
    pub fn circuit_key(acc: i64, reason: &str) -> String {
        format!("payout:circuit:{acc}:{reason}")
    }
    pub fn used_key(acc: i64) -> String {
        format!("payout:cooldown:used:{acc}")
    }
    pub fn not_sent_key(acc: i64) -> String {
        format!("payout:cooldown:notsent:{acc}")
    }
}