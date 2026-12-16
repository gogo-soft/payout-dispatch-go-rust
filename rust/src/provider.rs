//! Programmable payout-channel simulator (L1 adapter) — mirror of
//! `go/internal/provider/simulator.go`.
//!
//! Production would swap this for real channel HTTP; the engine and domain
//! never change when that happens (docs/02-design.md §2).
//!
//! The simulator is scripted per order code: each ScriptedResponse is
//! consumed in order; when the script is exhausted the default answer is a
//! success with an auto-generated transaction id. A scripted entry with
//! `is_timeout` is delivered as `Err(ProviderError::Timeout)`, which the
//! engine classifies as Outcome::Unknown (R6) — that is how the "no answer /
//! timeout" row of the failure matrix is produced.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

use crate::port::{Provider, ProviderError, TransferRequest, TransferResponse};

/// One canned channel answer for an order code.
#[derive(Debug, Clone)]
pub struct ScriptedResponse {
    /// Channel status code (200 = accepted).
    pub code: i32,
    /// Provider transaction id (empty when code != 200).
    pub txn_id: String,
    /// Channel message.
    pub message: String,
    /// true → the engine sees "no answer" (timeout), never a retryable error.
    pub is_timeout: bool,
    /// Simulated channel latency.
    pub delay: Duration,
}

impl ScriptedResponse {
    /// Plain success with the given transaction id.
    pub fn success(txn_id: &str) -> Self {
        Self {
            code: 200,
            txn_id: txn_id.to_string(),
            message: String::new(),
            is_timeout: false,
            delay: Duration::ZERO,
        }
    }

    /// Scripted timeout: delivered as Err(ProviderError::Timeout). The port
    /// contract says a missing answer is NEVER a retryable failure.
    pub fn timeout() -> Self {
        Self {
            code: 0,
            txn_id: String::new(),
            message: String::new(),
            is_timeout: true,
            delay: Duration::ZERO,
        }
    }

    /// Attach simulated latency (builder). The engine's 60s transfer timeout
    /// cancels the sleep when the deadline passes — same cancellation shape
    /// as the Go side's ctx.Done() select.
    pub fn with_delay(mut self, d: Duration) -> Self {
        self.delay = d;
        self
    }
}

/// One recorded Transfer call (for scenario printing/tests).
#[derive(Debug, Clone)]
pub struct CallRecord {
    pub order_code: String,
    pub account_id: i64,
    pub amount: String,
    pub time: DateTime<Utc>,
}

/// Simulator implements port::Provider with scripted, in-process answers.
pub struct Simulator {
    mu: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    scripts: HashMap<String, VecDeque<ScriptedResponse>>,
    balances: HashMap<i64, Decimal>,
    calls: Vec<CallRecord>,
    txn_seq: i64,
}

impl Simulator {
    /// Empty simulator: every account has balance 0 and every order falls
    /// through to the default success answer.
    pub fn new() -> Self {
        Self {
            mu: Mutex::new(Inner::default()),
        }
    }

    /// Queue canned responses for one order code, consumed in order.
    pub fn script(&self, order_code: &str, resps: Vec<ScriptedResponse>) {
        let mut inner = self.mu.lock().expect("simulator mutex poisoned");
        inner
            .scripts
            .entry(order_code.to_string())
            .or_default()
            .extend(resps);
    }

    /// Set the balance QueryBalance reports for an account.
    pub fn set_balance(&self, account_id: i64, bal: Decimal) {
        let mut inner = self.mu.lock().expect("simulator mutex poisoned");
        inner.balances.insert(account_id, bal);
    }

    /// Recorded transfer calls so far (copy).
    pub fn calls(&self) -> Vec<CallRecord> {
        self.mu
            .lock()
            .expect("simulator mutex poisoned")
            .calls
            .clone()
    }
}

#[async_trait]
impl Provider for Simulator {
    /// Scripted balance; unset accounts report 0.
    async fn query_balance(&self, account_id: i64) -> Result<Decimal, ProviderError> {
        let inner = self.mu.lock().expect("simulator mutex poisoned");
        Ok(inner
            .balances
            .get(&account_id)
            .copied()
            .unwrap_or(Decimal::ZERO))
    }

    /// No daily limit and nothing paid yet (the seed data carries limits on
    /// the account rows themselves).
    async fn query_limits(&self, _account_id: i64) -> Result<(Decimal, Decimal), ProviderError> {
        Ok((Decimal::ZERO, Decimal::ZERO))
    }

    /// Consume the next scripted answer for the order code, or synthesize the
    /// default success. `is_timeout` → Err(ProviderError::Timeout): the engine
    /// must treat "no answer" as Outcome::Unknown and park the order (R6).
    async fn transfer(&self, req: TransferRequest) -> Result<TransferResponse, ProviderError> {
        // Pop the scripted answer (or synthesize the default) under the lock,
        // then sleep OUTSIDE the lock — the delay must not block other calls.
        let next = {
            let mut inner = self.mu.lock().expect("simulator mutex poisoned");
            inner.calls.push(CallRecord {
                order_code: req.order_code.clone(),
                account_id: req.account_id,
                amount: req.amount.to_string(),
                time: Utc::now(),
            });
            let scripted = inner
                .scripts
                .get_mut(&req.order_code)
                .and_then(|q| q.pop_front());
            match scripted {
                Some(s) => s,
                None => {
                    inner.txn_seq += 1;
                    ScriptedResponse::success(&format!("SIM-TXN-{:06}", inner.txn_seq))
                }
            }
        };

        if !next.delay.is_zero() {
            tokio::time::sleep(next.delay).await;
        }
        if next.is_timeout {
            return Err(ProviderError::Timeout);
        }
        Ok(TransferResponse {
            code: next.code,
            txn_id: next.txn_id,
            message: next.message,
        })
    }
}