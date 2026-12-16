//! Greedy pairing algorithm (R1/R3/R4/R8): rank accounts by spendable cap,
//! each account picks the LARGEST order that fits its cap (ties broken by
//! earliest creation). Pure function — the snapshot comes from the caller,
//! no IO here. Rust mirror of go/internal/matcher.

use std::collections::HashMap;

use crate::domain::{is_self_transfer, Account, Order};

/// One account→order assignment decided by pairing. Claiming happens later
/// via CAS in the store (R2); pairing itself is read-only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Assignment {
    pub account_id: i64,
    pub order_id: i64,
}

/// Injected cooldown predicates (R8) plus the circuit-breaker filter (R9).
/// `None` means "never blocked".
pub struct Filters<'a> {
    /// Circuit / used / not-sent keys on the account.
    pub account_blocked: Option<&'a (dyn Fn(i64) -> bool + Send + Sync)>,
    /// Order-level cooldown.
    pub order_cooling: Option<&'a (dyn Fn(&Order) -> bool + Send + Sync)>,
    /// Account×order pairing cooldown.
    pub pair_cooling: Option<&'a (dyn Fn(i64, i64) -> bool + Send + Sync)>,
}

impl Default for Filters<'_> {
    fn default() -> Self {
        Filters {
            account_blocked: None,
            order_cooling: None,
            pair_cooling: None,
        }
    }
}

/// Pairs plus diagnostics so the runner can print WHY nothing was dispatched —
/// the single most useful log when payout throughput drops.
#[derive(Debug, Default)]
pub struct Result {
    pub pairs: Vec<Assignment>,
    pub unmatched: Vec<Order>,
    /// account id → why it took no order.
    pub account_skip: HashMap<i64, String>,
}

/// Match accounts against orders. One account takes at most one order,
/// one order goes to at most one account.
pub fn match_orders(accounts: &[Account], orders: &[Order], f: &Filters) -> Result {
    let mut res = Result::default();

    // 1. Keep eligible accounts (R1 filter).
    let mut eligible: Vec<&Account> = Vec::with_capacity(accounts.len());
    for a in accounts {
        if !a.eligible() {
            res
                .account_skip
                .insert(a.id, "not eligible (disabled/offline/no cap)".into());
            continue;
        }
        if f.account_blocked.map_or(false, |blocked| blocked(a.id)) {
            res
                .account_skip
                .insert(a.id, "blocked by circuit/usage/cooldown".into());
            continue;
        }
        eligible.push(a);
    }

    // 2. Accounts by (cap desc, balance desc) — stable keeps input order on ties.
    eligible.sort_by(|a, b| {
        let (ca, cb) = (a.max_spendable(), b.max_spendable());
        cb.cmp(&ca)
            .then_with(|| b.balance.cmp(&a.balance))
    });

    // 3. Orders by (amount desc, created_at asc) — the largest-first scan
    //    makes "first order that fits" equal to "largest order that fits".
    let mut pool: Vec<&Order> = orders
        .iter()
        .filter(|o| o.status == crate::domain::OrderStatus::Pending && o.amount.is_sign_positive())
        .collect();
    pool.sort_by(|a, b| {
        b.amount
            .cmp(&a.amount)
            .then_with(|| a.created_at.cmp(&b.created_at))
            .then_with(|| a.id.cmp(&b.id))
    });

    // 4. Greedy pass.
    let mut used: HashMap<i64, ()> = HashMap::new();
    for a in eligible {
        let cap = a.max_spendable();
        let mut first_reason: Option<String> = None;
        let mut matched = false;
        for o in &pool {
            if used.contains_key(&o.id) {
                continue;
            }
            if o.amount > cap {
                first_reason.get_or_insert(format!("no order fits cap {}", cap));
                continue; // pool is amount-desc, later orders may still fit
            }
            if is_self_transfer(a, o) {
                first_reason.get_or_insert("largest fit is self-transfer".into());
                continue;
            }
            if f.order_cooling.map_or(false, |cooling| cooling(o)) {
                first_reason.get_or_insert("largest fit cooling (order)".into());
                continue;
            }
            if f.pair_cooling.map_or(false, |cooling| cooling(a.id, o.id)) {
                first_reason.get_or_insert("largest fit cooling (pair)".into());
                continue;
            }
            if let Some(reason) = a.limit_reason(o.amount) {
                first_reason.get_or_insert(reason);
                continue;
            }
            res.pairs.push(Assignment {
                account_id: a.id,
                order_id: o.id,
            });
            used.insert(o.id, ());
            matched = true;
            break;
        }
        if !matched {
            if let Some(reason) = first_reason {
                res.account_skip.insert(a.id, reason);
            }
        }
    }

    for o in pool {
        if !used.contains_key(&o.id) {
            res.unmatched.push(o.clone());
        }
    }
    res
}
