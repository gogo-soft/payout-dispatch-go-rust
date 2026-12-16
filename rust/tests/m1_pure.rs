//! Test matrix aligned 1:1 with the Go suite (docs/02-design.md §Tests).
//! M1 scope: pure unit tests T01/T02/T05/T06/T09/T14 — no services needed.

use chrono::{TimeZone, Utc};
use rust_decimal::Decimal;

use payout_dispatcher::domain::*;
use payout_dispatcher::matcher::{match_orders, Assignment, Filters};

fn order(id: i64, amount: &str, created: chrono::DateTime<Utc>, payee: &str) -> Order {
    Order {
        id,
        code: format!("PAY-{:04}", id),
        amount: d(amount),
        payee_account: payee.to_string(),
        payee_name: String::new(),
        bank_code: String::new(),
        status: OrderStatus::Pending,
        retry_count: 0,
        claimed_by: String::new(),
        account_id: 0,
        utr: String::new(),
        accepted_at: None,
        created_at: created,
    }
}

fn account(id: i64, acc_no: &str, balance: &str, per_order: &str, daily_limit: &str, daily_paid: &str, r_min: &str, r_max: &str) -> Account {
    Account {
        id,
        owner_id: 100 + id,
        name: acc_no.to_string(),
        account_no: acc_no.to_string(),
        balance: d(balance),
        per_order_limit: d(per_order),
        daily_limit: d(daily_limit),
        daily_paid: d(daily_paid),
        range_min: d(r_min),
        range_max: d(r_max),
        enabled: true,
        online: true,
        payout_enabled: true,
    }
}

fn t0() -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0).unwrap()
}

// ---- T01_match_greedy ----------------------------------------------------

#[test]
fn t01_greedy_pairing() {
    let accounts = vec![
        account(1, "A1", "5000", "0", "0", "0", "0", "0"),    // cap 5000
        account(2, "A2", "100", "0", "0", "0", "0", "0"),     // cap 100
        account(3, "A3", "99999", "0", "0", "0", "100", "0"), // biggest cap, range min 100
        account(4, "A4", "5", "0", "0", "0", "0", "0"),       // cap 5 → nothing fits
    ];
    let orders = vec![
        order(1, "3000", t0(), "p1"),
        order(2, "500", t0() + chrono::Duration::minutes(1), "p2"),
        order(3, "80", t0() + chrono::Duration::minutes(2), "p3"),
        order(4, "30", t0() + chrono::Duration::minutes(3), "p4"),
    ];
    let res = match_orders(&accounts, &orders, &Filters::default());
    // cap desc: A3→3000, A1→500, A2→80; A4 unmatched, order 4 unmatched.
    let mut got = std::collections::HashMap::new();
    for p in &res.pairs {
        got.insert(p.account_id, p.order_id);
    }
    let want: Vec<Assignment> = vec![
        Assignment { account_id: 3, order_id: 1 },
        Assignment { account_id: 1, order_id: 2 },
        Assignment { account_id: 2, order_id: 3 },
    ];
    assert_eq!(res.pairs.len(), want.len(), "pairs = {:?}", res.pairs);
    for w in &want {
        assert_eq!(got.get(&w.account_id), Some(&w.order_id), "account {} pairing wrong", w.account_id);
    }
    assert_eq!(res.unmatched.len(), 1);
    assert_eq!(res.unmatched[0].id, 4);
    assert!(res.account_skip.contains_key(&4), "A4 must be recorded with a reason");
}

#[test]
fn t01_ties_broken_by_earliest_created() {
    let accounts = vec![account(1, "A1", "300", "0", "0", "0", "0", "0")];
    let early = order(1, "300", t0(), "p1");
    let later = order(2, "300", t0() + chrono::Duration::hours(1), "p2");
    // Feed the later one first: amount desc + created asc must still pick order 1.
    let res = match_orders(&accounts, &[later, early], &Filters::default());
    assert_eq!(res.pairs.len(), 1);
    assert_eq!(res.pairs[0].order_id, 1);
}

#[test]
fn t01_zero_means_unlimited() {
    let a = Account {
        balance: d("1000"),
        ..account(9, "A9", "0", "0", "0", "0", "0", "0")
    };
    assert!(a.eligible(), "zero limits mean unlimited → must be eligible");
    assert_eq!(a.max_spendable(), d("1000"));
}

// ---- T02_match_self_transfer ----------------------------------------------

#[test]
fn t02_self_transfer_never_paired() {
    let own = account(1, "SELF-99", "5000", "0", "0", "0", "0", "0");
    let mut o1 = order(1, "3000", t0(), "someone");
    o1.payee_account = "self-99".to_string(); // case-insensitive match
    let o2 = order(2, "100", t0() + chrono::Duration::minutes(1), "other");

    let res = match_orders(&[own], &[o1, o2], &Filters::default());
    for p in &res.pairs {
        assert_ne!(p.order_id, 1, "self-transfer order must never be paired");
    }
    assert_eq!(res.pairs.len(), 1, "should fall through to the next fitting order");
    assert_eq!(res.pairs[0].order_id, 2);
}

#[test]
fn match_honors_filters() {
    let accounts = vec![
        account(1, "A1", "5000", "0", "0", "0", "0", "0"),
        account(2, "A2", "5000", "0", "0", "0", "0", "0"),
    ];
    let orders = vec![order(1, "100", t0(), "p1")];
    let f = Filters {
        account_blocked: Some(&|id| id == 1),
        order_cooling: None,
        pair_cooling: Some(&|acc, ord| acc == 2 && ord == 1),
    };
    let res = match_orders(&accounts, &orders, &f);
    assert!(res.pairs.is_empty(), "no pairs expected, got {:?}", res.pairs);
    assert!(res.account_skip.contains_key(&1));
}

// ---- T05_classify_table ----------------------------------------------------

fn resp(code: Option<i32>, msg: &str, txn: &str) -> Response {
    Response { code, message: msg.to_string(), txn_id: txn.to_string() }
}

#[test]
fn t05_classify_table() {
    let cases: Vec<(&str, Option<Response>, Outcome)> = vec![
        ("nil response (timeout)", None, Outcome::Unknown),
        ("nil code", Some(resp(None, "", "")), Outcome::Unknown),
        ("200 with txn id", Some(resp(Some(CODE_SUCCESS), "ok", "TXN1")), Outcome::Success),
        ("200 without txn id is NOT success", Some(resp(Some(CODE_SUCCESS), "ok", "")), Outcome::Pending),
        ("402 plain is definite failure", Some(resp(Some(CODE_REJECTABLE), "declined", "")), Outcome::Retry),
        ("402 with reject mark", Some(resp(Some(CODE_REJECTABLE), "account frozen; must-reject", "")), Outcome::Reject),
        ("423 busy", Some(resp(Some(CODE_BUSY), "busy", "")), Outcome::Busy),
        ("501 wallet invalid", Some(resp(Some(CODE_WALLET_INVALID), "no such account", "")), Outcome::WalletInvalid),
        ("403 param error", Some(resp(Some(CODE_PARAM_ERROR), "bad request", "")), Outcome::ParamError),
        ("429 daily limit", Some(resp(Some(CODE_DAILY_LIMIT), "daily cap", "")), Outcome::DailyLimit),
        ("500 server error", Some(resp(Some(CODE_SERVER_ERROR), "oops", "")), Outcome::ServerError),
        ("503 server busy", Some(resp(Some(CODE_SERVER_BUSY_503), "busy", "")), Outcome::ServerError),
        ("401 session invalid", Some(resp(Some(CODE_SESSION_INVALID), "token", "")), Outcome::SessionInvalid),
        ("unmapped code", Some(resp(Some(418), "teapot", "")), Outcome::Unknown),
    ];
    for (name, input, want) in cases {
        let got = classify(input.as_ref());
        assert_eq!(got, want, "case {}", name);
    }
}

#[test]
fn t05b_attempt_states() {
    let cases: Vec<(Outcome, AttemptState)> = vec![
        (Outcome::Success, AttemptState::Success),
        // Reject must be HardFail or the MONEY_OUT guard blocks the reject path.
        (Outcome::Reject, AttemptState::HardFail),
        (Outcome::Retry, AttemptState::HardFail),
        (Outcome::Busy, AttemptState::HardFail),
        (Outcome::WalletInvalid, AttemptState::HardFail),
        (Outcome::DailyLimit, AttemptState::HardFail),
        (Outcome::NotSent, AttemptState::HardFail),
        (Outcome::Pending, AttemptState::Unknown),
        (Outcome::Unknown, AttemptState::Unknown),
        (Outcome::ServerError, AttemptState::Unknown),
        (Outcome::SessionInvalid, AttemptState::Unknown),
        (Outcome::ParamError, AttemptState::Unknown),
    ];
    for (o, want) in cases {
        assert_eq!(attempt_state_for(o), want, "attempt_state_for({:?})", o);
    }
    assert!(!money_out(AttemptState::HardFail), "HardFail must not be MoneyOut");
    for s in [AttemptState::Sent, AttemptState::Success, AttemptState::Unknown, AttemptState::Confirmed] {
        assert!(money_out(s), "state {:?} must be MoneyOut", s);
    }
}

// ---- T06_failure_actions ---------------------------------------------------

#[test]
fn t06_failure_actions() {
    // reject keeps retry count
    assert_eq!(failure_decision(Outcome::Reject, 1).retry_count, 1);
    assert_eq!(failure_decision(Outcome::Reject, 1).action, Action::Reject);
    // retry below cap requeues with pair cooldown
    let g = failure_decision(Outcome::Retry, 0);
    assert_eq!((g.action, g.retry_count, g.pair_cooldown), (Action::Requeue, 1, true));
    // retry at cap rejects
    let g = failure_decision(Outcome::Retry, 2);
    assert_eq!((g.action, g.retry_count), (Action::Reject, 3));
    // wallet_invalid behaves like retry
    let g = failure_decision(Outcome::WalletInvalid, 0);
    assert_eq!((g.action, g.retry_count, g.pair_cooldown), (Action::Requeue, 1, true));
    let g = failure_decision(Outcome::WalletInvalid, 2);
    assert_eq!((g.action, g.retry_count), (Action::Reject, 3));
    // busy / not_sent requeue without counting
    let g = failure_decision(Outcome::Busy, 1);
    assert_eq!((g.action, g.retry_count, g.pair_cooldown), (Action::Requeue, 1, false));
    let g = failure_decision(Outcome::NotSent, 2);
    assert_eq!((g.action, g.retry_count), (Action::Requeue, 2));
    // daily_limit requeues and trips circuit
    let g = failure_decision(Outcome::DailyLimit, 0);
    assert_eq!((g.action, g.retry_count, g.circuit), (Action::Requeue, 0, true));
    // unknown / pending / server_error park, never requeue
    for o in [Outcome::Unknown, Outcome::Pending, Outcome::ServerError, Outcome::SessionInvalid, Outcome::ParamError] {
        let g = failure_decision(o, 0);
        assert_eq!(g.action, Action::Park, "{:?} must park", o);
        assert_eq!(g.retry_count, 1);
    }
}

// ---- T09_circuit_ttl ---------------------------------------------------------

#[test]
fn t09_circuit_ttl() {
    // Build instants whose KARACHI-local time is 10:00 / 23:50 / 00:05,
    // mirroring the Go test (time.Date(..., karachi)).
    let kar: chrono_tz::Tz = "Asia/Karachi".parse().unwrap();
    let morning = kar.with_ymd_and_hms(2024, 1, 1, 10, 0, 0).unwrap().with_timezone(&Utc);
    let late = kar.with_ymd_and_hms(2024, 1, 1, 23, 50, 0).unwrap().with_timezone(&Utc);
    let at_five = kar.with_ymd_and_hms(2024, 1, 1, 0, 5, 0).unwrap().with_timezone(&Utc);
    // Mid-morning: TTL runs to 00:05 next day = 14h05m = 50700s.
    assert_eq!(circuit_ttl(morning, "Asia/Karachi"), chrono::Duration::seconds(50700));
    // 23:50 local → only 15m left → 30m floor applies.
    assert_eq!(circuit_ttl(late, "Asia/Karachi"), chrono::Duration::minutes(30));
    // 00:05 local → next 00:05 = 24h.
    assert_eq!(circuit_ttl(at_five, "Asia/Karachi"), chrono::Duration::hours(24));
    // Unloadable timezone → 6h fallback.
    assert_eq!(circuit_ttl(morning, "Not/AZone"), chrono::Duration::hours(6));
}

// ---- T14_decimal ---------------------------------------------------------------

#[test]
fn t14_decimal() {
    let sum = d("0.1") + d("0.2");
    assert_eq!(sum, d("0.3"), "0.1+0.2 must be exactly 0.3");
    // Cap math with zero = unlimited semantics.
    let a = Account {
        balance: d("1000.50"),
        per_order_limit: Decimal::ZERO, // unlimited
        daily_limit: d("5000"),
        daily_paid: d("4999.99"),       // only 0.01 daily left
        range_min: d("100"),
        range_max: Decimal::ZERO,       // unlimited
        ..account(9, "A9", "0", "0", "0", "0", "0", "0")
    };
    assert_eq!(a.max_spendable(), d("0.01"), "daily remaining must bind");
    assert!(a.limit_reason(d("0.02")).is_some(), "0.02 must exceed 0.01 remaining");
    // Negative remaining normalizes to zero, never a negative cap.
    let b = Account {
        balance: d("10"),
        daily_limit: d("5"),
        daily_paid: d("9"),
        ..account(9, "A9", "0", "0", "0", "0", "0", "0")
    };
    assert_eq!(b.max_spendable(), Decimal::ZERO);
}
