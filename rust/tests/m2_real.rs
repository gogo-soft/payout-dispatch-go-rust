//! M2 integration tests against REAL MySQL + REAL Redis — mirror of
//! `go/internal/store/mysql_integration_test.go` and
//! `go/internal/locks/redis_integration_test.go`. Same test names (T03/T04/
//! T07/T12/T13), same assertions, so the two languages prove the same
//! contract. Skipped when DATABASE_URL / REDIS_ADDR are unset.
//!
//! Run: DATABASE_URL='mysql://root@127.0.0.1:3306/payout_dispatch' \
//!      REDIS_ADDR='127.0.0.1:16379' cargo test --test m2_real

use chrono::Utc;
use payout_dispatcher::domain::{Attempt, AttemptState};
use payout_dispatcher::locks::{LeaseGuard, RedisLocks};
use payout_dispatcher::port::{Locks, Store, StoreError};
use payout_dispatcher::store::MySqlStore;
use rust_decimal::Decimal;
use sqlx::mysql::MySqlPool;
use std::time::Duration;

fn dsn() -> Option<String> {
    std::env::var("DATABASE_URL").ok().filter(|s| !s.is_empty())
}

fn redis_addr() -> Option<String> {
    std::env::var("REDIS_ADDR").ok().filter(|s| !s.is_empty())
}

/// MySQL tests TRUNCATE + reseed shared tables; tokio::test runs them in
/// parallel by default, so serialize every test that touches the fixture.
/// (Go's `go test` runs sequentially within a package — same guarantee.)
static MYSQL_FIXTURE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn lock_fixture() -> tokio::sync::MutexGuard<'static, ()> {
    MYSQL_FIXTURE_LOCK.lock().await
}

async fn connect_or_skip() -> Option<MySqlStore> {
    let url = match dsn() {
        Some(u) => u,
        None => {
            eprintln!("skipping: set DATABASE_URL");
            return None;
        }
    };
    match MySqlStore::connect(&url).await {
        Ok(s) => Some(s),
        Err(e) => {
            eprintln!("skipping: mysql unreachable ({e})");
            None
        }
    }
}

/// Truncate all tables and seed two known accounts — identical state for
/// every test (idempotent reruns).
async fn reset_fixture(pool: &MySqlPool) {
    for t in ["attempts", "outbox", "ledger_entries", "orders", "accounts"] {
        sqlx::query(&format!("TRUNCATE TABLE {t}"))
            .execute(pool)
            .await
            .expect("truncate");
    }
    sqlx::query(
        "INSERT INTO accounts (id, owner_id, name, account_no, balance, per_order_limit, \
         daily_limit, daily_paid, range_min, range_max) VALUES \
         (1, 101, 'wallet-a', 'ACC-1001', 50000.00, 0, 0, 0, 0, 0), \
         (2, 102, 'wallet-b', 'ACC-1002', 20000.00, 15000, 0, 0, 0, 0)",
    )
    .execute(pool)
    .await
    .expect("seed accounts");
}

async fn insert_order(pool: &MySqlPool, id: i64, code: &str, amount: &str, status: i8) {
    sqlx::query(
        "INSERT INTO orders (id, code, amount, payee_account, payee_name, bank_code, status) \
         VALUES (?, ?, ?, 'ACC-9001', 'Ann', 'BANK01', ?)",
    )
    .bind(id)
    .bind(code)
    .bind(Decimal::from_str_exact(amount).unwrap())
    .bind(status)
    .execute(pool)
    .await
    .expect("insert order");
}

async fn insert_attempt(pool: &MySqlPool, order_code: &str, idem_key: &str, state: i8) {
    sqlx::query(
        "INSERT INTO attempts (order_code, idem_key, account_id, amount, state) \
         VALUES (?, ?, 1, 100.00, ?)",
    )
    .bind(order_code)
    .bind(idem_key)
    .bind(state)
    .execute(pool)
    .await
    .expect("insert attempt");
}

// T03_claim_cas (R2): two concurrent CAS claims — exactly one winner; the
// DB records the winner; the loser's affected-rows was 0.
#[tokio::test]
async fn t03_claim_cas() {
    let Some(store) = connect_or_skip().await else {
        return;
    };
    let _fixture = lock_fixture().await;
    let pool = store.pool().clone();
    reset_fixture(&pool).await;
    insert_order(&pool, 9001, "PAY-T03-0001", "100.00", 0).await;

    let (a, b) = tokio::join!(
        store.claim_order(9001, "worker-A"),
        store.claim_order(9001, "worker-B"),
    );
    let a = a.expect("claim A error");
    let b = b.expect("claim B error");
    assert_ne!(a, b, "exactly one claimer must win, got A={a} B={b}");

    let (claimed_by, status): (String, i8) =
        sqlx::query_as("SELECT claimed_by, status FROM orders WHERE id = 9001")
            .fetch_one(&pool)
            .await
            .expect("read order");
    let winner = if a { "worker-A" } else { "worker-B" };
    assert_eq!(claimed_by, winner, "DB must record the winning claimer");
    assert_eq!(status, 1, "order status must be Claimed(1)");
}

// T07_money_out_guard (R7): an order owning an Unknown attempt is untouched
// by release/reject; once the attempt leaves money-out, release works and
// bumps retry_count.
#[tokio::test]
async fn t07_money_out_guard() {
    let Some(store) = connect_or_skip().await else {
        return;
    };
    let _fixture = lock_fixture().await;
    let pool = store.pool().clone();
    reset_fixture(&pool).await;
    insert_order(&pool, 9002, "PAY-T07-0002", "200.00", 1).await;
    sqlx::query("UPDATE orders SET claimed_by='worker-A', accepted_at=? WHERE id=9002")
        .bind(Utc::now())
        .execute(&pool)
        .await
        .unwrap();
    insert_attempt(&pool, "PAY-T07-0002", "idem-t07-1", 3).await; // Unknown = money out

    assert!(
        !store.release_order(9002, true).await.unwrap(),
        "release must be blocked by the MONEY_OUT guard"
    );
    assert!(
        !store.reject_order(9002).await.unwrap(),
        "reject must be blocked by the MONEY_OUT guard"
    );
    let status: i8 =
        sqlx::query_scalar("SELECT status FROM orders WHERE id=9002")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(status, 1, "order must stay Claimed(1)");

    // Attempt resolved as HardFail(2) → guard clears → release works.
    sqlx::query("UPDATE attempts SET state=2 WHERE idem_key='idem-t07-1'")
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        store.release_order(9002, true).await.unwrap(),
        "release must succeed after the guard clears"
    );
    let (retry, status): (i32, i8) =
        sqlx::query_as("SELECT retry_count, status FROM orders WHERE id=9002")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!((status, retry), (0, 1), "after release: status=0 retry=1");
}

// T12_settle_outbox (R11): settle writes status + ledger + outbox in ONE
// transaction; a second settle fails the state check and rolls back.
#[tokio::test]
async fn t12_settle_outbox() {
    let Some(store) = connect_or_skip().await else {
        return;
    };
    let _fixture = lock_fixture().await;
    let pool = store.pool().clone();
    reset_fixture(&pool).await;
    insert_order(&pool, 9003, "PAY-T12-0003", "300.00", 1).await;
    sqlx::query("UPDATE orders SET claimed_by='worker-A', accepted_at=? WHERE id=9003")
        .bind(Utc::now())
        .execute(&pool)
        .await
        .unwrap();

    let payload = br#"{"order":"PAY-T12-0003","event":"settled"}"#.to_vec();
    assert!(
        store.settle(9003, 1, "UTR-T12", &payload).await.unwrap(),
        "first settle must commit"
    );
    let outbox: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM outbox WHERE order_code='PAY-T12-0003'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let ledger: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ledger_entries WHERE order_code='PAY-T12-0003'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!((outbox, ledger), (1, 1), "outbox=1 ledger=1");

    // Second settle on a Settled order: state check fails → rollback.
    assert!(
        !store.settle(9003, 1, "UTR-T12", &payload).await.unwrap(),
        "second settle must fail the state check"
    );
    let outbox: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM outbox WHERE order_code='PAY-T12-0003'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(outbox, 1, "rollback must not leak an outbox row");

    // Settle on a Pending order also fails (only Claimed/Parked may settle).
    insert_order(&pool, 9004, "PAY-T12-0004", "50.00", 0).await;
    assert!(
        !store.settle(9004, 1, "X", &payload).await.unwrap(),
        "settle on Pending order must be rejected"
    );
}

// T13_idempotency (R12): second INSERT with the same idem_key hits the
// unique constraint → DuplicateAttempt → the caller must NOT transfer.
#[tokio::test]
async fn t13_idempotency() {
    let Some(store) = connect_or_skip().await else {
        return;
    };
    let _fixture = lock_fixture().await;
    let pool = store.pool().clone();
    reset_fixture(&pool).await;
    insert_order(&pool, 9005, "PAY-T13-0005", "400.00", 1).await;

    let attempt = Attempt {
        id: 0,
        order_code: "PAY-T13-0005".into(),
        idem_key: "idem-t13-unique".into(),
        account_id: 1,
        amount: Decimal::new(10000, 2), // 100.00
        state: AttemptState::Sent,
        provider_txn_id: String::new(),
        provider_code: 0,
        provider_msg: String::new(),
        created_at: Utc::now(),
        finished_at: None,
    };
    store.insert_attempt(&attempt).await.expect("first insert");
    match store.insert_attempt(&attempt).await {
        Err(StoreError::DuplicateAttempt) => {}
        other => panic!("second insert must return DuplicateAttempt, got {other:?}"),
    }
    let n: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM attempts WHERE idem_key='idem-t13-unique'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(n, 1, "exactly one attempt row");
}

// Exists-check helper built on the public Locks API (cooling() is a plain
// key-existence read) — avoids poking at the private connection.
async fn key_held(locks: &RedisLocks, key: &str) -> bool {
    locks.cooling(key).await.unwrap()
}

// T04_lease_token (R5) against REAL Redis: wrong token cannot release;
// TTL expiry allows re-acquire; the stale token cannot delete the new
// holder's lock.
#[tokio::test]
async fn t04_lease_token() {
    let Some(addr) = redis_addr() else {
        eprintln!("skipping: set REDIS_ADDR");
        return;
    };
    let locks = match RedisLocks::connect(&addr).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("skipping: redis unreachable ({e})");
            return;
        }
    };
    // Unique keys per run: no cross-test interference, no cleanup needed
    // (every lock we take carries a short TTL).
    let run = uuid::Uuid::new_v4().to_string();
    let key = format!("payout:lock:order:{run}");
    let ttl_key = format!("payout:lock:ttl:{run}");

    let tok_a = locks
        .acquire(&key, Duration::from_secs(10))
        .await
        .unwrap()
        .expect("first acquire must succeed");
    assert!(
        locks.acquire(&key, Duration::from_secs(10)).await.unwrap().is_none(),
        "second acquire must fail while the lock is held"
    );

    // Wrong token: release must NOT delete the lock.
    locks.release(&key, "wrong-token").await.unwrap();
    assert!(key_held(&locks, &key).await, "wrong-token release deleted someone else's lock");

    // Correct token: release deletes; key becomes re-acquirable.
    locks.release(&key, &tok_a).await.unwrap();
    assert!(!key_held(&locks, &key).await, "correct-token release did not delete the lock");
    let tok_b = locks
        .acquire(&key, Duration::from_secs(10))
        .await
        .unwrap()
        .expect("re-acquire after release");
    assert_ne!(tok_b, tok_a, "token must be fresh per acquisition");
    locks.release(&key, &tok_b).await.unwrap();

    // TTL expiry: old token cannot delete the new holder's lock.
    let tok_c = locks
        .acquire(&ttl_key, Duration::from_millis(300))
        .await
        .unwrap()
        .expect("ttl acquire");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let tok_d = locks
        .acquire(&ttl_key, Duration::from_secs(10))
        .await
        .unwrap()
        .expect("re-acquire after TTL expiry");
    locks.release(&ttl_key, &tok_c).await.unwrap();
    assert!(
        key_held(&locks, &ttl_key).await,
        "stale token deleted the new holder's lock"
    );
    locks.release(&ttl_key, &tok_d).await.unwrap();
}

// LeaseGuard (comparison point 2): dropping the guard releases the lock —
// "forgot to write the release" cannot exist.
#[tokio::test]
async fn lease_guard_drops_release() {
    let Some(addr) = redis_addr() else {
        eprintln!("skipping: set REDIS_ADDR");
        return;
    };
    let locks = match RedisLocks::connect(&addr).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("skipping: redis unreachable ({e})");
            return;
        }
    };
    let key = format!("payout:lock:guard:{}", uuid::Uuid::new_v4());

    {
        // Bound on purpose: the assertion below proves Drop semantics —
        // leaving the block must release the lock without an explicit call.
        let _guard = LeaseGuard::acquire(&locks, &key, Duration::from_secs(10))
            .await
            .unwrap()
            .expect("guard acquire");
        // While held: nobody else can acquire.
        assert!(locks.acquire(&key, Duration::from_secs(10)).await.unwrap().is_none());
    } // guard drops here → Drop spawns the release
    // Give the spawned release a moment to land.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !key_held(&locks, &key).await,
        "LeaseGuard drop must have released the lock"
    );
}