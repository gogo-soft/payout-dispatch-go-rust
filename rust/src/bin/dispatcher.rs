//! Dispatcher entry point (Rust).
//!
//! Wires the real adapters (MySQL store, Redis locks, channel simulator,
//! logging notifier) and runs the same scenario scripts as the Go binary
//! in ../../go/cmd/dispatcher.
//!
//! Run from the rust/ directory (requires MySQL + Redis, see Makefile):
//!
//!     cargo run --bin dispatcher -- --scenario 1
//!     cargo run --bin dispatcher -- --scenario 2
//!     cargo run --bin dispatcher -- --scenario all
//!
//! Flags: --mysql-dsn (or MYSQL_DSN), --redis (or REDIS_ADDR),
//! --tz (or TZ_NAME), --scenario, --instance.

use std::sync::Arc;
use std::time::Duration;

use rust_decimal::Decimal;
use sqlx::Row;

use payout_dispatcher::engine::Engine;
use payout_dispatcher::locks::RedisLocks;
use payout_dispatcher::notify::LogNotifier;
use payout_dispatcher::port::Locks;
use payout_dispatcher::provider::Simulator;
use payout_dispatcher::store::MySqlStore;

struct Cfg {
    mysql_dsn: String,
    redis_addr: String,
    tz: String,
    scenario: String,
    instance: String,
}

fn env_or(key: &str, def: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| def.to_string())
}

fn parse_args() -> Cfg {
    let mut cfg = Cfg {
        mysql_dsn: env_or("MYSQL_DSN", "mysql://root@127.0.0.1:3306/payout_dispatch"),
        redis_addr: env_or("REDIS_ADDR", "redis://127.0.0.1:16379"),
        tz: env_or("TZ_NAME", "Asia/Karachi"),
        scenario: "1".into(),
        instance: "dispatcher-1".into(),
    };
    let argv: Vec<String> = std::env::args().collect();
    let mut i = 1;
    while i < argv.len() {
        let flag = argv[i].as_str();
        let Some(v) = argv.get(i + 1) else {
            eprintln!("flag {flag} needs a value");
            std::process::exit(2);
        };
        match flag {
            "--mysql-dsn" => cfg.mysql_dsn = v.into(),
            "--redis" => cfg.redis_addr = v.into(),
            "--tz" => cfg.tz = v.into(),
            "--scenario" => cfg.scenario = v.to_lowercase(),
            "--instance" => cfg.instance = v.into(),
            other => {
                eprintln!(
                    "unknown flag {other} (want --scenario/--instance/--mysql-dsn/--redis/--tz)"
                );
                std::process::exit(2);
            }
        }
        i += 2;
    }
    cfg
}

#[tokio::main]
async fn main() {
    let cfg = parse_args();

    let store = match MySqlStore::connect(&cfg.mysql_dsn).await {
        Ok(s) => Arc::new(s),
        Err(e) => {
            eprintln!("mysql: {e}");
            std::process::exit(1);
        }
    };
    let locks = match RedisLocks::connect(&cfg.redis_addr).await {
        Ok(l) => Arc::new(l),
        Err(e) => {
            eprintln!("redis: {e}");
            std::process::exit(1);
        }
    };
    let sim = Arc::new(Simulator::new());
    let notifier = Arc::new(LogNotifier::new());

    // Seed balances mirror db/seed.sql accounts (the simulator is the live
    // channel; the DB rows are the pairing snapshot).
    sim.set_balance(1, Decimal::new(5_000_000, 2));
    sim.set_balance(2, Decimal::new(2_000_000, 2));
    sim.set_balance(3, Decimal::new(800_000, 2));

    let locks_dyn: Arc<dyn Locks> = locks.clone();
    match cfg.scenario.as_str() {
        "1" => run_scenario1(&cfg, store.clone(), locks_dyn, sim, notifier).await,
        "2" => run_scenario2(&cfg, store, locks_dyn, sim, notifier).await,
        "all" => {
            run_scenario1(
                &cfg,
                store.clone(),
                locks_dyn.clone(),
                sim.clone(),
                notifier.clone(),
            )
            .await;
            println!();
            run_scenario2(&cfg, store, locks_dyn, sim, notifier).await;
        }
        other => {
            eprintln!("unknown scenario {other:?} (want 1, 2, or all)");
            std::process::exit(2);
        }
    }
}

/// reset_fixture truncates the tables and reloads the db/seed.sql rows.
/// Keep in sync with db/seed.sql. Also clears the payout:* Redis namespace
/// so cooldowns/locks from previous runs cannot leak into this scenario.
async fn reset_fixture(store: &MySqlStore, redis_addr: &str) {
    for t in ["ledger_entries", "outbox", "attempts", "orders", "accounts"] {
        sqlx::query(&format!("TRUNCATE TABLE {t}"))
            .execute(store.pool())
            .await
            .unwrap_or_else(|e| panic!("truncate {t}: {e}"));
    }
    clear_redis_namespace(redis_addr).await;
    let seeds = [
        "INSERT INTO accounts (id, owner_id, name, account_no, balance, per_order_limit, daily_limit, daily_paid, range_min, range_max) VALUES
           (1, 101, 'wallet-a', 'ACC-1001', 50000.00, 0, 0, 0, 0, 0),
           (2, 102, 'wallet-b', 'ACC-1002', 20000.00, 15000, 0, 0, 0, 0),
           (3, 103, 'wallet-c', 'ACC-1003', 8000.00, 0, 10000, 0, 0, 0)",
        "INSERT INTO orders (id, code, amount, payee_account, payee_name, bank_code, status) VALUES
           (1, 'PAY-20260101-0001', 12000.00, 'ACC-9001', 'Ann', 'BANK01', 0),
           (2, 'PAY-20260101-0002', 9500.50, 'ACC-9002', 'Bob', 'BANK02', 0),
           (3, 'PAY-20260101-0003', 5000.00, 'ACC-9003', 'Cathy', 'BANK01', 0),
           (4, 'PAY-20260101-0004', 5000.00, 'ACC-1001', 'SelfA', 'BANK01', 0),
           (5, 'PAY-20260101-0005', 990.25, 'ACC-9005', 'Dan', 'BANK03', 0)",
    ];
    for s in seeds {
        sqlx::query(s)
            .execute(store.pool())
            .await
            .unwrap_or_else(|e| panic!("seed: {e}"));
    }
}

/// Delete every payout:* key (SCAN + DEL in batches). Scenario-script only:
/// this runs against the local test Redis, never a production hot path.
async fn clear_redis_namespace(addr: &str) {
    let Ok(client) = redis::Client::open(addr) else {
        return;
    };
    let Ok(mut conn) = client.get_multiplexed_async_connection().await else {
        return;
    };
    let mut cursor: u64 = 0;
    loop {
        let scanned: Result<(u64, Vec<String>), _> = redis::cmd("SCAN")
            .arg(cursor)
            .arg("MATCH")
            .arg("payout:*")
            .arg("COUNT")
            .arg(200)
            .query_async(&mut conn)
            .await;
        let Ok((next, keys)) = scanned else { break };
        if !keys.is_empty() {
            let _: Result<i64, _> = redis::cmd("DEL").arg(&keys).query_async(&mut conn).await;
        }
        cursor = next;
        if cursor == 0 {
            break;
        }
    }
}

fn engine_for(
    cfg: &Cfg,
    store: Arc<MySqlStore>,
    locks: Arc<dyn Locks>,
    sim: Arc<Simulator>,
    notifier: Arc<LogNotifier>,
    instance: &str,
) -> Engine {
    let label = instance.to_string();
    let mut eng = Engine::new(store, locks, sim, notifier, instance, &cfg.tz, 8);
    eng.log = Some(Arc::new(move |msg: &str| {
        println!("[{label}] {msg}");
    }));
    eng
}

async fn run_scenario1(
    cfg: &Cfg,
    store: Arc<MySqlStore>,
    locks: Arc<dyn Locks>,
    sim: Arc<Simulator>,
    notifier: Arc<LogNotifier>,
) {
    println!("== Scenario 1: normal dispatch (3 accounts × 5 orders) ==");
    reset_fixture(&store, &cfg.redis_addr).await;
    let eng = engine_for(cfg, store.clone(), locks, sim, notifier, &cfg.instance);
    let rep = eng.run_round().await.expect("scenario 1");
    println!(
        "pairs={} settled={} relayed={} unmatched={}",
        rep.pairs.len(),
        rep.settled,
        rep.relayed,
        rep.unmatched.len()
    );
    dump_orders(&store).await;
}

/// run_scenario2 fabricates the contention case: two dispatcher instances
/// read the SAME snapshot and race for the same orders. Exactly one CAS
/// winner per order; the loser reports "claim lost".
async fn run_scenario2(
    cfg: &Cfg,
    store: Arc<MySqlStore>,
    locks: Arc<dyn Locks>,
    sim: Arc<Simulator>,
    notifier: Arc<LogNotifier>,
) {
    println!("== Scenario 2: contended claim (two dispatchers, one round each) ==");
    reset_fixture(&store, &cfg.redis_addr).await;

    let a = Arc::new(engine_for(
        cfg,
        store.clone(),
        locks.clone(),
        sim.clone(),
        notifier.clone(),
        "dispatcher-A",
    ));
    let b = Arc::new(engine_for(
        cfg,
        store.clone(),
        locks.clone(),
        sim.clone(),
        notifier.clone(),
        "dispatcher-B",
    ));
    let (ra, rb) = tokio::time::timeout(Duration::from_secs(120), async {
        let fa = tokio::spawn(async move { a.run_round().await });
        let fb = tokio::spawn(async move { b.run_round().await });
        (fa.await, fb.await)
    })
    .await
    .expect("scenario 2 timed out");
    let ra = ra.expect("A join").expect("A round");
    let rb = rb.expect("B join").expect("B round");

    println!(
        "A: pairs={} settled={} | B: pairs={} settled={}",
        ra.pairs.len(),
        ra.settled,
        rb.pairs.len(),
        rb.settled
    );
    dump_orders(&store).await;
}

async fn dump_orders(store: &MySqlStore) {
    let rows = sqlx::query(
        "SELECT id, code, amount, status, COALESCE(claimed_by,'') AS claimed_by, \
         COALESCE(account_id,0) AS account_id, COALESCE(utr,'') AS utr, retry_count \
         FROM orders ORDER BY id",
    )
    .fetch_all(store.pool())
    .await
    .expect("dump orders");
    println!("orders:");
    println!(
        "  {:<4} {:<20} {:>10} {:<8} {:<14} {:<5} {:<14} {}",
        "id", "code", "amount", "status", "claimed_by", "acc", "utr", "retry"
    );
    for r in rows {
        let id: i64 = r.get("id");
        let code: String = r.get("code");
        let amount: Decimal = r.get("amount");
        let status: i8 = r.get("status");
        let claimed: String = r.get("claimed_by");
        let acc: i64 = r.get("account_id");
        let utr: String = r.get("utr");
        let retry: i32 = r.get("retry_count");
        println!(
            "  {:<4} {:<20} {:>10} {:<8} {:<14} {:<5} {:<14} {}",
            id,
            code,
            amount.round_dp(2),
            status,
            or_dash(&claimed),
            acc,
            or_dash(&utr),
            retry
        );
    }
}

fn or_dash(s: &str) -> String {
    if s.is_empty() {
        "-".into()
    } else {
        s.to_string()
    }
}
