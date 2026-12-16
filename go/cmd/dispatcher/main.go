// Command dispatcher wires the real adapters (MySQL store, Redis locks,
// channel simulator, logging notifier) and runs scenario scripts.
//
// Run from the go/ directory:
//
//	go run ./cmd/dispatcher --scenario 1        # normal dispatch
//	go run ./cmd/dispatcher --scenario 2        # contended claim (two instances)
//	go run ./cmd/dispatcher --scenario all
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/shopspring/decimal"

	"github.com/yourname/payout-dispatch-go-rust/go/internal/engine"
	"github.com/yourname/payout-dispatch-go-rust/go/internal/locks"
	"github.com/yourname/payout-dispatch-go-rust/go/internal/notify"
	"github.com/yourname/payout-dispatch-go-rust/go/internal/provider"
	"github.com/yourname/payout-dispatch-go-rust/go/internal/store"
)

func main() {
	var (
		dsn       = flag.String("mysql-dsn", envOr("MYSQL_DSN", "root@tcp(127.0.0.1:3306)/payout_dispatch?parseTime=true&timeout=5s"), "MySQL DSN")
		redisAddr = flag.String("redis", envOr("REDIS_ADDR", "127.0.0.1:16379"), "Redis address")
		tz        = flag.String("tz", envOr("TZ_NAME", "Asia/Karachi"), "business timezone for circuit TTL")
		scenario  = flag.String("scenario", "1", "scenario script: 1, 2, or all")
		instance  = flag.String("instance", "dispatcher-1", "claimed_by identity")
	)
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	st, err := store.New(*dsn)
	if err != nil {
		log.Fatalf("mysql: %v", err)
	}
	lk := locks.New(*redisAddr)
	sim := provider.NewSimulator()
	nt := notify.NewLogNotifier(os.Stdout)

	// Seed balances mirror db/seed.sql accounts (the simulator is the live
	// channel; the DB rows are the pairing snapshot).
	sim.SetBalance(1, decimal.RequireFromString("50000.00"))
	sim.SetBalance(2, decimal.RequireFromString("20000.00"))
	sim.SetBalance(3, decimal.RequireFromString("8000.00"))

	eng := engine.New(st, lk, sim, nt, *instance, *tz)
	eng.Log = func(format string, args ...any) { fmt.Printf("["+*instance+"] "+format+"\n", args...) }

	switch strings.ToLower(*scenario) {
	case "1":
		runScenario1(ctx, eng, st, *redisAddr)
	case "2":
		runScenario2(ctx, st, lk, sim, nt, *tz, *redisAddr)
	case "all":
		runScenario1(ctx, eng, st, *redisAddr)
		fmt.Println()
		runScenario2(ctx, st, lk, sim, nt, *tz, *redisAddr)
	default:
		log.Fatalf("unknown scenario %q (want 1, 2, or all)", *scenario)
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// resetFixture truncates the tables and reloads db/seed.sql rows. Keep in
// sync with db/seed.sql. Also clears the payout:* Redis namespace so
// cooldowns/locks from previous runs cannot leak into this scenario.
func resetFixture(ctx context.Context, st *store.MySQLStore, redisAddr string) {
	db := st.DB()
	for _, t := range []string{"ledger_entries", "outbox", "attempts", "orders", "accounts"} {
		if _, err := db.ExecContext(ctx, "TRUNCATE TABLE "+t); err != nil {
			log.Fatalf("truncate %s: %v", t, err)
		}
	}
	clearRedisNamespace(ctx, redisAddr)
	seed := []string{
		`INSERT INTO accounts (id, owner_id, name, account_no, balance, per_order_limit, daily_limit, daily_paid, range_min, range_max) VALUES
		  (1, 101, 'wallet-a', 'ACC-1001', 50000.00, 0, 0, 0, 0, 0),
		  (2, 102, 'wallet-b', 'ACC-1002', 20000.00, 15000, 0, 0, 0, 0),
		  (3, 103, 'wallet-c', 'ACC-1003', 8000.00, 0, 10000, 0, 0, 0)`,
		`INSERT INTO orders (id, code, amount, payee_account, payee_name, bank_code, status) VALUES
		  (1, 'PAY-20260101-0001', 12000.00, 'ACC-9001', 'Ann', 'BANK01', 0),
		  (2, 'PAY-20260101-0002', 9500.50, 'ACC-9002', 'Bob', 'BANK02', 0),
		  (3, 'PAY-20260101-0003', 5000.00, 'ACC-9003', 'Cathy', 'BANK01', 0),
		  (4, 'PAY-20260101-0004', 5000.00, 'ACC-1001', 'SelfA', 'BANK01', 0),
		  (5, 'PAY-20260101-0005', 990.25, 'ACC-9005', 'Dan', 'BANK03', 0)`,
	}
	for _, s := range seed {
		if _, err := db.ExecContext(ctx, s); err != nil {
			log.Fatalf("seed: %v", err)
		}
	}
}

func runScenario1(ctx context.Context, eng *engine.Engine, st *store.MySQLStore, redisAddr string) {
	fmt.Println("== Scenario 1: normal dispatch (3 accounts × 5 orders) ==")
	resetFixture(ctx, st, redisAddr)

	rep, err := eng.RunRound(ctx)
	if err != nil {
		log.Fatalf("scenario 1: %v", err)
	}
	fmt.Printf("pairs=%d settled=%d relayed=%d unmatched=%d\n",
		len(rep.Pairs), rep.Settled, rep.Relayed, len(rep.Unmatched))
	dumpOrders(ctx, st)
}

// runScenario2 fabricates the contention case: two dispatcher instances read
// the SAME snapshot and race for the same orders. Exactly one CAS winner per
// order; the loser reports "claim lost".
func runScenario2(ctx context.Context, st *store.MySQLStore, lk *locks.RedisLocks,
	sim *provider.Simulator, nt *notify.LogNotifier, tz string, redisAddr string) {
	fmt.Println("== Scenario 2: contended claim (two dispatchers, one round each) ==")
	resetFixture(ctx, st, redisAddr)

	a := engine.New(st, lk, sim, nt, "dispatcher-A", tz)
	a.Log = func(format string, args ...any) { fmt.Printf("[dispatcher-A] "+format+"\n", args...) }
	b := engine.New(st, lk, sim, nt, "dispatcher-B", tz)
	b.Log = func(format string, args ...any) { fmt.Printf("[dispatcher-B] "+format+"\n", args...) }

	var wg sync.WaitGroup
	var repA, repB engine.RoundReport
	wg.Add(2)
	go func() { defer wg.Done(); repA, _ = a.RunRound(ctx) }()
	go func() { defer wg.Done(); repB, _ = b.RunRound(ctx) }()
	wg.Wait()

	fmt.Printf("A: pairs=%d settled=%d | B: pairs=%d settled=%d\n",
		len(repA.Pairs), repA.Settled, len(repB.Pairs), repB.Settled)
	dumpOrders(ctx, st)
}

func dumpOrders(ctx context.Context, st *store.MySQLStore) {
	rows, err := st.DB().QueryContext(ctx,
		`SELECT id, code, amount, status, COALESCE(claimed_by,''), COALESCE(account_id,0), COALESCE(utr,''), retry_count FROM orders ORDER BY id`)
	if err != nil {
		log.Fatalf("dump orders: %v", err)
	}
	defer rows.Close()
	fmt.Println("orders:")
	fmt.Printf("  %-4s %-20s %10s %-8s %-14s %-5s %-14s %s\n",
		"id", "code", "amount", "status", "claimed_by", "acc", "utr", "retry")
	for rows.Next() {
		var id, status, retry int
		var accID int64
		var code, claimedBy, utr string
		var amount decimal.Decimal
		if err := rows.Scan(&id, &code, &amount, &status, &claimedBy, &accID, &utr, &retry); err != nil {
			log.Fatalf("scan: %v", err)
		}
		fmt.Printf("  %-4d %-20s %10s %-8d %-14s %-5d %-14s %d\n",
			id, code, amount.StringFixed(2), status, orDash(claimedBy), accID, orDash(utr), retry)
	}
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// clearRedisNamespace deletes every payout:* key (SCAN + DEL in batches).
// Scenario-script only: this runs against the local test Redis, never a
// production hot path (memory rule: no KEYS on live Redis).
func clearRedisNamespace(ctx context.Context, addr string) {
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	defer rdb.Close()
	var cursor uint64
	for {
		keys, next, err := rdb.Scan(ctx, cursor, "payout:*", 200).Result()
		if err != nil {
			log.Fatalf("scan redis: %v", err)
		}
		if len(keys) > 0 {
			if err := rdb.Del(ctx, keys...).Err(); err != nil {
				log.Fatalf("del redis keys: %v", err)
			}
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}
}
