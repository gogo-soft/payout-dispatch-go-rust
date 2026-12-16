// M2 integration tests against REAL MySQL (T03/T07/T12/T13) and REAL Redis
// (T04 lives in internal/locks). Skipped automatically when MYSQL_DSN is
// unset or unreachable, so `go test ./...` stays green without infra.
//
// Run: MYSQL_DSN='root:***@tcp(127.0.0.1:3306)/payout_dispatch?parseTime=true' go test ./internal/store/
package store

import (
	"context"
	"os"
	"testing"

	"github.com/shopspring/decimal"

	"github.com/yourname/payout-dispatch-go-rust/go/internal/domain"
)

// testDSN reads MYSQL_DSN; skips the test when unset so `go test ./...`
// stays green without infrastructure.
func testDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("MYSQL_DSN")
	if dsn == "" {
		t.Skip("integration test skipped: set MYSQL_DSN (see Makefile)")
	}
	return dsn
}

// domainMoney parses a decimal literal for test fixtures.
func domainMoney(s string) decimal.Decimal {
	d, err := decimal.NewFromString(s)
	if err != nil {
		panic("bad decimal literal in test: " + s)
	}
	return d
}

// domainAttempt builds an Attempt in Sent state for idempotency tests.
func domainAttempt(orderCode, idemKey string, accountID int64) domain.Attempt {
	return domain.Attempt{
		OrderCode: orderCode,
		IdemKey:   idemKey,
		AccountID: accountID,
		Amount:    domainMoney("100.00"),
		State:     domain.AttemptSent,
	}
}

// testStore connects using MYSQL_DSN; skips the test when absent/unreachable.
func testStore(t *testing.T) *MySQLStore {
	t.Helper()
	dsn := testDSN(t)
	s, err := New(dsn)
	if err != nil {
		t.Skipf("mysql unreachable (set MYSQL_DSN to run): %v", err)
	}
	t.Cleanup(func() { s.Close() })
	resetFixture(t, s)
	return s
}

// resetFixture truncates all tables and inserts two known accounts so every
// test starts from an identical state (idempotent reruns).
func resetFixture(t *testing.T, s *MySQLStore) {
	t.Helper()
	ctx := context.Background()
	for _, q := range []string{
		"TRUNCATE TABLE attempts",
		"TRUNCATE TABLE outbox",
		"TRUNCATE TABLE ledger_entries",
		"TRUNCATE TABLE orders",
		"TRUNCATE TABLE accounts",
	} {
		if _, err := s.db.ExecContext(ctx, q); err != nil {
			t.Fatalf("reset fixture (%s): %v", q, err)
		}
	}
	if _, err := s.db.ExecContext(ctx,
		`INSERT INTO accounts (id, owner_id, name, account_no, balance, per_order_limit, daily_limit, daily_paid, range_min, range_max) VALUES
		 (1, 101, 'wallet-a', 'ACC-1001', 50000.00, 0, 0, 0, 0, 0),
		 (2, 102, 'wallet-b', 'ACC-1002', 20000.00, 15000, 0, 0, 0, 0)`); err != nil {
		t.Fatalf("seed accounts: %v", err)
	}
}

func insertOrder(t *testing.T, s *MySQLStore, id int64, code, amount string, status int) {
	t.Helper()
	_, err := s.db.ExecContext(context.Background(),
		`INSERT INTO orders (id, code, amount, payee_account, payee_name, bank_code, status)
		 VALUES (?, ?, ?, 'ACC-9001', 'Ann', 'BANK01', ?)`, id, code, amount, status)
	if err != nil {
		t.Fatalf("insert order %d: %v", id, err)
	}
}

func insertAttempt(t *testing.T, s *MySQLStore, orderCode, idemKey string, state int) {
	t.Helper()
	_, err := s.db.ExecContext(context.Background(),
		`INSERT INTO attempts (order_code, idem_key, account_id, amount, state)
		 VALUES (?, ?, 1, 100.00, ?)`, orderCode, idemKey, state)
	if err != nil {
		t.Fatalf("insert attempt: %v", err)
	}
}

// T03_claim_cas (R2): two concurrent CAS claims on the same order — exactly
// one affected-rows hit; the loser must never proceed to transfer.
func TestT03ClaimCAS(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	insertOrder(t, s, 9001, "PAY-T03-0001", "100.00", 0)

	wins := make(chan string, 2)
	runClaim := func(name string) {
		ok, err := s.ClaimOrder(ctx, 9001, name)
		if err != nil {
			t.Error(err)
		}
		if ok {
			wins <- name
		} else {
			wins <- "loser:" + name
		}
	}
	go runClaim("worker-A")
	go runClaim("worker-B")

	got := map[string]bool{}
	for i := 0; i < 2; i++ {
		got[<-wins] = true
	}
	// Exactly one winner; the loser is reported as "loser:<name>".
	winners := 0
	for k := range got {
		if len(k) < 6 || k[:6] != "loser:" {
			winners++
		}
	}
	if winners != 1 {
		t.Fatalf("exactly one claimer must win, got %v", got)
	}
	var winner, status string
	if err := s.db.QueryRowContext(ctx, `SELECT claimed_by, status FROM orders WHERE id = 9001`).Scan(&winner, &status); err != nil {
		t.Fatal(err)
	}
	if winner != winnerOf(got) {
		t.Fatalf("db claimed_by %q != reported winner %v", winner, got)
	}
	if status != "1" {
		t.Fatalf("order status must be Claimed(1), got %s", status)
	}
}

// winnerOf extracts the single winner key from the report map (losers are
// reported as "loser:<name>" and must be filtered out).
func winnerOf(got map[string]bool) string {
	for k := range got {
		if len(k) >= 6 && k[:6] == "loser:" {
			continue
		}
		return k
	}
	return ""
}

// T07_money_out_guard (R7): an order owning an Unknown(money-out) attempt is
// untouched by release/reject SQL; after the attempt leaves money-out, the
// release succeeds and bumps retry_count.
func TestT07MoneyOutGuard(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	insertOrder(t, s, 9002, "PAY-T07-0002", "200.00", 1) // Claimed
	s.db.ExecContext(ctx, `UPDATE orders SET claimed_by='worker-A', accepted_at=UTC_TIMESTAMP() WHERE id=9002`)
	insertAttempt(t, s, "PAY-T07-0002", "idem-t07-1", 3) // Unknown = money out

	released, err := s.ReleaseOrder(ctx, 9002, true)
	if err != nil {
		t.Fatal(err)
	}
	if released {
		t.Fatal("release must be blocked by the MONEY_OUT guard")
	}
	rejected, err := s.RejectOrder(ctx, 9002)
	if err != nil {
		t.Fatal(err)
	}
	if rejected {
		t.Fatal("reject must be blocked by the MONEY_OUT guard")
	}
	var status int
	s.db.QueryRowContext(ctx, `SELECT status FROM orders WHERE id=9002`).Scan(&status)
	if status != 1 {
		t.Fatalf("order must stay Claimed(1), got %d", status)
	}

	// Attempt resolved as HardFail(2) → no longer money out → release works.
	s.db.ExecContext(ctx, `UPDATE attempts SET state=2 WHERE idem_key='idem-t07-1'`)
	released, err = s.ReleaseOrder(ctx, 9002, true)
	if err != nil || !released {
		t.Fatalf("release after guard clears: released=%v err=%v", released, err)
	}
	var retry, st2 int
	s.db.QueryRowContext(ctx, `SELECT retry_count, status FROM orders WHERE id=9002`).Scan(&retry, &st2)
	if st2 != 0 || retry != 1 {
		t.Fatalf("after release: status=%d retry=%d, want 0/1", st2, retry)
	}
}

// T12_settle_outbox (R11): settlement writes order status + ledger + outbox in
// ONE transaction; a second settle fails the state check and rolls back
// (outbox must not gain a duplicate row).
func TestT12SettleOutbox(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	insertOrder(t, s, 9003, "PAY-T12-0003", "300.00", 1)
	s.db.ExecContext(ctx, `UPDATE orders SET claimed_by='worker-A', accepted_at=UTC_TIMESTAMP() WHERE id=9003`)

	payload := []byte(`{"order":"PAY-T12-0003","event":"settled"}`)
	settled, err := s.Settle(ctx, 9003, 1, "UTR-T12", payload)
	if err != nil || !settled {
		t.Fatalf("first settle: settled=%v err=%v", settled, err)
	}
	var outbox, ledger int
	s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox WHERE order_code='PAY-T12-0003'`).Scan(&outbox)
	s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM ledger_entries WHERE order_code='PAY-T12-0003'`).Scan(&ledger)
	if outbox != 1 || ledger != 1 {
		t.Fatalf("outbox=%d ledger=%d, want 1/1", outbox, ledger)
	}

	// Second settle on a Settled order: state check fails → rollback, no row.
	settled2, err := s.Settle(ctx, 9003, 1, "UTR-T12", payload)
	if err != nil {
		t.Fatal(err)
	}
	if settled2 {
		t.Fatal("second settle must fail the state check")
	}
	s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox WHERE order_code='PAY-T12-0003'`).Scan(&outbox)
	if outbox != 1 {
		t.Fatalf("rollback leaked: outbox=%d, want 1", outbox)
	}

	// Settle on a Pending order also fails the state check (only Claimed/Parked).
	insertOrder(t, s, 9004, "PAY-T12-0004", "50.00", 0)
	if ok, _ := s.Settle(ctx, 9004, 1, "X", payload); ok {
		t.Fatal("settle on Pending order must be rejected")
	}
}

// T13_idempotency (R12): the second INSERT with the same idem_key hits the
// unique constraint → ErrDuplicateAttempt → the caller must NOT transfer.
func TestT13Idempotency(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	insertOrder(t, s, 9005, "PAY-T13-0005", "400.00", 1)

	a := domainAttempt("PAY-T13-0005", "idem-t13-unique", 9005)
	if err := s.InsertAttempt(ctx, a); err != nil {
		t.Fatalf("first insert: %v", err)
	}
	err := s.InsertAttempt(ctx, a)
	if err != ErrDuplicateAttempt {
		t.Fatalf("second insert must return ErrDuplicateAttempt, got %v", err)
	}
	var n int
	s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM attempts WHERE idem_key='idem-t13-unique'`).Scan(&n)
	if n != 1 {
		t.Fatalf("attempts=%d, want exactly 1", n)
	}
}