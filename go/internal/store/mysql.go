// Package store implements port.Store against a real MySQL 8 (L1 adapter).
// The SQL here carries the production semantics: CAS claim (affected rows),
// FOR UPDATE transactional settlement with outbox in the same transaction,
// MONEY_OUT guard on release/reject, and stale recovery queries.
//
// Deadlock (1213) and lock-wait timeout (1205) are retried with exponential
// backoff, 3 attempts — retrying HERE (not bubbling up) is deliberate: the
// engine must not know MySQL error codes (docs/02-design.md §4 row 5).
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/shopspring/decimal"

	"github.com/yourname/payout-dispatch-go-rust/go/internal/domain"
	"github.com/yourname/payout-dispatch-go-rust/go/internal/port"
)

// ErrDuplicateAttempt aliases the port-level sentinel (R12/R13 test T13):
// the engine checks errors.Is(err, port.ErrDuplicateAttempt) without
// importing this adapter.
var ErrDuplicateAttempt = port.ErrDuplicateAttempt

// MySQLStore is the real adapter. db is a *sql.DB pool.
type MySQLStore struct{ db *sql.DB }

// New opens (or wraps) a MySQL connection. The DSN comes from MYSQL_DSN.
func New(dsn string) (*MySQLStore, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("open mysql: %w", err)
	}
	db.SetMaxOpenConns(16)
	db.SetConnMaxLifetime(30 * time.Minute)
	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("ping mysql: %w", err)
	}
	return &MySQLStore{db: db}, nil
}

// Close releases the pool.
func (s *MySQLStore) Close() error { return s.db.Close() }

// DB exposes the underlying pool for test fixtures and scenario scripts.
// Production code paths must go through the port methods, never this.
func (s *MySQLStore) DB() *sql.DB { return s.db }

// withRetry runs fn, retrying MySQL deadlock / lock-wait errors with
// exponential backoff (100ms, 200ms, 400ms), max 3 attempts.
func withRetry(fn func() error) error {
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		err = fn()
		if err == nil {
			return nil
		}
		var me *mysql.MySQLError
		if !errors.As(err, &me) {
			return err // not a retryable DB error
		}
		if me.Number != 1213 && me.Number != 1205 {
			return err
		}
		time.Sleep(time.Duration(100<<uint(attempt)) * time.Millisecond)
	}
	return err
}

func isDuplicate(err error) bool {
	var me *mysql.MySQLError
	return errors.As(err, &me) && me.Number == 1062
}

// ReadCandidates returns the read-only snapshot (plain SELECT, no locks).
func (s *MySQLStore) ReadCandidates(ctx context.Context) (port.CandidateSnapshot, error) {
	var snap port.CandidateSnapshot
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, owner_id, name, account_no, balance, per_order_limit, daily_limit, daily_paid,
		        range_min, range_max, enabled, online, payout_enabled
		 FROM accounts ORDER BY id`)
	if err != nil {
		return snap, fmt.Errorf("query accounts: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var a domain.Account
		var enabled, online, payoutEnabled sql.NullInt64
		if err := rows.Scan(&a.ID, &a.OwnerID, &a.Name, &a.AccountNo, &a.Balance, &a.PerOrderLimit,
			&a.DailyLimit, &a.DailyPaid, &a.RangeMin, &a.RangeMax, &enabled, &online, &payoutEnabled); err != nil {
			return snap, fmt.Errorf("scan account: %w", err)
		}
		a.Enabled, a.Online, a.PayoutEnabled = enabled.Int64 == 1, online.Int64 == 1, payoutEnabled.Int64 == 1
		snap.Accounts = append(snap.Accounts, a)
	}
	if err := rows.Err(); err != nil {
		return snap, err
	}

	orows, err := s.db.QueryContext(ctx,
		`SELECT id, code, amount, payee_account, payee_name, bank_code, status, retry_count,
		        COALESCE(claimed_by,''), COALESCE(account_id,0), COALESCE(utr,''), accepted_at, created_at
		 FROM orders WHERE status = 0 ORDER BY amount DESC, created_at ASC`)
	if err != nil {
		return snap, fmt.Errorf("query orders: %w", err)
	}
	defer orows.Close()
	for orows.Next() {
		var o domain.Order
		var accepted sql.NullTime
		if err := orows.Scan(&o.ID, &o.Code, &o.Amount, &o.PayeeAccount, &o.PayeeName, &o.BankCode,
			&o.Status, &o.RetryCount, &o.ClaimedBy, &o.AccountID, &o.UTR, &accepted, &o.CreatedAt); err != nil {
			return snap, fmt.Errorf("scan order: %w", err)
		}
		if accepted.Valid {
			o.AcceptedAt = &accepted.Time
		}
		snap.Orders = append(snap.Orders, o)
	}
	return snap, orows.Err()
}

// ClaimOrder is the CAS claim (R2). affected=1 → won; affected=0 → lost.
func (s *MySQLStore) ClaimOrder(ctx context.Context, orderID int64, claimedBy string) (bool, error) {
	var won bool
	err := withRetry(func() error {
		res, err := s.db.ExecContext(ctx,
			`UPDATE orders SET status = 1, claimed_by = ?, accepted_at = UTC_TIMESTAMP()
			 WHERE id = ? AND status = 0 AND claimed_by IS NULL`, claimedBy, orderID)
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		won = n == 1
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("claim order %d: %w", orderID, err)
	}
	return won, nil
}

// InsertAttempt persists the attempt row BEFORE the transfer (R12).
func (s *MySQLStore) InsertAttempt(ctx context.Context, a domain.Attempt) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO attempts (order_code, idem_key, account_id, amount, state, provider_code, provider_msg)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
		a.OrderCode, a.IdemKey, a.AccountID, a.Amount, int(a.State), a.ProviderCode, a.ProviderMsg)
	if isDuplicate(err) {
		return ErrDuplicateAttempt
	}
	if err != nil {
		return fmt.Errorf("insert attempt: %w", err)
	}
	return nil
}

// UpdateAttemptResult records the channel outcome on the attempt row.
func (s *MySQLStore) UpdateAttemptResult(ctx context.Context, idemKey string, state domain.AttemptState,
	providerTxnID string, providerCode int, providerMsg string) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE attempts SET state = ?, provider_txn_id = NULLIF(?, ''), provider_code = NULLIF(?, 0),
		        provider_msg = ?, finished_at = UTC_TIMESTAMP()
		 WHERE idem_key = ?`,
		int(state), providerTxnID, providerCode, providerMsg, idemKey)
	if err != nil {
		return fmt.Errorf("update attempt: %w", err)
	}
	return nil
}

// Settle is the transactional settlement (R11): FOR UPDATE → state check →
// status update + ledger + outbox in ONE transaction → commit. The caller
// notifies only after this returns true.
func (s *MySQLStore) Settle(ctx context.Context, orderID int64, accountID int64, utr string, payload []byte) (bool, error) {
	var settled bool
	err := withRetry(func() error {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback() // no-op after Commit

		var code string
		var amount decimal.Decimal
		var status int
		err = tx.QueryRowContext(ctx,
			`SELECT code, amount, status FROM orders WHERE id = ? FOR UPDATE`, orderID).Scan(&code, &amount, &status)
		if errors.Is(err, sql.ErrNoRows) {
			settled = false
			return nil
		}
		if err != nil {
			return err
		}
		// State check: only Claimed or Parked may settle.
		if domain.OrderStatus(status) != domain.StatusClaimed && domain.OrderStatus(status) != domain.StatusParked {
			settled = false
			return nil // rollback via defer
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE orders SET status = 3, account_id = ?, utr = ? WHERE id = ?`,
			accountID, utr, orderID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO ledger_entries (order_code, account_id, amount, kind) VALUES (?, ?, ?, 'settle')`,
			code, accountID, amount); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO outbox (order_code, payload) VALUES (?, ?)`, code, payload); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		settled = true
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("settle order %d: %w", orderID, err)
	}
	return settled, nil
}

// moneyOutGuard is the LEFT JOIN condition that keeps orders with a money-out
// attempt untouched by release/reject (R7 guardrail). Shared by both paths.
const moneyOutGuard = `AND NOT EXISTS (
	SELECT 1 FROM attempts a WHERE a.order_code = orders.code AND a.state IN (0, 1, 3, 4))`

// ReleaseOrder returns a Claimed order to Pending (R7). The MONEY_OUT guard
// makes the UPDATE affect 0 rows when the order owns a money-out attempt.
func (s *MySQLStore) ReleaseOrder(ctx context.Context, orderID int64, bumpRetry bool) (bool, error) {
	retryClause := "retry_count = retry_count"
	if bumpRetry {
		retryClause = "retry_count = retry_count + 1"
	}
	var released bool
	err := withRetry(func() error {
		res, err := s.db.ExecContext(ctx,
			fmt.Sprintf(`UPDATE orders SET status = 0, claimed_by = NULL, accepted_at = NULL, %s
			 WHERE id = ? AND status = 1 %s`, retryClause, moneyOutGuard), orderID)
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		released = n == 1
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("release order %d: %w", orderID, err)
	}
	return released, nil
}

// RejectOrder marks a Claimed order Rejected(-2) under the same guardrail.
func (s *MySQLStore) RejectOrder(ctx context.Context, orderID int64) (bool, error) {
	var rejected bool
	err := withRetry(func() error {
		res, err := s.db.ExecContext(ctx,
			fmt.Sprintf(`UPDATE orders SET status = -2, claimed_by = NULL, accepted_at = NULL
			 WHERE id = ? AND status = 1 %s`, moneyOutGuard), orderID)
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		rejected = n == 1
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("reject order %d: %w", orderID, err)
	}
	return rejected, nil
}

// ParkOrder moves a Claimed order to Parked with retry+1 (R7: unknown
// outcome). Park is always allowed — parking is the SAFE direction.
func (s *MySQLStore) ParkOrder(ctx context.Context, orderID int64) (bool, error) {
	res, err := s.db.ExecContext(ctx,
		`UPDATE orders SET status = 2, retry_count = retry_count + 1, claimed_by = NULL, accepted_at = NULL
		 WHERE id = ? AND status IN (0, 1)`, orderID)
	if err != nil {
		return false, fmt.Errorf("park order %d: %w", orderID, err)
	}
	n, _ := res.RowsAffected()
	return n == 1, nil
}

const orderColumns = `id, code, amount, payee_account, payee_name, bank_code, status, retry_count,
	COALESCE(claimed_by,''), COALESCE(account_id,0), COALESCE(utr,''), accepted_at, created_at`

func scanOrders(rows *sql.Rows) ([]domain.Order, error) {
	var out []domain.Order
	for rows.Next() {
		var o domain.Order
		var accepted sql.NullTime
		if err := rows.Scan(&o.ID, &o.Code, &o.Amount, &o.PayeeAccount, &o.PayeeName, &o.BankCode,
			&o.Status, &o.RetryCount, &o.ClaimedBy, &o.AccountID, &o.UTR, &accepted, &o.CreatedAt); err != nil {
			return nil, err
		}
		if accepted.Valid {
			o.AcceptedAt = &accepted.Time
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

// RecoverableStale: Claimed, accepted before `before`, NO money-out attempt
// (R10 step 1). The caller must still probe the order lock in Redis.
func (s *MySQLStore) RecoverableStale(ctx context.Context, before time.Time) ([]domain.Order, error) {
	rows, err := s.db.QueryContext(ctx,
		fmt.Sprintf(`SELECT %s FROM orders
		 WHERE status = 1 AND accepted_at IS NOT NULL AND accepted_at < ? %s`, orderColumns,
			`AND NOT EXISTS (SELECT 1 FROM attempts a WHERE a.order_code = orders.code AND a.state IN (0,1,3,4))`),
		before.UTC())
	if err != nil {
		return nil, fmt.Errorf("recoverable stale: %w", err)
	}
	defer rows.Close()
	return scanOrders(rows)
}

// StuckWithAttempt: Claimed, accepted before `before`, DOES own a money-out
// attempt (R10 step 2): settle if the attempt is Success/Confirmed, else park.
func (s *MySQLStore) StuckWithAttempt(ctx context.Context, before time.Time) ([]domain.Order, error) {
	rows, err := s.db.QueryContext(ctx,
		fmt.Sprintf(`SELECT %s FROM orders
		 WHERE status = 1 AND accepted_at IS NOT NULL AND accepted_at < ?
		   AND EXISTS (SELECT 1 FROM attempts a WHERE a.order_code = orders.code AND a.state IN (0,1,3,4))`,
			orderColumns), before.UTC())
	if err != nil {
		return nil, fmt.Errorf("stuck with attempt: %w", err)
	}
	defer rows.Close()
	return scanOrders(rows)
}

// ListUnpublishedOutbox returns outbox rows oldest-first for relay (R11).
func (s *MySQLStore) ListUnpublishedOutbox(ctx context.Context, limit int) ([]port.OutboxRow, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, order_code, payload FROM outbox ORDER BY id ASC LIMIT ?`, limit)
	if err != nil {
		return nil, fmt.Errorf("list outbox: %w", err)
	}
	defer rows.Close()
	var out []port.OutboxRow
	for rows.Next() {
		var r port.OutboxRow
		if err := rows.Scan(&r.ID, &r.OrderCode, &r.Payload); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// DeleteOutbox removes a row after a successful publish.
func (s *MySQLStore) DeleteOutbox(ctx context.Context, id int64) error {
	if _, err := s.db.ExecContext(ctx, `DELETE FROM outbox WHERE id = ?`, id); err != nil {
		return fmt.Errorf("delete outbox %d: %w", id, err)
	}
	return nil
}

// Ensure MySQLStore satisfies the port at compile time.
var _ port.Store = (*MySQLStore)(nil)

// math.MaxInt64 guard is unused; keep imports honest.
var _ = math.MaxInt
