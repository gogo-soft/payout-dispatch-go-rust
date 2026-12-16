// Package port defines the four interfaces the engine depends on (L2 in
// docs/03-architecture.md). The engine imports ONLY this package — it never
// knows whether the adapter underneath is real MySQL/Redis or an in-memory
// fake. Swapping adapters touches L1 and the wiring in cmd/, never here.
package port

import (
	"context"
	"errors"
	"time"

	"github.com/shopspring/decimal"

	"github.com/yourname/payout-dispatch-go-rust/go/internal/domain"
)

// ErrDuplicateAttempt is the sentinel for an idem_key unique-constraint hit
// (R12): adapters return it, and the engine reacts by NEVER transferring.
// It lives here (not in the store adapter) so the engine keeps its
// store-agnostic layering.
var ErrDuplicateAttempt = errors.New("duplicate idem_key")

// CandidateSnapshot is the read-only view pairing works on (R2: pairing is
// snapshot-based; the claim is the CAS that makes it safe).
type CandidateSnapshot struct {
	Accounts []domain.Account
	Orders   []domain.Order
}

// OutboxRow is one unpublished merchant notification (R11).
type OutboxRow struct {
	ID        int64
	OrderCode string
	Payload   []byte
}

// Store is orders/accounts/attempts/outbox persistence. Semantics that
// adapters MUST honor (these are the production semantics, not suggestions):
//
//   - ClaimOrder is a CAS: UPDATE ... WHERE status=Pending AND claimed_by IS NULL.
//     Only affected=1 may proceed to execute.
//   - InsertAttempt enforces the idem_key unique constraint; a duplicate insert
//     returns an error and the caller must NOT transfer (R12).
//   - Settle is ONE transaction: SELECT ... FOR UPDATE → state check →
//     status update + ledger entry + outbox insert → COMMIT. The caller may
//     notify only after Settle returns true.
//   - ReleaseOrder / RejectOrder carry the MONEY_OUT guard: an order owning an
//     attempt in {Sent, Success, Unknown, Confirmed} is never touched by them.
type Store interface {
	// ReadCandidates returns the read-only snapshot for pairing.
	ReadCandidates(ctx context.Context) (CandidateSnapshot, error)

	// ClaimOrder performs the CAS claim (R2). Returns true iff this caller won
	// the claim (affected rows = 1).
	ClaimOrder(ctx context.Context, orderID int64, claimedBy string) (bool, error)

	// InsertAttempt persists an attempt row before the transfer (R12).
	// A duplicate IdemKey must surface as an error.
	InsertAttempt(ctx context.Context, a domain.Attempt) error

	// UpdateAttemptResult records the channel outcome on an attempt row.
	UpdateAttemptResult(ctx context.Context, idemKey string, state domain.AttemptState,
		providerTxnID string, providerCode int, providerMsg string) error

	// Settle runs the transactional settlement (R11). Returns true iff the
	// order was settled in this call; false means the state check failed and
	// the transaction was rolled back (e.g. order no longer Claimed/Parked).
	Settle(ctx context.Context, orderID int64, accountID int64, utr string, payload []byte) (bool, error)

	// ReleaseOrder returns a Claimed order to Pending (R7: definite failure).
	// bumpRetry adds one to retry_count. The MONEY_OUT guard applies: orders
	// with a money-out attempt are never released.
	ReleaseOrder(ctx context.Context, orderID int64, bumpRetry bool) (bool, error)

	// RejectOrder marks a Claimed order Rejected(-2) (R7: reject directive or
	// retry limit reached). The MONEY_OUT guard applies.
	RejectOrder(ctx context.Context, orderID int64) (bool, error)

	// ParkOrder moves a Claimed order to Parked with retry+1 (R7: unknown
	// outcome — never auto re-paid).
	ParkOrder(ctx context.Context, orderID int64) (bool, error)

	// RecoverableStale lists orders claimed before `before` that own NO
	// money-out attempt (R10 step 1). Callers must still probe the order lock
	// before releasing — both conditions must hold.
	RecoverableStale(ctx context.Context, before time.Time) ([]domain.Order, error)

	// StuckWithAttempt lists orders claimed before `before` that DO own a
	// money-out attempt (R10 step 2): settle if Success/Confirmed, else park.
	StuckWithAttempt(ctx context.Context, before time.Time) ([]domain.Order, error)

	// ListUnpublishedOutbox returns outbox rows for relay (R11).
	ListUnpublishedOutbox(ctx context.Context, limit int) ([]OutboxRow, error)

	// DeleteOutbox removes a row after a successful publish.
	DeleteOutbox(ctx context.Context, id int64) error
}

// Locks is the lease + cooldown layer (R5/R8/R13). Adapters MUST:
//
//   - Acquire: SET key token NX EX ttl (atomic; returns the token or false).
//   - Release: compare token then delete, atomically (Lua). A wrong token
//     must NEVER delete someone else's lock.
//   - Cooldown keys: SET with TTL; existence check via TTL>0.
type Locks interface {
	Acquire(ctx context.Context, key string, ttl time.Duration) (token string, ok bool, err error)
	Release(ctx context.Context, key, token string) error
	SetCooldown(ctx context.Context, key string, ttl time.Duration) error
	Cooling(ctx context.Context, key string) (bool, error)

	// EmergencyStop reports whether the global stop key exists (R13).
	EmergencyStop(ctx context.Context) (bool, error)
}

// TransferRequest is one channel transfer call.
type TransferRequest struct {
	OrderCode    string
	IdemKey      string
	AccountID    int64
	Amount       decimal.Decimal
	PayeeAccount string
	PayeeName    string
	BankCode     string
}

// TransferResponse is the raw channel answer; domain.Classify maps it to an
// Outcome (R6). A nil response (timeout / no answer) maps to OutcomeUnknown.
type TransferResponse struct {
	Code    int
	TxnID   string
	Message string
}

// Provider is the payout channel. Production swaps the simulator for real
// channel HTTP here — engine and domain stay untouched.
type Provider interface {
	QueryBalance(ctx context.Context, accountID int64) (decimal.Decimal, error)
	QueryLimits(ctx context.Context, accountID int64) (dailyLimit, dailyPaid decimal.Decimal, err error)
	Transfer(ctx context.Context, req TransferRequest) (*TransferResponse, error)
}

// Notifier publishes merchant notifications. Production semantics: publish
// only AFTER the settle transaction committed (R11); a failed publish is
// retried by the outbox relay, so Notifier errors are never fatal.
type Notifier interface {
	Publish(ctx context.Context, orderCode string, payload []byte) error
}
