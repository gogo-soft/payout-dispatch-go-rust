// Package domain holds the language-agnostic business rules of the payout
// dispatcher: types, money math, response classification (R6), failure
// disposition (R7) and circuit-breaker TTL (R9). Pure functions only — this
// package must never touch IO.
package domain

import (
	"strings"
	"time"

	"github.com/shopspring/decimal"
)

// OrderStatus is the lifecycle of a payout order (column orders.status).
type OrderStatus int8

const (
	StatusPending  OrderStatus = 0  // waiting to be dispatched
	StatusClaimed  OrderStatus = 1  // claimed by a dispatcher instance, in progress
	StatusParked   OrderStatus = 2  // outcome unknown, needs manual/reconciliation
	StatusSettled  OrderStatus = 3  // paid and booked
	StatusRejected OrderStatus = -2 // definitively failed or exceeded retry limit
)

// AttemptState is the state of one transfer attempt (column attempts.state).
type AttemptState int8

const (
	AttemptSent     AttemptState = 0 // persisted BEFORE calling the channel (R12)
	AttemptSuccess  AttemptState = 1
	AttemptHardFail AttemptState = 2 // channel says the money definitely did NOT move
	AttemptUnknown  AttemptState = 3 // outcome unknown — money may be out
	AttemptConfirmed AttemptState = 4 // confirmed later by statement/reconciliation
)

// MoneyOut reports whether an attempt state means "the money may already be
// out". Orders owning such an attempt must never be auto-requeued or
// auto-rejected — only settled or parked. This is the single most important
// guard in the system (invariant 2 in the README).
func MoneyOut(s AttemptState) bool {
	switch s {
	case AttemptSent, AttemptSuccess, AttemptUnknown, AttemptConfirmed:
		return true
	default:
		return false
	}
}

// Order is a payout order to be dispatched to a beneficiary account.
type Order struct {
	ID           int64
	Code         string
	Amount       decimal.Decimal
	PayeeAccount string
	PayeeName    string
	BankCode     string
	Status       OrderStatus
	RetryCount   int
	ClaimedBy    string // dispatcher instance id; "" = unclaimed
	AccountID    int64  // executing account; 0 = none
	UTR          string // provider transaction id on success
	AcceptedAt   *time.Time
	CreatedAt    time.Time
}

// Account is a funded payout account (a merchant wallet abstraction).
// Limit fields equal to zero mean "unlimited" (R1).
type Account struct {
	ID            int64
	OwnerID       int64
	Name          string
	AccountNo     string // used for self-transfer detection (R3)
	Balance       decimal.Decimal
	PerOrderLimit decimal.Decimal
	DailyLimit    decimal.Decimal
	DailyPaid     decimal.Decimal
	RangeMin      decimal.Decimal
	RangeMax      decimal.Decimal
	Enabled       bool
	Online        bool
	PayoutEnabled bool
}

// MaxSpendable is the cap for one single order: the minimum of balance,
// per-order limit, daily remaining and range upper bound. Zero-valued limits
// mean "no constraint". A non-positive result is normalized to zero.
func (a Account) MaxSpendable() decimal.Decimal {
	cap := a.Balance
	zero := decimal.Zero
	if a.PerOrderLimit.GreaterThan(zero) && a.PerOrderLimit.LessThan(cap) {
		cap = a.PerOrderLimit
	}
	if a.DailyLimit.GreaterThan(zero) {
		remaining := a.DailyLimit.Sub(a.DailyPaid)
		if remaining.LessThan(cap) {
			cap = remaining
		}
	}
	if a.RangeMax.GreaterThan(zero) && a.RangeMax.LessThan(cap) {
		cap = a.RangeMax
	}
	if cap.LessThan(zero) {
		return zero
	}
	return cap
}

// Eligible reports whether the account may take part in pairing at all.
func (a Account) Eligible() bool {
	return a.Enabled && a.Online && a.PayoutEnabled && a.MaxSpendable().IsPositive()
}

// LimitReason returns why this account cannot pay `amount`, or "" if it can.
// Checked in order: payout range, balance, per-order limit, daily limit.
func (a Account) LimitReason(amount decimal.Decimal) string {
	zero := decimal.Zero
	if a.RangeMin.GreaterThan(zero) && amount.LessThan(a.RangeMin) {
		return "below payout range min " + a.RangeMin.String()
	}
	if a.RangeMax.GreaterThan(zero) && amount.GreaterThan(a.RangeMax) {
		return "above payout range max " + a.RangeMax.String()
	}
	if a.Balance.LessThan(amount) {
		return "insufficient balance " + a.Balance.String()
	}
	if a.PerOrderLimit.GreaterThan(zero) && amount.GreaterThan(a.PerOrderLimit) {
		return "above per-order limit " + a.PerOrderLimit.String()
	}
	if a.DailyLimit.GreaterThan(zero) && a.DailyPaid.Add(amount).GreaterThan(a.DailyLimit) {
		return "above daily limit " + a.DailyLimit.String()
	}
	return ""
}

// Attempt is one transfer attempt against the channel (column attempts).
// An order may own several attempts; IdemKey is the unique idempotency fence
// (R12): the row is persisted BEFORE the transfer call, and a duplicate
// INSERT (same IdemKey) must fail so the transfer is never re-initiated.
type Attempt struct {
	ID            int64
	OrderCode     string
	IdemKey       string
	AccountID     int64
	Amount        decimal.Decimal
	State         AttemptState
	ProviderTxnID string
	ProviderCode  int
	ProviderMsg   string
	CreatedAt     time.Time
	FinishedAt    *time.Time
}

// IsSelfTransfer reports that the payee is this very account's own number
// (R3): paying yourself through the payout rail is never allowed.
func IsSelfTransfer(a Account, o Order) bool {
	return a.AccountNo != "" && strings.EqualFold(a.AccountNo, o.PayeeAccount)
}
