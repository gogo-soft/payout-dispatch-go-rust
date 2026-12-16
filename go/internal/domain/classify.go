package domain

import (
	"strings"
	"time"
)

// Outcome is the classified result of a channel transfer response (R6).
type Outcome string

const (
	OutcomeSuccess        Outcome = "success"         // 200 + txn id: money is out
	OutcomePending        Outcome = "pending"         // 200 without txn id: UNKNOWN, may be out
	OutcomeReject         Outcome = "reject"          // channel explicitly says: reject the order
	OutcomeRetry          Outcome = "retry"           // definite failure, safe to retry
	OutcomeBusy           Outcome = "busy"            // not executed, requeue without counting
	OutcomeWalletInvalid  Outcome = "wallet_invalid"  // account invalid: take offline, requeue
	OutcomeParamError     Outcome = "param_error"     // our request was wrong: park
	OutcomeServerError    Outcome = "server_error"    // 5xx: outcome unknown, park
	OutcomeSessionInvalid Outcome = "session_invalid" // auth broken: park for ops
	OutcomeDailyLimit     Outcome = "daily_limit"     // daily cap hit: requeue + circuit (R9)
	OutcomeNotSent        Outcome = "not_sent"        // never reached the channel
	OutcomeUnknown        Outcome = "unknown"         // no response / timeout / unmapped
)

// Timeout sentinel: a missing response (nil *Response) maps to OutcomeUnknown.
const (
	CodeSuccess        = 200
	CodeRejectable     = 402 // definite failure per channel docs
	CodeBusy           = 423
	CodeSessionInvalid = 401
	CodeParamError     = 403
	CodeServerError    = 500
	CodeServerBusy503  = 503
	CodeDailyLimit     = 429
	CodeWalletInvalid  = 501
)

// RejectMark is the semantic marker a channel attaches when it explicitly
// instructs "reject the order, do NOT retry with another account".
const RejectMark = "must-reject"

// Response is the normalized channel reply. Code == nil models "no response".
type Response struct {
	Code    *int
	Message string
	TxnID   string
}

// Int is a helper for building *Response fixtures.
func Int(v int) *int { return &v }

// Classify maps a channel response to an Outcome (R6).
//
// The subtle rows, learned from production incidents:
//   - 200 WITHOUT a transaction id is NOT success — the money may be out,
//     so it is classified as pending/unknown and can only be parked.
//   - 402 means "definitely failed" per the channel contract, so it is safe
//     to retry or reject. But when the message carries RejectMark, the order
//     must be rejected outright, never retried.
//   - nil (timeout) is the most dangerous case: unknown outcome.
func Classify(resp *Response) Outcome {
	if resp == nil || resp.Code == nil {
		return OutcomeUnknown
	}
	switch *resp.Code {
	case CodeSuccess:
		if resp.TxnID != "" {
			return OutcomeSuccess
		}
		return OutcomePending
	case CodeRejectable:
		if strings.Contains(resp.Message, RejectMark) {
			return OutcomeReject
		}
		return OutcomeRetry
	case CodeBusy:
		return OutcomeBusy
	case CodeWalletInvalid:
		return OutcomeWalletInvalid
	case CodeParamError:
		return OutcomeParamError
	case CodeDailyLimit:
		return OutcomeDailyLimit
	case CodeServerError, CodeServerBusy503:
		return OutcomeServerError
	case CodeSessionInvalid:
		return OutcomeSessionInvalid
	default:
		return OutcomeUnknown
	}
}

// AttemptStateFor maps an Outcome to the attempt row state written back to
// the DB. Definite-failure outcomes become HardFail (2) — money did NOT move,
// so later guards let the order be requeued. Everything that may have moved
// money (pending/unknown/server_error/session_invalid/param_error) becomes
// Unknown (3) and is fenced by the MONEY_OUT guard.
//
// Note: OutcomeReject also maps to HardFail. If it were stored as Unknown,
// the reject path would be blocked by the very MONEY_OUT guard that protects
// us — a real production trap, kept here as an explicit comment.
func AttemptStateFor(o Outcome) AttemptState {
	switch o {
	case OutcomeSuccess:
		return AttemptSuccess
	case OutcomeReject, OutcomeRetry, OutcomeBusy, OutcomeWalletInvalid,
		OutcomeDailyLimit, OutcomeNotSent:
		return AttemptHardFail
	default:
		return AttemptUnknown
	}
}

// Action is what the engine does with the order after a non-success outcome.
type Action string

const (
	ActionRequeue Action = "requeue" // back to Pending, eligible again
	ActionReject  Action = "reject"  // terminal failure, refund the merchant hold
	ActionPark    Action = "park"    // terminal-ish: status Parked, needs reconciliation
)

// Decision is the failure disposition (R7).
type Decision struct {
	Action       Action
	RetryCount   int  // new retry_count to persist
	PairCooldown bool // set account×order pairing cooldown (1200s)
	Circuit      bool // trip the account circuit breaker (R9)
}

// MaxRetry is the retry ceiling after which an order is rejected.
const MaxRetry = 3

// FailureDecision maps an Outcome plus the order's current retry count to a
// Decision. The rule families:
//
//	reject          → reject now (retry count unchanged)
//	retry           → retry+1; >= MaxRetry → reject; else requeue + pair cooldown
//	wallet_invalid  → retry+1; >= MaxRetry → reject; else requeue + pair cooldown
//	not_sent / busy → requeue, retry unchanged (nothing was executed)
//	daily_limit     → requeue unchanged + trip circuit breaker
//	anything else   → park with retry+1; NEVER auto-requeue (money may be out)
func FailureDecision(o Outcome, retryCount int) Decision {
	switch o {
	case OutcomeReject:
		return Decision{Action: ActionReject, RetryCount: retryCount}
	case OutcomeRetry, OutcomeWalletInvalid:
		n := retryCount + 1
		if n >= MaxRetry {
			return Decision{Action: ActionReject, RetryCount: n}
		}
		return Decision{Action: ActionRequeue, RetryCount: n, PairCooldown: true}
	case OutcomeNotSent, OutcomeBusy:
		return Decision{Action: ActionRequeue, RetryCount: retryCount}
	case OutcomeDailyLimit:
		return Decision{Action: ActionRequeue, RetryCount: retryCount, Circuit: true}
	default:
		return Decision{Action: ActionPark, RetryCount: retryCount + 1}
	}
}

// Cooldown and lock TTLs (seconds), centralized so both languages align.
const (
	OrderLockTTL    = 300 * time.Second
	AccountLockTTL  = 180 * time.Second
	PairCooldownTTL = 1200 * time.Second // account×order pairing cooldown
	NotSentTTL      = 300 * time.Second  // account-level NotSent cooldown
	AccountUsedTTL  = 30 * time.Second   // account-level success occupancy
)

// CircuitTTL computes the circuit breaker TTL for R9: until 00:05 next day in
// the business timezone (the provider resets daily counters at local
// midnight), with a 1800s floor and a 6h fallback if the zone is unavailable.
func CircuitTTL(now time.Time, tzName string) time.Duration {
	loc, err := time.LoadLocation(tzName)
	if err != nil {
		return 6 * time.Hour
	}
	local := now.In(loc)
	next := time.Date(local.Year(), local.Month(), local.Day()+1, 0, 5, 0, 0, loc)
	d := next.Sub(now)
	if d < 30*time.Minute {
		return 30 * time.Minute
	}
	return d
}
