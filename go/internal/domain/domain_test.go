package domain

import (
	"testing"
	"time"

	"github.com/shopspring/decimal"
)

func d(s string) decimal.Decimal { return decimal.RequireFromString(s) }

// ---- T05_classify_table -------------------------------------------------

func TestT05ClassifyTable(t *testing.T) {
	resp := func(code *int, msg, txn string) *Response {
		return &Response{Code: code, Message: msg, TxnID: txn}
	}
	cases := []struct {
		name string
		in   *Response
		want Outcome
	}{
		{"nil response (timeout)", nil, OutcomeUnknown},
		{"nil code", resp(nil, "", ""), OutcomeUnknown},
		{"200 with txn id", resp(Int(CodeSuccess), "ok", "TXN1"), OutcomeSuccess},
		{"200 without txn id is NOT success", resp(Int(CodeSuccess), "ok", ""), OutcomePending},
		{"402 plain is definite failure", resp(Int(CodeRejectable), "declined", ""), OutcomeRetry},
		{"402 with reject mark", resp(Int(CodeRejectable), "account frozen; must-reject", ""), OutcomeReject},
		{"423 busy", resp(Int(CodeBusy), "busy", ""), OutcomeBusy},
		{"501 wallet invalid", resp(Int(CodeWalletInvalid), "no such account", ""), OutcomeWalletInvalid},
		{"403 param error", resp(Int(CodeParamError), "bad request", ""), OutcomeParamError},
		{"429 daily limit", resp(Int(CodeDailyLimit), "daily cap", ""), OutcomeDailyLimit},
		{"500 server error", resp(Int(CodeServerError), "oops", ""), OutcomeServerError},
		{"503 server busy", resp(Int(CodeServerBusy503), "busy", ""), OutcomeServerError},
		{"401 session invalid", resp(Int(CodeSessionInvalid), "token", ""), OutcomeSessionInvalid},
		{"unmapped code", resp(Int(418), "teapot", ""), OutcomeUnknown},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := Classify(c.in); got != c.want {
				t.Fatalf("Classify(%v) = %v, want %v", c.in, got, c.want)
			}
		})
	}
}

// AttemptState mapping: only definite failures are HardFail; everything
// else that may have moved money is Unknown (fenced by the MONEY_OUT guard).
func TestT05bAttemptStates(t *testing.T) {
	cases := map[Outcome]AttemptState{
		OutcomeSuccess:        AttemptSuccess,
		OutcomeReject:         AttemptHardFail, // must be HardFail or the guard blocks the reject path
		OutcomeRetry:          AttemptHardFail,
		OutcomeBusy:           AttemptHardFail,
		OutcomeWalletInvalid:  AttemptHardFail,
		OutcomeDailyLimit:     AttemptHardFail,
		OutcomeNotSent:        AttemptHardFail,
		OutcomePending:        AttemptUnknown,
		OutcomeUnknown:        AttemptUnknown,
		OutcomeServerError:    AttemptUnknown,
		OutcomeSessionInvalid: AttemptUnknown,
		OutcomeParamError:     AttemptUnknown,
	}
	for o, want := range cases {
		if got := AttemptStateFor(o); got != want {
			t.Fatalf("AttemptStateFor(%v) = %v, want %v", o, got, want)
		}
	}
	// MoneyOut set = {Sent, Success, Unknown, Confirmed}; HardFail is NOT money-out.
	if MoneyOut(AttemptHardFail) {
		t.Fatal("HardFail must not be MoneyOut")
	}
	for _, s := range []AttemptState{AttemptSent, AttemptSuccess, AttemptUnknown, AttemptConfirmed} {
		if !MoneyOut(s) {
			t.Fatalf("state %v must be MoneyOut", s)
		}
	}
}

// ---- T06_failure_actions -------------------------------------------------

func TestT06FailureActions(t *testing.T) {
	cases := []struct {
		name       string
		outcome    Outcome
		retryCount int
		want       Decision
	}{
		{"reject keeps retry count", OutcomeReject, 1, Decision{Action: ActionReject, RetryCount: 1}},
		{"retry below cap requeues with pair cooldown", OutcomeRetry, 0, Decision{Action: ActionRequeue, RetryCount: 1, PairCooldown: true}},
		{"retry at cap rejects", OutcomeRetry, 2, Decision{Action: ActionReject, RetryCount: 3}},
		{"wallet_invalid behaves like retry", OutcomeWalletInvalid, 0, Decision{Action: ActionRequeue, RetryCount: 1, PairCooldown: true}},
		{"wallet_invalid at cap rejects", OutcomeWalletInvalid, 2, Decision{Action: ActionReject, RetryCount: 3}},
		{"busy requeues without counting", OutcomeBusy, 1, Decision{Action: ActionRequeue, RetryCount: 1}},
		{"not_sent requeues without counting", OutcomeNotSent, 2, Decision{Action: ActionRequeue, RetryCount: 2}},
		{"daily_limit requeues and trips circuit", OutcomeDailyLimit, 0, Decision{Action: ActionRequeue, RetryCount: 0, Circuit: true}},
		{"unknown parks, never requeues", OutcomeUnknown, 0, Decision{Action: ActionPark, RetryCount: 1}},
		{"pending parks, never requeues", OutcomePending, 1, Decision{Action: ActionPark, RetryCount: 2}},
		{"server_error parks", OutcomeServerError, 0, Decision{Action: ActionPark, RetryCount: 1}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := FailureDecision(c.outcome, c.retryCount)
			if got != c.want {
				t.Fatalf("FailureDecision(%v,%d) = %+v, want %+v", c.outcome, c.retryCount, got, c.want)
			}
		})
	}
}

// ---- T09_circuit_ttl -----------------------------------------------------

func TestT09CircuitTTL(t *testing.T) {
	karachi, err := time.LoadLocation("Asia/Karachi")
	if err != nil {
		t.Skip("tzdata unavailable")
	}
	// Mid-morning: TTL runs to 00:05 next day = 14h05m = 50700s.
	morning := time.Date(2024, 1, 1, 10, 0, 0, 0, karachi)
	if got := CircuitTTL(morning, "Asia/Karachi"); got != 50700*time.Second {
		t.Fatalf("CircuitTTL(10:00) = %v, want 14h05m", got)
	}
	// 23:50 local → only 15m left → floor of 30m applies.
	late := time.Date(2024, 1, 1, 23, 50, 0, 0, karachi)
	if got := CircuitTTL(late, "Asia/Karachi"); got != 30*time.Minute {
		t.Fatalf("CircuitTTL(23:50) = %v, want 30m floor", got)
	}
	// Exactly 00:05 local → 24h - ... actually 00:05 → next 00:05 = 24h.
	atFive := time.Date(2024, 1, 1, 0, 5, 0, 0, karachi)
	if got := CircuitTTL(atFive, "Asia/Karachi"); got != 24*time.Hour {
		t.Fatalf("CircuitTTL(00:05) = %v, want 24h", got)
	}
	// Unloadable timezone → 6h fallback.
	if got := CircuitTTL(morning, "Not/AZone"); got != 6*time.Hour {
		t.Fatalf("CircuitTTL(bad tz) = %v, want 6h fallback", got)
	}
}

// ---- T14_decimal ---------------------------------------------------------

func TestT14Decimal(t *testing.T) {
	sum := d("0.1").Add(d("0.2"))
	if !sum.Equal(d("0.3")) {
		t.Fatalf("0.1+0.2 = %s, want 0.3", sum)
	}
	// Cap math with zero = unlimited semantics.
	a := Account{
		Balance:       d("1000.50"),
		PerOrderLimit: decimal.Zero, // unlimited
		DailyLimit:    d("5000"),
		DailyPaid:     d("4999.99"), // only 0.01 daily left
		RangeMin:      d("100"),
		RangeMax:      decimal.Zero, // unlimited
	}
	if got := a.MaxSpendable(); !got.Equal(d("0.01")) {
		t.Fatalf("MaxSpendable = %s, want 0.01 (daily remaining binds)", got)
	}
	if a.LimitReason(d("0.02")) == "" {
		t.Fatal("0.02 must exceed the 0.01 daily remaining")
	}
	// Negative remaining normalizes to zero, never negative cap.
	b := Account{Balance: d("10"), DailyLimit: d("5"), DailyPaid: d("9")}
	if got := b.MaxSpendable(); !got.Equal(decimal.Zero) {
		t.Fatalf("negative daily remaining must clamp to 0, got %s", got)
	}
}
