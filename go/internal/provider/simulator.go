// Package provider implements a programmable payout-channel simulator (L1
// adapter). Production would swap this for real channel HTTP; the engine and
// domain never change when that happens (docs/02-design.md §2).
//
// The simulator is scripted per order code: each ScriptedResponse is consumed
// in order; when the script is exhausted the default answer is a success with
// an auto-generated transaction id. A scripted entry with IsTimeout returns a
// nil response, which the engine classifies as OutcomeUnknown (R6) — that is
// how the "no answer / timeout" row of the failure matrix is produced.
package provider

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/shopspring/decimal"

	"github.com/yourname/payout-dispatch-go-rust/go/internal/port"
)

// ScriptedResponse is one canned channel answer for an order code.
type ScriptedResponse struct {
	Code      int           // channel status code (200 = accepted)
	TxnID     string        // provider transaction id (empty when Code != 200)
	Message   string        // channel message
	IsTimeout bool          // true → nil response delivered (timeout / no answer)
	Delay     time.Duration // simulated channel latency
}

// CallRecord is one recorded Transfer call (for scenario printing/tests).
type CallRecord struct {
	OrderCode string
	AccountID int64
	Amount    string
	Time      time.Time
}

// Simulator implements port.Provider with scripted, in-process answers.
type Simulator struct {
	mu       sync.Mutex
	scripts  map[string][]ScriptedResponse
	balances map[int64]decimal.Decimal
	calls    []CallRecord
	txnSeq   int
}

// NewSimulator returns an empty simulator: every account has balance 0 and
// every order falls through to the default success answer.
func NewSimulator() *Simulator {
	return &Simulator{
		scripts:  map[string][]ScriptedResponse{},
		balances: map[int64]decimal.Decimal{},
	}
}

// Script queues canned responses for one order code, consumed in order.
func (s *Simulator) Script(orderCode string, resps ...ScriptedResponse) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.scripts[orderCode] = append(s.scripts[orderCode], resps...)
}

// SetBalance sets the balance QueryBalance reports for an account.
func (s *Simulator) SetBalance(accountID int64, bal decimal.Decimal) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.balances[accountID] = bal
}

// Calls returns the recorded transfer calls so far (copy).
func (s *Simulator) Calls() []CallRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]CallRecord, len(s.calls))
	copy(out, s.calls)
	return out
}

// QueryBalance reports the scripted balance; unset accounts report 0.
func (s *Simulator) QueryBalance(_ context.Context, accountID int64) (decimal.Decimal, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b, ok := s.balances[accountID]; ok {
		return b, nil
	}
	return decimal.Zero, nil
}

// QueryLimits reports no daily limit and nothing paid yet (the seed data
// carries limits on the account rows themselves).
func (s *Simulator) QueryLimits(_ context.Context, _ int64) (dailyLimit, dailyPaid decimal.Decimal, err error) {
	return decimal.Zero, decimal.Zero, nil
}

// Transfer consumes the next scripted answer for the order code, or returns
// the default success. A scripted IsTimeout entry returns (nil, nil): the
// engine must treat a nil response as OutcomeUnknown and park the order.
func (s *Simulator) Transfer(ctx context.Context, req port.TransferRequest) (*port.TransferResponse, error) {
	s.mu.Lock()
	var next *ScriptedResponse
	if q, ok := s.scripts[req.OrderCode]; ok && len(q) > 0 {
		next = &q[0]
		s.scripts[req.OrderCode] = q[1:]
	}
	s.calls = append(s.calls, CallRecord{
		OrderCode: req.OrderCode, AccountID: req.AccountID,
		Amount: req.Amount.String(), Time: time.Now(),
	})
	if next == nil {
		s.txnSeq++
		next = &ScriptedResponse{Code: 200, TxnID: fmt.Sprintf("SIM-TXN-%06d", s.txnSeq)}
	}
	delay := next.Delay
	s.mu.Unlock()

	if delay > 0 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}
	}
	if next.IsTimeout {
		return nil, nil
	}
	return &port.TransferResponse{Code: next.Code, TxnID: next.TxnID, Message: next.Message}, nil
}
