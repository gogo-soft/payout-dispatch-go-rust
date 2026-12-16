// Package engine is the dispatch round (L3). It depends ONLY on the port
// interfaces — never on MySQL, Redis, or the simulator — so swapping any
// adapter leaves this file untouched (docs/02-design.md §2).
//
// Round flow (mirrors the production auto_payout run_round, clean-room):
//
//  1. emergency-stop check (R13)          → whole round skipped
//  2. recover_stale / resume_stuck (R10)  → best-effort, logged
//  3. ReadCandidates → matcher.Match      → pure pairing (R1/R3/R4/R8)
//  4. per pair, bounded concurrency:      → processPair below
//  5. relay outbox (R11)                  → publish + delete
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/yourname/payout-dispatch-go-rust/go/internal/domain"
	"github.com/yourname/payout-dispatch-go-rust/go/internal/matcher"
	"github.com/yourname/payout-dispatch-go-rust/go/internal/port"
)

// DefaultConcurrency bounds in-flight transfers: the channel is a shared
// external resource, unbounded concurrency hammers it (README §Design Q&A).
const DefaultConcurrency = 20

// TransferTimeout is shorter than the order-lock TTL (300s), so a hung
// transfer can never outlive its own lock — no renewal watchdog needed here.
const TransferTimeout = 60 * time.Second

// StaleAfter / StuckAfter: recovery thresholds (R10).
const (
	StaleAfter = 120 * time.Second
	StuckAfter = 300 * time.Second
)

// Engine wires the four ports together. Zero value is not usable; use New.
type Engine struct {
	Store       port.Store
	Locks       port.Locks
	Provider    port.Provider
	Notifier    port.Notifier
	InstanceID  string                           // claimed_by value; must be unique per dispatcher
	TzName      string                           // business timezone for circuit TTL (R9)
	Concurrency int                              // <=0 → DefaultConcurrency
	Now         func() time.Time                 // injectable clock (tests); nil → time.Now
	Log         func(format string, args ...any) // nil → silent
}

// New returns a ready Engine with sane defaults filled in.
func New(store port.Store, locks port.Locks, provider port.Provider,
	notifier port.Notifier, instanceID, tzName string) *Engine {
	return &Engine{
		Store: store, Locks: locks, Provider: provider, Notifier: notifier,
		InstanceID: instanceID, TzName: tzName,
		Concurrency: DefaultConcurrency,
		Now:         time.Now,
	}
}

func (e *Engine) logf(format string, args ...any) {
	if e.Log != nil {
		e.Log(format, args...)
	}
}

func (e *Engine) now() time.Time {
	if e.Now != nil {
		return e.Now()
	}
	return time.Now()
}

func (e *Engine) concurrency() int {
	if e.Concurrency > 0 {
		return e.Concurrency
	}
	return DefaultConcurrency
}

// PairResult is the disposition of one paired order.
type PairResult struct {
	OrderID   int64
	OrderCode string
	AccountID int64
	Outcome   string // domain.Outcome, or a pre-transfer skip reason
	Action    string // settle / release / reject / park / skipped
	Detail    string
}

// RoundReport is everything a caller needs to print "what happened and why".
type RoundReport struct {
	Stopped     bool
	Pairs       []matcher.Assignment
	Results     []PairResult
	Unmatched   []domain.Order
	AccountSkip map[int64]string
	Settled     int
	Relayed     int
	Errors      []string
}

// RunRound executes one dispatch round. It returns a report, and an error
// only when the round could not start at all (snapshot read failure);
// per-order failures are recorded in the report, never fatal.
func (e *Engine) RunRound(ctx context.Context) (RoundReport, error) {
	var rep RoundReport

	// 1. Emergency stop (R13): the global kill key halts everything.
	stopped, err := e.Locks.EmergencyStop(ctx)
	if err != nil {
		return rep, fmt.Errorf("emergency stop check: %w", err)
	}
	if stopped {
		rep.Stopped = true
		e.logf("round skipped: emergency stop key exists")
		return rep, nil
	}

	// 2. Recovery (R10): best-effort; a failure here must not block the round.
	e.recoverStale(ctx, e.now())
	e.resumeStuck(ctx, e.now())

	// 3. Snapshot + pure pairing (R1/R2/R3/R4/R8).
	snap, err := e.Store.ReadCandidates(ctx)
	if err != nil {
		return rep, fmt.Errorf("read candidates: %w", err)
	}
	ordersByID := make(map[int64]domain.Order, len(snap.Orders))
	for _, o := range snap.Orders {
		ordersByID[o.ID] = o
	}
	accountsByID := make(map[int64]domain.Account, len(snap.Accounts))
	for _, a := range snap.Accounts {
		accountsByID[a.ID] = a
	}

	res := matcher.Match(snap.Accounts, snap.Orders, matcher.Filters{
		AccountBlocked: e.accountBlocked(ctx),
		PairCooling:    e.pairCooling(ctx),
	})
	rep.Pairs, rep.Unmatched, rep.AccountSkip = res.Pairs, res.Unmatched, res.AccountSkip
	e.logf("pairing: %d pairs, %d unmatched orders, %d accounts skipped",
		len(res.Pairs), len(res.Unmatched), len(res.AccountSkip))
	for id, reason := range res.AccountSkip {
		e.logf("  account %d skipped: %s", id, reason)
	}

	// 4. Process pairs with bounded concurrency (semaphore + WaitGroup).
	sem := make(chan struct{}, e.concurrency())
	var wg sync.WaitGroup
	var mu sync.Mutex
	for _, p := range res.Pairs {
		order, ok := ordersByID[p.OrderID]
		if !ok {
			continue // snapshot changed under us; next round re-pairs
		}
		account, ok := accountsByID[p.AccountID]
		if !ok {
			continue
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(p matcher.Assignment, order domain.Order, account domain.Account) {
			defer wg.Done()
			defer func() { <-sem }()
			r := e.processPair(ctx, order, account)
			mu.Lock()
			rep.Results = append(rep.Results, r)
			if r.Action == "settle" {
				rep.Settled++
			}
			mu.Unlock()
		}(p, order, account)
	}
	wg.Wait()

	// 5. Round tail: relay unpublished notifications (R11).
	relayed, err := e.relayOutbox(ctx)
	if err != nil {
		e.logf("outbox relay error: %v", err)
	}
	rep.Relayed = relayed

	for _, r := range rep.Results {
		e.logf("  order %s acc=%d → outcome=%s action=%s %s",
			r.OrderCode, r.AccountID, r.Outcome, r.Action, r.Detail)
	}
	return rep, nil
}

// processPair is the per-order pipeline. Fixed lock order: order lock →
// account lock, released in reverse (docs/02-design.md §3.3).
func (e *Engine) processPair(ctx context.Context, order domain.Order, account domain.Account) PairResult {
	r := PairResult{OrderID: order.ID, OrderCode: order.Code, AccountID: account.ID}

	// Order lock: only one dispatcher may process an order at a time.
	oTok, ok, err := e.Locks.Acquire(ctx, orderLockKey(order.ID), domain.OrderLockTTL)
	if err != nil {
		r.Outcome, r.Action, r.Detail = "", "error", fmt.Sprintf("order lock: %v", err)
		return r
	}
	if !ok {
		r.Outcome, r.Action, r.Detail = "", "skipped", "order lock held by another dispatcher"
		return r
	}
	defer func() { _ = e.Locks.Release(ctx, orderLockKey(order.ID), oTok) }()

	// CAS claim (R2): the pairing was a snapshot; THIS is the safety point.
	won, err := e.Store.ClaimOrder(ctx, order.ID, e.InstanceID)
	if err != nil {
		r.Action, r.Detail = "error", fmt.Sprintf("claim: %v", err)
		return r
	}
	if !won {
		r.Outcome, r.Action, r.Detail = "", "skipped", "claim lost (another dispatcher won the CAS)"
		return r
	}

	// Account lock (second in the fixed order).
	aTok, ok, err := e.Locks.Acquire(ctx, accountLockKey(account.ID), domain.AccountLockTTL)
	if err != nil {
		r.Action, r.Detail = "error", fmt.Sprintf("account lock: %v", err)
		return r
	}
	if !ok {
		// Account busy: put the order back, no retry bump (nothing executed).
		_, _ = e.Store.ReleaseOrder(ctx, order.ID, false)
		r.Outcome, r.Action, r.Detail = "not_sent", "skipped", "account lock held"
		return r
	}
	defer func() { _ = e.Locks.Release(ctx, accountLockKey(account.ID), aTok) }()

	// Balance re-check against the live channel (production re-reads before
	// paying; the snapshot may be stale).
	bal, err := e.Provider.QueryBalance(ctx, account.ID)
	if err != nil {
		r.Action, r.Detail = "error", fmt.Sprintf("query balance: %v", err)
		return r
	}
	if bal.LessThan(order.Amount) {
		// NotSent: nothing was executed → safe to release, no retry bump.
		_, _ = e.Store.ReleaseOrder(ctx, order.ID, false)
		_ = e.Locks.SetCooldown(ctx, notSentKey(account.ID), domain.NotSentTTL)
		r.Outcome, r.Action, r.Detail = "not_sent", "release",
			fmt.Sprintf("balance %s < amount %s", bal.StringFixed(2), order.Amount.StringFixed(2))
		return r
	}

	// Attempt FIRST, transfer second (R12): if the DB write fails the
	// transfer is never initiated. The idem key binds
	// (order, account, retry generation): a crashed predecessor's row makes
	// this INSERT fail and we NEVER transfer again.
	idem := fmt.Sprintf("%s-%d-%d", order.Code, account.ID, order.RetryCount+1)
	if err := e.Store.InsertAttempt(ctx, domain.Attempt{
		OrderCode: order.Code, IdemKey: idem, AccountID: account.ID,
		Amount: order.Amount, State: domain.AttemptSent, CreatedAt: e.now(),
	}); err != nil {
		if errors.Is(err, port.ErrDuplicateAttempt) {
			// R12 fence: an attempt with this key already exists (money may
			// be out) → park, never re-transfer.
			_, _ = e.Store.ParkOrder(ctx, order.ID)
			r.Outcome, r.Action, r.Detail = "unknown", "park", "duplicate idem_key: transfer NOT initiated"
			return r
		}
		r.Action, r.Detail = "error", fmt.Sprintf("insert attempt: %v", err)
		return r
	}

	// Transfer with a hard timeout (< order-lock TTL).
	tctx, cancel := context.WithTimeout(ctx, TransferTimeout)
	defer cancel()
	resp, err := e.Provider.Transfer(tctx, port.TransferRequest{
		OrderCode: order.Code, IdemKey: idem, AccountID: account.ID,
		Amount: order.Amount, PayeeAccount: order.PayeeAccount,
		PayeeName: order.PayeeName, BankCode: order.BankCode,
	})
	if err != nil {
		resp = nil // channel error ≙ no answer
	}

	// Classify (R6) → attempt state → settle or failure decision (R7).
	var dr *domain.Response
	if resp != nil {
		dr = &domain.Response{Code: domain.Int(resp.Code), Message: resp.Message, TxnID: resp.TxnID}
	}
	outcome := domain.Classify(dr)
	state := domain.AttemptStateFor(outcome)
	r.Outcome = string(outcome)

	utr, code, msg := "", 0, ""
	if resp != nil {
		utr, code, msg = resp.TxnID, resp.Code, resp.Message
	}
	if err := e.Store.UpdateAttemptResult(ctx, idem, state, utr, code, msg); err != nil {
		e.logf("update attempt %s: %v", idem, err) // outcome already decided; keep going
	}

	if outcome == domain.OutcomeSuccess {
		e.settle(ctx, order, account, utr, &r)
		return r
	}

	dec := domain.FailureDecision(outcome, order.RetryCount)
	switch dec.Action {
	case domain.ActionReject:
		if _, err := e.Store.RejectOrder(ctx, order.ID); err != nil {
			r.Action, r.Detail = "error", fmt.Sprintf("reject: %v", err)
			return r
		}
		r.Action = "reject"
	case domain.ActionRequeue:
		bump := dec.RetryCount > order.RetryCount
		if _, err := e.Store.ReleaseOrder(ctx, order.ID, bump); err != nil {
			r.Action, r.Detail = "error", fmt.Sprintf("release: %v", err)
			return r
		}
		r.Action = "release"
		if dec.PairCooldown {
			_ = e.Locks.SetCooldown(ctx, pairCooldownKey(account.ID, order.ID), domain.PairCooldownTTL)
		}
	case domain.ActionPark:
		if _, err := e.Store.ParkOrder(ctx, order.ID); err != nil {
			r.Action, r.Detail = "error", fmt.Sprintf("park: %v", err)
			return r
		}
		r.Action = "park"
	}
	if dec.Circuit {
		// R9: trip the account circuit breaker until the provider's daily
		// reset (00:05 local), floored at 30min.
		ttl := domain.CircuitTTL(e.now(), e.TzName)
		_ = e.Locks.SetCooldown(ctx, circuitKey(account.ID, "daily_limit"), ttl)
		r.Detail = fmt.Sprintf("circuit tripped ttl=%s", ttl)
	}
	return r
}

// settle writes the transactional settlement (R11) and publishes only after
// the commit succeeded; a failed publish is retried by the outbox relay.
func (e *Engine) settle(ctx context.Context, order domain.Order, account domain.Account, utr string, r *PairResult) {
	payload, _ := json.Marshal(map[string]string{
		"order_code": order.Code, "utr": utr, "amount": order.Amount.StringFixed(2),
	})
	settled, err := e.Store.Settle(ctx, order.ID, account.ID, utr, payload)
	if err != nil {
		r.Action, r.Detail = "error", fmt.Sprintf("settle: %v", err)
		return
	}
	if !settled {
		// State check failed (e.g. order no longer Claimed) → park for review.
		_, _ = e.Store.ParkOrder(ctx, order.ID)
		r.Action, r.Detail = "park", "settle state-check failed"
		return
	}
	r.Action = "settle"
	r.Detail = "utr=" + utr
	// Account occupied after a success (R8): short cooldown keeps the next
	// round from piling onto a wallet that just paid.
	_ = e.Locks.SetCooldown(ctx, usedKey(account.ID), domain.AccountUsedTTL)
	// No direct publish here: Settle committed the notification into the
	// outbox in the same transaction; the round-tail relay publishes and
	// deletes it (R11). One publish path, at-least-once, no duplicates.
}

// recoverStale releases orders claimed long ago that own NO money-out
// attempt, but only when the order lock is free (both conditions, R10).
func (e *Engine) recoverStale(ctx context.Context, now time.Time) {
	orders, err := e.Store.RecoverableStale(ctx, now.Add(-StaleAfter))
	if err != nil {
		e.logf("recover_stale: %v", err)
		return
	}
	for _, o := range orders {
		locked, err := e.Locks.Cooling(ctx, orderLockKey(o.ID)) // lock key exists = busy
		if err != nil {
			e.logf("recover_stale lock probe %d: %v", o.ID, err)
			continue
		}
		if locked {
			e.logf("recover_stale: order %d still locked, skipped", o.ID)
			continue
		}
		if _, err := e.Store.ReleaseOrder(ctx, o.ID, false); err == nil {
			e.logf("recover_stale: order %s released back to Pending", o.Code)
		} else {
			e.logf("recover_stale: order %d release: %v", o.ID, err)
		}
	}
}

// resumeStuck settles orders that died AFTER a money-out attempt existed:
// Success (UTR recorded) → settle; anything else → Parked, never re-paid
// automatically (R10 step 2). Full reconciliation is out of scope here.
func (e *Engine) resumeStuck(ctx context.Context, now time.Time) {
	orders, err := e.Store.StuckWithAttempt(ctx, now.Add(-StuckAfter))
	if err != nil {
		e.logf("resume_stuck: %v", err)
		return
	}
	for _, o := range orders {
		if o.UTR != "" {
			payload, _ := json.Marshal(map[string]string{"order_code": o.Code, "utr": o.UTR})
			if ok, err := e.Store.Settle(ctx, o.ID, o.AccountID, o.UTR, payload); err == nil && ok {
				e.logf("resume_stuck: order %s settled from stuck attempt", o.Code)
				continue
			}
		}
		if _, err := e.Store.ParkOrder(ctx, o.ID); err == nil {
			e.logf("resume_stuck: order %s parked (money may be out)", o.Code)
		} else {
			e.logf("resume_stuck: order %d park: %v", o.ID, err)
		}
	}
}

// relayOutbox republishes notifications that were committed but not yet
// published (R11): publish first, delete only on success.
func (e *Engine) relayOutbox(ctx context.Context) (int, error) {
	rows, err := e.Store.ListUnpublishedOutbox(ctx, 100)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, row := range rows {
		if err := e.Notifier.Publish(ctx, row.OrderCode, row.Payload); err != nil {
			e.logf("relay publish %s: %v (will retry next round)", row.OrderCode, err)
			continue
		}
		if err := e.Store.DeleteOutbox(ctx, row.ID); err == nil {
			n++
		} else {
			e.logf("relay delete %d: %v", row.ID, err)
		}
	}
	return n, nil
}

// accountBlocked builds the pairing filter over circuit / used / not-sent
// keys. One Redis EXISTS per account per round — cheap at this scale.
func (e *Engine) accountBlocked(ctx context.Context) func(int64) bool {
	return func(accountID int64) bool {
		for _, key := range []string{usedKey(accountID), notSentKey(accountID), circuitKey(accountID, "daily_limit")} {
			if on, err := e.Locks.Cooling(ctx, key); err == nil && on {
				return true
			}
		}
		return false
	}
}

// pairCooling builds the account×order pairing-cooldown filter (R8).
func (e *Engine) pairCooling(ctx context.Context) func(int64, int64) bool {
	return func(accountID, orderID int64) bool {
		on, err := e.Locks.Cooling(ctx, pairCooldownKey(accountID, orderID))
		return err == nil && on
	}
}

// Key scheme (shared with the Redis integration tests).
func orderLockKey(id int64) string   { return fmt.Sprintf("payout:lock:order:%d", id) }
func accountLockKey(id int64) string { return fmt.Sprintf("payout:lock:account:%d", id) }
func pairCooldownKey(acc, ord int64) string {
	return fmt.Sprintf("payout:cooldown:pair:%d:%d", acc, ord)
}
func circuitKey(acc int64, reason string) string {
	return fmt.Sprintf("payout:circuit:%d:%s", acc, reason)
}
func usedKey(acc int64) string    { return fmt.Sprintf("payout:cooldown:used:%d", acc) }
func notSentKey(acc int64) string { return fmt.Sprintf("payout:cooldown:notsent:%d", acc) }
