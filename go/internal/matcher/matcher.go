// Package matcher implements the greedy pairing algorithm (R1/R3/R4/R8):
// rank accounts by spendable cap, each account picks the LARGEST order that
// fits its cap (ties broken by earliest creation). Pure function — the
// snapshot comes from the caller, no IO here.
package matcher

import (
	"sort"
	"time"

	"github.com/yourname/payout-dispatch-go-rust/go/internal/domain"
)

// Assignment is one account→order assignment decided by pairing. Claiming
// happens later via CAS in the store (R2); pairing itself is read-only.
type Assignment struct {
	AccountID int64
	OrderID   int64
}

// Filters are injected cooldown predicates (R8) plus the circuit breaker
// filter (R9). A nil predicate means "never blocked".
type Filters struct {
	AccountBlocked func(accountID int64) bool   // circuit / used / not-sent keys
	OrderCooling   func(order domain.Order) bool // order-level cooldown
	PairCooling    func(accountID, orderID int64) bool // account×order pairing cooldown
}

// Result carries pairs plus diagnostics so the runner can print WHY nothing
// was dispatched — the single most useful log when payout throughput drops.
type Result struct {
	Pairs       []Assignment
	Unmatched   []domain.Order
	AccountSkip map[int64]string // accountID → why it took no order
}

// Match pairs accounts against orders. One account takes at most one order,
// one order goes to at most one account.
func Match(accounts []domain.Account, orders []domain.Order, f Filters) Result {
	res := Result{AccountSkip: map[int64]string{}}

	// 1. Keep eligible accounts (R1 filter); caps are recomputed where needed.
	type entry struct {
		acc domain.Account
	}
	eligible := make([]entry, 0, len(accounts))
	for _, a := range accounts {
		if !a.Eligible() {
			res.AccountSkip[a.ID] = "not eligible (disabled/offline/no cap)"
			continue
		}
		if f.AccountBlocked != nil && f.AccountBlocked(a.ID) {
			res.AccountSkip[a.ID] = "blocked by circuit/usage/cooldown"
			continue
		}
		eligible = append(eligible, entry{acc: a})
	}

	// 2. Accounts by (cap desc, balance desc).
	sort.SliceStable(eligible, func(i, j int) bool {
		ci, cj := eligible[i].acc.MaxSpendable(), eligible[j].acc.MaxSpendable()
		if !ci.Equal(cj) {
			return ci.GreaterThan(cj)
		}
		return eligible[i].acc.Balance.GreaterThan(eligible[j].acc.Balance)
	})

	// 3. Orders by (amount desc, created_at asc) — the largest-first scan
	//    below makes "first order that fits" equal to "largest order that fits".
	pool := make([]domain.Order, 0, len(orders))
	for _, o := range orders {
		if o.Status == domain.StatusPending && o.Amount.IsPositive() {
			pool = append(pool, o)
		}
	}
	sort.SliceStable(pool, func(i, j int) bool {
		if !pool[i].Amount.Equal(pool[j].Amount) {
			return pool[i].Amount.GreaterThan(pool[j].Amount)
		}
		return orderKey(pool[i]) < orderKey(pool[j])
	})

	// 4. Greedy pass.
	used := map[int64]bool{}
	for _, e := range eligible {
		a := e.acc
		cap := a.MaxSpendable()
		firstReason := ""
		matched := false
		for _, o := range pool {
			if used[o.ID] {
				continue
			}
			if o.Amount.GreaterThan(cap) {
				if firstReason == "" {
					firstReason = "no order fits cap " + cap.String()
				}
				continue // since pool is amount-desc, later orders may still fit
			}
			if domain.IsSelfTransfer(a, o) {
				if firstReason == "" {
					firstReason = "largest fit is self-transfer"
				}
				continue
			}
			if f.OrderCooling != nil && f.OrderCooling(o) {
				if firstReason == "" {
					firstReason = "largest fit cooling (order)"
				}
				continue
			}
			if f.PairCooling != nil && f.PairCooling(a.ID, o.ID) {
				if firstReason == "" {
					firstReason = "largest fit cooling (pair)"
				}
				continue
			}
			if reason := a.LimitReason(o.Amount); reason != "" {
				if firstReason == "" {
					firstReason = reason
				}
				continue
			}
			res.Pairs = append(res.Pairs, Assignment{AccountID: a.ID, OrderID: o.ID})
			used[o.ID] = true
			matched = true
			break
		}
		if !matched && firstReason != "" {
			res.AccountSkip[a.ID] = firstReason
		}
	}

	for _, o := range pool {
		if !used[o.ID] {
			res.Unmatched = append(res.Unmatched, o)
		}
	}
	return res
}

// orderKey: earlier created wins; missing timestamps sort last, then by id.
func orderKey(o domain.Order) string {
	if o.CreatedAt.IsZero() {
		return "9999|" + itoa(o.ID)
	}
	return o.CreatedAt.UTC().Format(time.RFC3339Nano) + "|" + itoa(o.ID)
}

func itoa(v int64) string {
	if v == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for v > 0 {
		i--
		b[i] = byte('0' + v%10)
		v /= 10
	}
	return string(b[i:])
}
