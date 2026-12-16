package matcher

import (
	"testing"
	"time"

	"github.com/shopspring/decimal"

	"github.com/yourname/payout-dispatch-go-rust/go/internal/domain"
)

func d(s string) decimal.Decimal { return decimal.RequireFromString(s) }

func account(id int64, accNo string, balance, perOrder, dailyLimit, dailyPaid, rMin, rMax string) domain.Account {
	return domain.Account{
		ID:            id,
		Name:          accNo,
		AccountNo:     accNo,
		Balance:       d(balance),
		PerOrderLimit: d(perOrder),
		DailyLimit:    d(dailyLimit),
		DailyPaid:     d(dailyPaid),
		RangeMin:      d(rMin),
		RangeMax:      d(rMax),
		Enabled:       true,
		Online:        true,
		PayoutEnabled: true,
	}
}

func order(id int64, amount string, created time.Time) domain.Order {
	return domain.Order{
		ID:           id,
		Code:         code(id),
		Amount:       d(amount),
		PayeeAccount: "payee-" + code(id),
		Status:       domain.StatusPending,
		CreatedAt:    created,
	}
}

func code(id int64) string {
	if id == 0 {
		return "O0"
	}
	return "O" + string(rune('0'+id))
}

var t0 = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

// ---- T01_match_greedy ----------------------------------------------------

func TestT01GreedyPairing(t *testing.T) {
	accounts := []domain.Account{
		account(1, "A1", "5000", "0", "0", "0", "0", "0"),    // cap 5000 (limits unlimited)
		account(2, "A2", "100", "0", "0", "0", "0", "0"),     // cap 100
		account(3, "A3", "99999", "0", "0", "0", "100", "0"), // biggest cap, range min 100
		account(4, "A4", "5", "0", "0", "0", "0", "0"),       // cap 5 → nothing fits
	}
	orders := []domain.Order{
		order(1, "3000", t0),
		order(2, "500", t0.Add(time.Minute)),
		order(3, "80", t0.Add(2*time.Minute)),
		order(4, "30", t0.Add(3*time.Minute)),
	}
	res := Match(accounts, orders, Filters{})
	// Accounts sorted by cap desc: A3 takes 3000, A1 takes 500, A2 takes 80.
	// A4 (cap 5) finds no fitting order → recorded in AccountSkip.
	want := map[int64]int64{3: 1, 1: 2, 2: 3}
	got := map[int64]int64{}
	for _, p := range res.Pairs {
		got[p.AccountID] = p.OrderID
	}
	if len(got) != len(want) {
		t.Fatalf("pairs = %v, want %v (unmatched=%d)", got, want, len(res.Unmatched))
	}
	for id, oid := range want {
		if got[id] != oid {
			t.Fatalf("account %d paired order %d, want %d", id, got[id], oid)
		}
	}
	if len(res.Unmatched) != 1 || res.Unmatched[0].ID != 4 {
		t.Fatalf("unmatched = %v, want order 4 only", res.Unmatched)
	}
	if reason, ok := res.AccountSkip[4]; !ok || reason == "" {
		t.Fatalf("account 4 must appear in AccountSkip with a reason, got %v", res.AccountSkip)
	}
}

func TestT01TiesBrokenByEarliestCreated(t *testing.T) {
	accounts := []domain.Account{account(1, "A1", "300", "0", "0", "0", "0", "0")}
	early := order(1, "300", t0)
	later := order(2, "300", t0.Add(time.Hour))
	// Feed the later one first: amount desc + created asc must still pick order 1.
	res := Match(accounts, []domain.Order{later, early}, Filters{})
	if len(res.Pairs) != 1 || res.Pairs[0].OrderID != 1 {
		t.Fatalf("tie-break failed: %+v", res.Pairs)
	}
}

func TestT01ZeroMeansUnlimited(t *testing.T) {
	a := domain.Account{Balance: d("1000"), Enabled: true, Online: true, PayoutEnabled: true}
	if !a.Eligible() {
		t.Fatal("zero limits mean unlimited → must be eligible")
	}
	if got := a.MaxSpendable(); !got.Equal(d("1000")) {
		t.Fatalf("cap = %s, want 1000", got)
	}
}

// ---- T02_match_self_transfer ---------------------------------------------

func TestT02SelfTransferNeverPaired(t *testing.T) {
	own := account(1, "SELF-99", "5000", "0", "0", "0", "0", "0")
	o := order(1, "3000", t0)
	o.PayeeAccount = "self-99" // case-insensitive match
	other := order(2, "100", t0.Add(time.Minute))
	other.PayeeAccount = "someone-else"

	res := Match([]domain.Account{own}, []domain.Order{o, other}, Filters{})
	for _, p := range res.Pairs {
		if p.OrderID == 1 {
			t.Fatal("self-transfer order 1 must never be paired")
		}
	}
	if len(res.Pairs) != 1 || res.Pairs[0].OrderID != 2 {
		t.Fatalf("account should fall through to the next fitting order: %+v", res.Pairs)
	}
}

// Filter injection: blocked accounts and cooling orders are skipped with
// diagnostics, exactly like the production cooldown keys.
func TestMatchHonorsFilters(t *testing.T) {
	accounts := []domain.Account{
		account(1, "A1", "5000", "0", "0", "0", "0", "0"),
		account(2, "A2", "5000", "0", "0", "0", "0", "0"),
	}
	orders := []domain.Order{order(1, "100", t0)}
	blocked := map[int64]bool{1: true}
	res := Match(accounts, orders, Filters{
		AccountBlocked: func(id int64) bool { return blocked[id] },
		PairCooling:    func(accID, ordID int64) bool { return accID == 2 && ordID == 1 },
	})
	if len(res.Pairs) != 0 {
		t.Fatalf("account 1 blocked, order 1 pair-cooling for account 2 → no pairs, got %+v", res.Pairs)
	}
	if _, ok := res.AccountSkip[1]; !ok {
		t.Fatal("blocked account must appear in AccountSkip")
	}
}
