// T04_lease_token (R5) against REAL Redis: a wrong token cannot release
// someone else's lock; after TTL expiry the key is re-acquirable.
// Skipped when REDIS_ADDR is unset/unreachable.
package locks

import (
	"context"
	"os"
	"testing"
	"time"
)

func testLocks(t *testing.T) *RedisLocks {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		t.Skip("integration test skipped: set REDIS_ADDR (see Makefile)")
	}
	l := New(addr)
	ctx := context.Background()
	if err := l.rdb.Ping(ctx).Err(); err != nil {
		t.Skipf("redis unreachable (set REDIS_ADDR to run): %v", err)
	}
	t.Cleanup(func() {
		l.rdb.FlushDB(ctx) // test instance only (port 16379)
		l.Close()
	})
	return l
}

func TestT04LeaseToken(t *testing.T) {
	l := testLocks(t)
	ctx := context.Background()
	key := "payout:lock:order:9001"

	tokA, ok, err := l.Acquire(ctx, key, 10*time.Second)
	if err != nil || !ok {
		t.Fatalf("first acquire: ok=%v err=%v", ok, err)
	}

	// A second holder cannot acquire while the lock is held.
	_, ok2, err := l.Acquire(ctx, key, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if ok2 {
		t.Fatal("second acquire must fail while the lock is held")
	}

	// Wrong token: release must NOT delete the lock (Lua compare-and-delete).
	if err := l.Release(ctx, key, "wrong-token"); err != nil {
		t.Fatal(err)
	}
	stillHeld := l.rdb.Exists(ctx, key).Val()
	if stillHeld != 1 {
		t.Fatal("wrong-token release deleted someone else's lock")
	}

	// Correct token: release deletes it, and the key becomes re-acquirable.
	if err := l.Release(ctx, key, tokA); err != nil {
		t.Fatal(err)
	}
	if l.rdb.Exists(ctx, key).Val() != 0 {
		t.Fatal("correct-token release did not delete the lock")
	}
	tokB, ok, err := l.Acquire(ctx, key, 10*time.Second)
	if err != nil || !ok {
		t.Fatalf("re-acquire after release: ok=%v err=%v", ok, err)
	}
	if tokB == tokA {
		t.Fatal("token must be fresh per acquisition")
	}

	// TTL expiry: a short-TTL lock is re-acquirable after it expires, and the
	// OLD token still cannot delete the NEW holder's lock.
	ttlKey := "payout:lock:ttl"
	tokC, ok, err := l.Acquire(ctx, ttlKey, 300*time.Millisecond)
	if err != nil || !ok {
		t.Fatalf("ttl acquire: ok=%v err=%v", ok, err)
	}
	time.Sleep(500 * time.Millisecond)
	tokD, ok, err := l.Acquire(ctx, ttlKey, 10*time.Second)
	if err != nil || !ok {
		t.Fatalf("re-acquire after TTL expiry: ok=%v err=%v", ok, err)
	}
	if err := l.Release(ctx, ttlKey, tokC); err != nil {
		t.Fatal(err)
	}
	if l.rdb.Exists(ctx, ttlKey).Val() != 1 {
		t.Fatal("expired holder's stale token deleted the new holder's lock")
	}
	if err := l.Release(ctx, ttlKey, tokD); err != nil {
		t.Fatal(err)
	}
	_ = tokB
}

func TestCooldownAndEmergencyStop(t *testing.T) {
	l := testLocks(t)
	ctx := context.Background()

	cooling, err := l.Cooling(ctx, "payout:cooldown:wallet:1")
	if err != nil {
		t.Fatal(err)
	}
	if cooling {
		t.Fatal("cooldown must be absent initially")
	}
	if err := l.SetCooldown(ctx, "payout:cooldown:wallet:1", 2*time.Second); err != nil {
		t.Fatal(err)
	}
	cooling, _ = l.Cooling(ctx, "payout:cooldown:wallet:1")
	if !cooling {
		t.Fatal("cooldown must be present after SetCooldown")
	}

	stop, err := l.EmergencyStop(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if stop {
		t.Fatal("emergency stop must be absent initially")
	}
	if err := l.rdb.Set(ctx, "emergency_stop", "1", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	stop, _ = l.EmergencyStop(ctx)
	if !stop {
		t.Fatal("emergency stop must be detected")
	}
}