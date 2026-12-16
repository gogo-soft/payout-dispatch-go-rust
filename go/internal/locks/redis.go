// Package locks implements port.Locks against a real Redis 7 (L1 adapter).
// Lease locks are SET key token NX EX ttl; release is an atomic Lua
// compare-token-then-delete so a stale holder can never delete someone
// else's lock (R5). Cooldown keys are plain SET-with-TTL (R8).
package locks

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/yourname/payout-dispatch-go-rust/go/internal/port"
)

// releaseScript deletes the key ONLY if the token matches (atomic).
var releaseScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
end
return 0`)

// RedisLocks is the real adapter.
type RedisLocks struct{ rdb *redis.Client }

// New connects to Redis. addr comes from REDIS_ADDR.
func New(addr string) *RedisLocks {
	return &RedisLocks{rdb: redis.NewClient(&redis.Options{Addr: addr})}
}

// Close releases the client.
func (l *RedisLocks) Close() error { return l.rdb.Close() }

// Acquire: SET key token NX EX ttl. Returns the token or ok=false.
func (l *RedisLocks) Acquire(ctx context.Context, key string, ttl time.Duration) (string, bool, error) {
	token := uuid()
	ok, err := l.rdb.SetNX(ctx, key, token, ttl).Result()
	if err != nil {
		return "", false, fmt.Errorf("acquire %s: %w", key, err)
	}
	return token, ok, nil
}

// Release: Lua compare-and-delete. A wrong (or expired-and-recaptured) token
// leaves the new holder's lock untouched.
func (l *RedisLocks) Release(ctx context.Context, key, token string) error {
	if _, err := releaseScript.Run(ctx, l.rdb, []string{key}, token).Result(); err != nil {
		return fmt.Errorf("release %s: %w", key, err)
	}
	return nil
}

// SetCooldown writes a TTL key (R8 cooldown family).
func (l *RedisLocks) SetCooldown(ctx context.Context, key string, ttl time.Duration) error {
	if err := l.rdb.Set(ctx, key, "1", ttl).Err(); err != nil {
		return fmt.Errorf("set cooldown %s: %w", key, err)
	}
	return nil
}

// Cooling reports whether a cooldown key exists.
func (l *RedisLocks) Cooling(ctx context.Context, key string) (bool, error) {
	n, err := l.rdb.Exists(ctx, key).Result()
	if err != nil {
		return false, fmt.Errorf("cooling %s: %w", key, err)
	}
	return n > 0, nil
}

// EmergencyStop reports whether the global stop key exists (R13).
func (l *RedisLocks) EmergencyStop(ctx context.Context) (bool, error) {
	n, err := l.rdb.Exists(ctx, "emergency_stop").Result()
	if err != nil {
		return false, fmt.Errorf("emergency stop: %w", err)
	}
	return n > 0, nil
}

var _ port.Locks = (*RedisLocks)(nil)