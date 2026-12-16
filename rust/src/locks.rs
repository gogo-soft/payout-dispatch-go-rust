//! Redis lease locks + cooldowns (L1) — mirror of `go/internal/locks/redis.go`.
//!
//! Comparison point 2 lives here: Go uses `defer Release(token)` (explicit,
//! but an early return that forgets the defer still leaks); Rust wraps the
//! lease in `LeaseGuard` whose `Drop` releases on scope exit — the type
//! system guarantees it. `Drop` cannot await, so the release is handed to
//! the tokio runtime via `tokio::spawn` (the documented trap).

use async_trait::async_trait;
use redis::AsyncCommands;
use std::time::Duration;

use crate::port::{LockError, Locks};

/// Atomic compare-token-then-delete: a stale holder can never delete
/// someone else's lock (R5). Same Lua semantics as the Go side.
const RELEASE_LUA: &str = r#"
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
end
return 0
"#;

/// Real Redis adapter. (No Debug derive: ConnectionManager is not Debug in
/// redis 0.27; a manual impl keeps the type printable in test logs.)
#[derive(Clone)]
pub struct RedisLocks {
    conn: redis::aio::ConnectionManager,
}

impl std::fmt::Debug for RedisLocks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisLocks").finish_non_exhaustive()
    }
}

impl RedisLocks {
    /// Connect to Redis. `addr` comes from REDIS_ADDR.
    pub async fn connect(addr: &str) -> Result<Self, LockError> {
        let client = redis::Client::open(addr)?;
        let conn = redis::aio::ConnectionManager::new(client).await?;
        Ok(Self { conn })
    }
}

#[async_trait]
impl Locks for RedisLocks {
    /// SET key token NX EX ttl — atomic; returns the token on success.
    async fn acquire(&self, key: &str, ttl: Duration) -> Result<Option<String>, LockError> {
        let token = uuid::Uuid::new_v4().to_string();
        let mut conn = self.conn.clone();
        let ok: bool = redis::cmd("SET")
            .arg(key)
            .arg(&token)
            .arg("NX")
            // PX (milliseconds): sub-second TTLs must survive — EX would
            // truncate 300ms to 0 and Redis rejects it.
            .arg("PX")
            .arg(ttl.as_millis() as u64)
            .query_async(&mut conn)
            .await?;
        Ok(if ok { Some(token) } else { None })
    }

    /// Compare-token-then-delete via Lua; a wrong token leaves the new
    /// holder's lock untouched.
    async fn release(&self, key: &str, token: &str) -> Result<(), LockError> {
        let mut conn = self.conn.clone();
        let _: i64 = redis::Script::new(RELEASE_LUA)
            .key(key)
            .arg(token)
            .invoke_async(&mut conn)
            .await?;
        Ok(())
    }

    /// Write a TTL cooldown key (R8). redis 0.27's `Commands::set` has no
    /// TTL argument, so this goes through the explicit SET ... EX command.
    async fn set_cooldown(&self, key: &str, ttl: Duration) -> Result<(), LockError> {
        let mut conn = self.conn.clone();
        let _: () = redis::cmd("SET")
            .arg(key)
            .arg("1")
            // PX (milliseconds) — see acquire(); EX truncates sub-second TTLs to 0.
            .arg("PX")
            .arg(ttl.as_millis() as u64)
            .query_async(&mut conn)
            .await?;
        Ok(())
    }

    /// Whether a cooldown key exists.
    async fn cooling(&self, key: &str) -> Result<bool, LockError> {
        let mut conn = self.conn.clone();
        let exists: bool = conn.exists(key).await?;
        Ok(exists)
    }

    /// Global emergency-stop key existence (R13).
    async fn emergency_stop(&self) -> Result<bool, LockError> {
        let mut conn = self.conn.clone();
        let exists: bool = conn.exists("emergency_stop").await?;
        Ok(exists)
    }
}

/// RAII lease guard (comparison point 2): dropping it releases the lock —
/// "forgot to write the release" cannot exist. Because `Drop` cannot await,
/// the release is spawned onto the tokio runtime.
#[derive(Debug)]
pub struct LeaseGuard {
    locks: RedisLocks,
    key: String,
    token: String,
    /// Set once released (explicit release path) so Drop is a no-op.
    released: bool,
}

impl LeaseGuard {
    /// Acquire and wrap in a guard. `None` means the lock is held by someone
    /// else — the caller must skip this round (R5).
    pub async fn acquire(
        locks: &RedisLocks,
        key: &str,
        ttl: Duration,
    ) -> Result<Option<LeaseGuard>, LockError> {
        match locks.acquire(key, ttl).await? {
            Some(token) => Ok(Some(LeaseGuard {
                locks: locks.clone(),
                key: key.to_string(),
                token,
                released: false,
            })),
            None => Ok(None),
        }
    }

    /// Explicit early release (e.g. after successful settlement). Idempotent:
    /// calling this then dropping the guard releases exactly once.
    pub async fn release(mut self) -> Result<(), LockError> {
        self.released = true;
        self.locks.release(&self.key, &self.token).await
    }

    /// The ownership token (tests assert wrong-token release behavior).
    pub fn token(&self) -> &str {
        &self.token
    }

    /// The locked key.
    pub fn key(&self) -> &str {
        &self.key
    }
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        let locks = self.locks.clone();
        let key = std::mem::take(&mut self.key);
        let token = std::mem::take(&mut self.token);
        // Drop cannot await — hand the release to the runtime. If no runtime
        // is active (never in our flows; locks are always taken inside tasks),
        // the release is skipped and the TTL reclaims the lock — the safe
        // direction (an expired lock can never block forever).
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let _ = locks.release(&key, &token).await;
            });
        }
    }
}

/// Compile-time proof the adapter satisfies the port.
#[allow(dead_code)]
fn _assert_locks_impl(l: &RedisLocks) -> &dyn Locks {
    l
}