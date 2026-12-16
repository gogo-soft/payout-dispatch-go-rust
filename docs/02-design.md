# Design: payout-dispatch-go-rust (detailed code-design document)

> Companion to `01-rationale.md` (the selection story) and
> `03-architecture.md` (layering diagram).
> This document is the engineering blueprint: business rules R1–R14 and the domain model live in
> the appendices; module breakdown, per-language design, the five comparison points, the test
> matrix and the implementation order follow.
> This document is sanitized and safe to publish with the repo; the line-by-line mapping to the
> original source lives in an internal document kept OUTSIDE the repo (never committed).

## 1. Overall architecture

Isomorphic on both languages: four swappable interfaces + one engine, same shape as production.
**Store is backed by a real MySQL 8 (one shared `db/schema.sql`), Locks by a real Redis 7
(SET NX EX + Lua release); the channel has no real environment, so a programmable simulator stands
in.** Engine code depends only on the interfaces; unit tests swap adapters for in-memory fakes.

```mermaid
flowchart TD
    subgraph Engine[Dispatcher engine main loop]
        A[Emergency-stop check R13] --> B[Lost-order recovery R10]
        B --> C[Read candidates: accounts+orders read-only snapshot]
        C --> D[Greedy pairing R1/R3/R8]
        D --> E[CAS claim R2]
        E --> F[Concurrent execution, one task per order, semaphore=20]
        F --> G[Outbox relay R11]
        G -->|sleep 2s| A
    end
    subgraph PerOrder[Per-order pipeline, holds order lock + account lock R5]
        H[Re-read order/account, verify freshness] --> I[Existing payout attempt? yes -> settle/park only, NEVER re-pay]
        I --> J[Range / self-transfer / pair cooldown / limit-reason checks R3/R4/R8]
        J --> K[query_balance + query_limits live re-check]
        K --> L[Persist attempt SENT, idem_key unique R12]
        L --> M[transfer, 60s timeout]
        M --> N[Response classification R6 -> attempt state]
        N --> O{Outcome}
        O -->|Success| P[Transactional settle + outbox R11]
        O -->|Definite failure| Q[Return to pool / reject R7]
        O -->|Unknown| S[Move to Parked R7]
    end
    F -.-> PerOrder
```

Interface definitions (identical semantics on both sides, real infrastructure underneath):

```
Store        orders/accounts/attempts read-write + CAS claim + transactional settle + recovery queries  -> MySQL
Locks        acquire(key,ttl)->token / release(key,token) / cooldown keys                                -> Redis
Provider     query_balance / query_limits / transfer                                                    -> programmable channel simulator
Notifier     outbox publish (log output; production semantics = publish only after commit)              -> log
```

Environment variables (after compose starts): `MYSQL_DSN` (Go) / `DATABASE_URL` (Rust sqlx),
`REDIS_ADDR`. `make up` starts services and loads schema+seed; `make test` runs all unit +
integration tests.

## 2. Module breakdown and layout (isomorphic on both sides, with line budgets)

### Go (`go/`, module `github.com/<you>/payout-dispatch-go-rust/go`)

| File | Responsibility | Budget |
|---|---|---|
| `internal/domain/types.go` | Order/Account/Attempt, status enums, Decimal alias | ~120 |
| `internal/domain/classify.go` | Response classification R6 + failure disposition R7 (pure functions) | ~120 |
| `internal/matcher/matcher.go` | Greedy pairing R1/R3/R8 (pure; snapshot in, pairs out) | ~150 |
| `internal/engine/engine.go` | Main loop, concurrent dispatch (errgroup+semaphore), per-order pipeline | ~250 |
| `internal/engine/recover.go` | Lost-order recovery R10 | ~80 |
| `internal/store/mysql.go` | MySQL Store: CAS claim (RowsAffected), transactional settle (FOR UPDATE + outbox in same tx + deadlock backoff), recovery/release SQL | ~300 |
| `internal/store/fake.go` | In-memory fake (unit tests only) | ~120 |
| `internal/locks/redis.go` | go-redis: SET NX EX, Lua token release, cooldown keys | ~110 |
| `internal/provider/sim.go` | Programmable simulator: scripts 200/402(with/without reject marker)/423/501/500/timeout by account×amount×sequence | ~140 |
| `internal/notifier/log.go` | Outbox publish printing | ~30 |
| `cmd/dispatcher/main.go` | Wiring + `--scenario` scripts + process printing | ~150 |
| Total | | **~1570 (engine+rules ~700 unchanged; the rest are real adapters and entrypoint)** |

### Rust (`rust/`, crate `payout-dispatcher`)

| File | Responsibility | Budget |
|---|---|---|
| `src/domain.rs` | Types + `enum OrderStatus/AttemptState/Outcome` (exhaustive match) | ~150 |
| `src/classify.rs` | R6/R7 pure functions, `thiserror` error types | ~130 |
| `src/matcher.rs` | Greedy pairing | ~150 |
| `src/engine.rs` | Main loop: `tokio::task::JoinSet` + `Semaphore`, `Drop`-guard locks | ~260 |
| `src/recover.rs` | R10 | ~80 |
| `src/store.rs` | sqlx MySQL: CAS/transactional-settle/recovery SQL on the same schema | ~320 |
| `src/store_fake.rs` | In-memory fake (unit tests only) | ~120 |
| `src/locks.rs` | Real redis locks + `LeaseGuard` (RAII; spawn inside Drop) | ~130 |
| `src/provider.rs` | Channel simulator | ~140 |
| `src/notifier.rs` | Publish printing | ~30 |
| `src/bin/dispatcher.rs` | Wiring + scenario scripts | ~150 |
| Total | | **~1660 (engine+rules ~720 unchanged)** |

Dependencies: Go `shopspring/decimal`, `golang.org/x/sync/errgroup`, `go-sql-driver/mysql`,
`github.com/redis/go-redis/v9`; Rust `tokio`, `rust_decimal`, `thiserror`, `anyhow`, `chrono-tz`,
`sqlx` (mysql), `redis` (tokio-comp). All SQL uses parameterized placeholders — no user input is
ever concatenated into a statement.

## 3. Precise semantic definitions (both sides must match line by line)

### 3.1 Response classification (R6) → attempt state → order action (R7)

| Provider response | Outcome | Attempt state | Order action | retry_count |
|---|---|---|---|---|
| 200 + txn_id | Success | Success(1) | Transactional settle → Settled(3); settle failure → Parked(2) | unchanged |
| 200 without txn_id | Pending | Unknown(3) | Parked | +1 |
| Explicit reject directive | Reject | HardFail(2) | **Reject immediately (-2)** | unchanged |
| Definite failure, retryable | RetryDefinite | HardFail(2) | retry+1; ≥3 → Rejected, else return to Pending | +1 |
| Account busy | Busy | HardFail(2) | Return to Pending | unchanged |
| Account invalid | WalletInvalid | HardFail(2) | retry+1; ≥3 → Rejected, else return + take account offline | +1 |
| No response / timeout | Unknown | Unknown(3) | Parked | +1 |
| Param error / server error / session invalid | ParamError/ServerError/SessionInvalid | Unknown(3) | Parked | +1 |
| Daily-limit error | DailyLimit | HardFail(2) | Return + **account circuit-breaker key** (R9) | unchanged |
| Never sent (insufficient balance / offline / lock conflict / persist failure) | NotSent | HardFail(2) | Return to Pending | unchanged |

**Guardrail (highest priority)**: when an order already has an attempt with
MONEY_OUT={Sent,Success,Unknown,Confirmed}, no failure path may release or reject it — it can only
be settled or parked. Release/reject SQL must LEFT JOIN attempts with this condition.

**Two critical orderings**: ① the attempt(SENT) row is persisted
BEFORE calling the channel — if the DB write fails, the transfer is never initiated;
② Reject is recorded as HardFail, not Unknown — otherwise the rejection would be blocked by your
own MONEY_OUT guardrail (a pitfall stated verbatim in the production comments).

### 3.2 Pairing algorithm (R1, pure function, unit-testable)

```
Input: accounts[] (with live quotas), orders[] (Pending snapshot), cooldown predicate
1. Per account compute cap = max_spendable(balance, per_order_limit if >0, daily_remaining,
   range_max if >0); cap<=0 or offline or circuit-broken or enabled=false -> excluded
2. Sort accounts by (cap desc, balance desc)
3. Sort orders by (amount desc, created_at asc); keep only amount <= max_cap
4. Per account: skip used orders; filter candidates by self-transfer / order cooldown /
   pair cooldown / known limit reasons; take the first order with amount <= cap -> pair;
   mark that order used
5. Output pairs + per-account skip reasons (printed by the dispatcher; explains "why not dispatched")
```

Cooldown re-pairing (R8): for a pair that hits the account×order pair-cooldown after matching,
exclude that order from that account's candidates and re-pair, at most 3 rounds per round-cycle;
if still on cooldown, the account skips the order this round.

### 3.3 Lease locks (R5, real Redis)

```
acquire: SET key token NX EX ttl                       -> token or nil
release: Lua: if GET(key)==token then DEL(key)         -> atomic compare-and-delete; never delete someone else's lock
```

- Go: `defer locks.Release(ctx, key, token)` — explicit, function-scoped.
- Rust: `let _guard = locks.acquire(...).await?;` — `LeaseGuard` implements `Drop` and releases on
  scope exit; **Drop cannot await**, so the release is handed to the runtime via `tokio::spawn`
  (the README explains this trap).
- Fixed lock order: order lock → account lock; released in reverse. Transfer timeout 60s < order
  lock TTL 300s, so no renewal watchdog is needed here (README notes production has one and why it
  can be omitted here).

### 3.4 Transactional settlement + outbox (R11, real MySQL)

```sql
BEGIN;
SELECT ... FROM orders WHERE id=? FOR UPDATE;      -- row lock
-- state check: only Claimed/Parked continue, otherwise ROLLBACK and return false
UPDATE orders SET status=Settled, account_id=?, utr=?, ...;
INSERT INTO ledger_entries ...;                    -- simplified ledger
INSERT INTO outbox (order_id, payload) ...;        -- same transaction as the state change
COMMIT;
-- Notifier publishes only AFTER commit succeeds (a failed publish is relayed by the next round's outbox relay)
```

Deadlock / lock-wait (MySQL 1213/1205): exponential-backoff retry, 3 attempts; the retry logic
exists on both sides and is covered by tests.

### 3.5 Circuit-breaker TTL (R9)

```
ttl = next_local_midnight(tz) + 5min - now
if tz unavailable: ttl = 6h
ttl = max(ttl, 1800s)
```

Go `time.LoadLocation` / Rust `chrono-tz`; both sides verify boundaries with the same test clock
(trigger at 23:59 → TTL≈6min but lifted to the 1800s floor). Written to real Redis as
`SET circuit:{account}:{reason} ... EX ttl`.

### 3.6 Lost-order recovery (R10)

At the start of every round:
1. `recover_stale`: Claimed AND accepted_at < now-120s AND **NOT EXISTS** a MONEY_OUT attempt →
   probe the order lock per order (Redis EXISTS); only if the lock is free, CAS-clear the claim
   back to Pending. Release requires BOTH the SQL condition and the lock probe to pass.
2. `resume_stuck`: Claimed AND accepted_at < now-300s AND **has** a MONEY_OUT attempt →
   Success/Confirmed → settle them; everything else moves to Parked (retry+1).
3. `relay_outbox`: re-publish unpublished notifications (rows written in the same transaction as
   settlement; deleted only after a successful publish).

## 4. The five comparison points (README main course; must be genuinely reflected in code)

| # | Comparison point | Go | Rust | Deep-dive directions |
|---|---|---|---|---|
| 1 | Concurrent dispatch | `errgroup.WithContext` + buffered channel as semaphore; any task error cancels the group | `tokio::task::JoinSet` + `Arc<Semaphore>`; a task panic does not affect others; `join_next` collects results | How to prevent goroutine leaks? Why do Rust tasks require `'static`? Cancellation-semantics differences |
| 2 | Lock release | `defer Release(token)`: always runs on return, but an early return that forgot the defer still leaks | `LeaseGuard: Drop`: the type system guarantees release on scope exit; the "Drop cannot be async" trap and the spawn workaround | defer execution order? What happens if Drop panics? Why is the token check indispensable? |
| 3 | State machine | `switch outcome.Kind` + default fallback; missed branch compiles | `match outcome` exhaustive; a new enum variant makes **every unhandled site a compile error** | Why is exhaustive matching worth money in payments? The real incident mode of `default` swallowing a new status |
| 4 | Money | `decimal.Decimal` + MySQL DECIMAL(12,2) columns | `rust_decimal::Decimal` (Copy) + same columns | Why ban float? The 0.1+0.2 demo; DECIMAL↔language-Decimal conversion boundaries and rounding policy |
| 5 | Error handling | `if err != nil` explicit propagation + `fmt.Errorf("%w")` wrapping (incl. SQL/Redis errors) | `Result<T, E>` + `?` propagation + `thiserror` domain errors (DB/Redis/Provider layers) | How does error class drive R7? Why retry a DB deadlock here instead of bubbling it up? |

## 5. Scenario scripts (`--scenario` flag; both languages run the same script)

1. **Normal dispatch**: 3 accounts × 5 orders; shows pairing order, CAS claim, 200-success
   settlement, outbox notification.
2. **Contended claim**: two dispatchers (different claimed_by) on the same DB race for the same
   order in one round; one gets affected=1, the other 0.
3. **Failure matrix**: the simulator returns, in order: explicit reject / definite-failure×3 /
   busy / invalid account / timeout — showing the reject / return / circuit-break / Parked paths
   and retry_count changes.
4. **Unknown-outcome guardrail**: after a timed-out order is parked, the next round's recovery does
   NOT put it back for re-payment.
5. **Lost-order recovery**: UPDATE the DB directly to fabricate a crash scene (stale Claimed, with
   and without attempts), then run recover_stale release / resume_stuck settlement.
6. **Circuit-breaker TTL**: trigger a daily-limit error at 23:59 (business timezone) and print
   TTL=1800s (floor in effect).

## 6. Test matrix (mirrored one-to-one, same names, same assertions)

| Test | Layer | Covers | Key assertions |
|---|---|---|---|
| T01_match_greedy | unit | R1 | Big-quota account gets the big order; equal amounts take the earliest; cap math treats 0 as unlimited |
| T02_match_self_transfer | unit | R3 | Same account number is never paired |
| T03_claim_cas | integration (MySQL) | R2 | Two connections claim the same order concurrently; only one affected=1; the loser never transfers |
| T04_lease_token | integration (Redis) | R5 | A wrong token cannot release someone else's lock; re-acquirable after TTL expiry |
| T05_classify_table | unit | R6 | Classification table asserted row by row (incl. 200-without-txn_id → Pending) |
| T06_failure_actions | unit | R7 | Terminal order state + retry_count per Outcome; reject at 3 strikes |
| T07_money_out_guard | integration (MySQL) | R7 guardrail | An order with an Unknown attempt is untouched by release/reject SQL |
| T08_cooldowns | integration (Redis) | R8 | Pair-cooldown key TTL=1200; re-pair capped at 3 rounds |
| T09_circuit_ttl | unit | R9 | Next-day 00:05, floor 1800s, fallback 6h |
| T10_recover_stale | integration (MySQL+Redis) | R10 | Release only when >120s, no attempt, and the lock is free; attempt present or lock busy → no release |
| T11_resume_stuck | integration (MySQL) | R10 | >300s Success settles; Unknown parks |
| T12_settle_outbox | integration (MySQL) | R11 | Outbox row commits in the same transaction as the state change; publish strictly after commit; failed state check rolls back |
| T13_idempotency | integration (MySQL) | R12 | Second INSERT with the same idem_key hits the unique constraint → no transfer |
| T14_decimal | unit | R14 | 0.1+0.2==0.3; DECIMAL columns round-trip without precision loss |
| T15_emergency_stop | integration (Redis) | R13 | Emergency-stop key present → the whole round dispatches nothing |

## 7. Implementation milestones

| M | Content | Acceptance |
|---|---|---|
| M1 | Repo skeleton + compose/schema/seed + domain + classify + matcher (pure functions first) | T01/T02/T05/T06/T09/T14 green on both sides (pure unit tests, no services) — **DONE** |
| M2 | locks (Redis) + store (MySQL) + fake | T03/T04/T07/T12/T13 green (after `make up`) |
| M3 | Engine main loop + provider simulator + dispatcher scenarios 1/2 | `--scenario 1/2` runnable; pairing and settlement process printed; DB state inspectable |
| M4 | recover + cooldown/circuit-breaker + scenarios 3–6 | T08–T11/T15 green; `make test` fully passes |
| M5 | README (English + comparison tables + 3 follow-ups per module) + sanitization self-check + gh push | Red-line checklist fully ticked; push after user confirmation |

## 8. Risks and trade-offs (stated honestly in the README)

- The channel simulator is the **only** non-real component — production has real channel HTTP;
  SQL, transactions and locks all run with real MySQL/Redis semantics, no discount.
- Integration tests depend on docker compose; CI uses service containers (GitHub Actions natively
  supports mysql/redis services).
- Scenario 2's dual-dispatcher contention is two processes/instances on one machine; it does not
  simulate network partitions. The lease lock's limits under partition (the Redlock controversy)
  are documented in the follow-up list.
- Lock-renewal watchdog, bill reconciliation, order splitting and reversal are out of scope — they
  are exactly the documented "what else production does" scope.

---

## Appendix A: Business rules R1–R14 (tests map to these)

| # | Rule | Semantics |
|---|---|---|
| R1 | Greedy pairing | Accounts sorted by "max spendable for this order" desc (quota = min(balance, per-order limit if >0, daily remaining, range max if >0)); each account takes the **largest amount ≤ quota** order, ties go to the earliest created; one order per account, one account per order |
| R2 | Anti-double-dispatch claim | Pairing works on a read-only snapshot; before execution, CAS claim: `UPDATE ... SET status=Claimed WHERE id=? AND status=Pending AND claimed_by IS NULL`; only affected=1 executes; a lost race retries once this round |
| R3 | Self-transfer exclusion | Payer account == payee account (same account number) → skip |
| R4 | Range check | Amount outside [range_min, range_max] (>0 values only apply) → no transfer, recorded as NotSent |
| R5 | Lease locks | Order lock TTL 300s, account lock TTL 180s; release must verify the token (atomic Lua compare-and-delete); lock not acquired → skip this round |
| R6 | Response classification | 200+txn_id → Success; 200 without txn_id → Pending (unknown); explicit reject directive → Reject; definite retryable failure → RetryDefinite; busy → Busy; invalid account → WalletInvalid; param error → ParamError; server error → ServerError; session invalid → SessionInvalid; no response/timeout → Unknown |
| R7 | Failure disposition | Reject → reject immediately; RetryDefinite/WalletInvalid → retry+1, reject at 3 strikes, else return to pool (no order cooldown written); NotSent/Busy → return (retry unchanged); everything else (Unknown/Pending/ServerError…) → Parked + retry+1, **never auto re-pay** |
| R8 | Cooldown system | Pair-failure cooldown (account×order, Redis TTL 1200s); account NotSent cooldown 300s; account success-occupancy cooldown 30s; pair-cooldown re-pairing capped at 3 rounds |
| R9 | Circuit breaking | Daily-limit-class errors → account circuit-breaker key (Redis), TTL until **00:05 next day in business timezone**, floor 1800s, 6h fallback if the timezone is unavailable; circuit-broken accounts do not participate in pairing |
| R10 | Lost-order recovery | ① Claim timed out (>120s) with no MONEY_OUT attempt: probe the order lock first; only if free, CAS-release back to Pending; ② Stuck in-flight (>300s) with an attempt: Success/Confirmed → settle; everything else → Parked |
| R11 | Transactional settlement | Settlement in one MySQL transaction: `SELECT ... FOR UPDATE` → state check (Claimed/Parked) → update status + ledger + outbox → commit; **notify only after commit succeeds**; deadlock/lock-wait retried with exponential backoff, 3 attempts |
| R12 | Idempotency | The attempt row is persisted before the transfer (idem_key unique index); INSERT failure → no transfer; the same idem_key never pays twice |
| R13 | Emergency stop | A global emergency_stop key (Redis) present → the whole round dispatches nothing |
| R14 | Money precision | Decimal end to end (Go: shopspring/decimal; Rust: rust_decimal), MySQL columns DECIMAL(12,2); float never participates in money math |

**Invariants (the core storyline):**
1. At any moment an order has at most one executor (R2 CAS + R5 order lock, double insurance).
2. An order where money may have left is never auto re-paid or rejected (MONEY_OUT guardrail,
   R7/R10).
3. Notifications never precede the transaction commit (R11 outbox).
4. Lock release never deletes the wrong holder's lock (token check, R5).
5. Retries are capped, failures cool down, anomalies circuit-break (R7/R8/R9) — the channel is
   never hammered indefinitely.

## Appendix B: Domain model (the four tables in `db/schema.sql` + Redis keys)

```
Order (payout order)          table orders
  id, code, amount DECIMAL(12,2), payee_account, bank_code,
  status: Pending(0) | Claimed(1) | Parked(2) | Settled(3) | Rejected(-2),
  retry_count, created_at, accepted_at, claimed_by, account_id (executing account), utr

Account (withdrawal account)  table accounts
  id, owner_id, balance DECIMAL(12,2), per_order_limit, daily_limit, daily_paid,
  range_min, range_max, enabled, online, payout_enabled

Attempt (transfer attempt)    table attempts (multiple per order)
  id, order_code, idem_key UNIQUE, account_id, amount DECIMAL(12,2),
  state: Sent(0) | Success(1) | HardFail(2) | Unknown(3) | Confirmed(4),
  provider_txn_id, provider_code, provider_msg, created_at, finished_at

Outbox (merchant notification)  table outbox (INSERT inside the settle transaction; deleted only after successful publish)
  id, order_code, payload, created_at

Redis keys
  order_lock:{id} / account_lock:{id}         lease locks (token=uuid, Lua verify-and-release)
  pair_cooldown:{aid}:{oid}  TTL 1200s        pair-failure cooldown
  account_notsent_cooldown:{id}  TTL 300s     NotSent cooldown
  account_used:{id}  TTL 30s                  success-occupancy cooldown
  circuit:{account}:{reason}  TTL dynamic     circuit breaking (R9)
  emergency_stop                              emergency stop (R13)
```

`MONEY_OUT = {Sent, Success, Unknown, Confirmed}`: these four attempt states mean "money may have
left" — the order is never auto-released or rejected, only settled or parked for human review /
reconciliation. `HardFail` definitively means no money left, so retrying is safe.

## Appendix C: Scope, red lines and open questions (internal working notes)

**Non-goals**: real channel HTTP integration (replaced by the programmable simulator); order
splitting, bill reconciliation, reversal, shadow/rotation, admin display keys; HTTP service / admin
console; performance load testing; Redlock multi-node arbitration.

**Sanitization red lines** (must not appear anywhere in code/comments/docs/test data/git history):
real brand and channel names, verbatim internal error codes, internal table/field/key-prefix names,
cloud-device API paths and internal domains/IPs/accounts/keys, real country/currency pointers (use
configurable TZ/Currency), line-by-line copies of production code.

**Open questions (defaults assumed)**: Q1 repo is public; Q2 README in English with a comparison
table; Q3 circuit breaking is live (the source system's branch is dead code; the abstract version is
triggered explicitly by the Provider simulator's DailyLimit); Q4 the order-cooldown ladder stays as
an optional switch, default off; Q5 the user runs `gh auth login` locally before pushing.