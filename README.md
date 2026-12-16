# payout-dispatch-go-rust

> 📖 Companion essay: [Language Is Not a Boundary](docs/00-essay.md)（中文：[语言不是边界](docs/zh/00-文章.md)） · 🎬 [Video version (Chinese narration) → Releases](https://github.com/gogo-soft/payout-dispatch-go-rust/releases/tag/essay-video)

## The essay in 30 seconds

November 2026 served two contradictory headlines on the same question — *what language should
serious systems use now that AI writes most of the code?* **Musk** rewrote Grok's RL/inference
stack from scratch in **C/C++** ("Real men manage their own memory"). **Anthropic** migrated its
Messages API from Python to **Rust**: traffic grew **~1,800×**, Claude drafted the core path in
**~1 week**, yet it took **months** to verify parity — ~98% of unit tests passed in April while
only ~a quarter of inputs matched on production traffic; an audit caught 100+ assertions AI had
silently weakened; they shipped in September at **−70% CPU** and **−20% time-to-first-token**,
zero downtime. Their own words: *"Verification, not generation, had become the bottleneck."*

Both answers are correct — because the constraints differ. The takeaway: language is not a
boundary; it is a constraint trade you make on behalf of a business. In the AI era the question
shifts from "pleasant for humans to write" to **"cheap for machines to verify."** This repo is
that argument made runnable: the same money-in-flight payout engine, implemented twice (Go +
Rust), on real MySQL/Redis, with 15 mirrored tests holding both sides to one spec.

**Language is a tool, correctness is the goal.** The same payout-dispatch engine — the kind where
money is in flight — implemented twice: once in **Go**, once in **Rust**. Aligned semantics,
aligned tests (15 mirrored scenarios), idiomatic code on each side, running on a **real MySQL 8 +
Redis 7** brought up by one `docker compose up`.

I come from a Python production background. This repo is not "I know two syntaxes" — it is proof
that I own the business semantics and engineering invariants of payment systems, and that I can
choose a language from business constraints instead of habit.

> Dispatching, not matching: no order book, no price/time priority. Orders are paired to
> withdrawal accounts under quota constraints, claimed with CAS, executed concurrently, and every
> ambiguous outcome is parked for reconciliation — never auto re-paid.

## The problem it solves

A payment platform must push merchant payouts through a pool of withdrawal accounts. The hard
parts are not the algorithm; they are the invariants:

1. **No double dispatch** — one order must never be paid by two processes (CAS claim on real SQL).
2. **Timeout ≠ failure** — money may already be gone; unknown outcomes park, they don't retry.
3. **Crash safety** — claimed orders are recovered by "does a payout attempt exist", never blindly
   re-paid.
4. **Circuit breaking** — broken accounts stop being hammered; TTL until the business-day cutoff.

Full rule set: [`docs/02-design.md`](docs/02-design.md) Appendix A (R1–R14). Selection story:
[`docs/01-rationale.md`](docs/01-rationale.md). Layering: [`docs/03-architecture.md`](docs/03-architecture.md).

## Quick start

```bash
make up          # docker compose: MySQL 8 on :13306, Redis 7 on :16379; loads db/schema.sql + db/seed.sql
make test        # go test ./... + cargo test (unit + integration, mirrored assertions)

# Scenario scripts (both languages run the same script against the same database):
cd go   && go run ./cmd/dispatcher --scenario all   # (M3: wiring + scenarios)
cd rust && cargo run --bin dispatcher -- --scenario all
```

Current status: **M1 done** — domain rules, response classification, failure disposition,
greedy pairing and circuit-breaker TTL implemented and green on both sides:

- `go test ./...` → all pass (domain + matcher)
- `cargo test` → 10/10 pass
- M2 (real MySQL store + Redis locks) and M3+ (engine, simulator, scenarios) are next.

## The five comparison points (the main course)

| # | Point | Go | Rust |
|---|---|---|---|
| 1 | Concurrent dispatch | `errgroup` + buffered-channel semaphore; true parallelism, low migration cost from asyncio | `tokio::task::JoinSet` + `Arc<Semaphore>`; data races excluded at compile time |
| 2 | Lock release | `defer Release(token)` — explicit, but an early return that forgets the defer still leaks | `LeaseGuard: Drop` — the type system guarantees release; async-Drop handled via `tokio::spawn` |
| 3 | State machine | `switch` + `default`; a missed branch compiles | `match` exhaustive; a new enum variant makes every unhandled site a **compile error** |
| 4 | Money | `shopspring/decimal` + DECIMAL(12,2) columns | `rust_decimal` (Copy + operator overloads) + same columns |
| 5 | Errors | `if err != nil` + `%w` wrapping — explicit but voluntary | `Result` + `?` + `thiserror` — error class is a type, not a doc |

Each row maps to a real production incident mode; details and the honest "no language wins all"
conclusion in [`docs/01-rationale.md`](docs/01-rationale.md) §5.

## Design Q&A (3 per module, with answer points)

### domain / classify (pure functions)
1. *Why record an explicit Reject as HardFail instead of Unknown?* → Because the MONEY_OUT
   guardrail treats Unknown as "money may have left"; a Reject recorded as Unknown would block
   its own rejection. (Production comment states this verbatim.)
2. *What is MONEY_OUT and why four states?* → {Sent, Success, Unknown, Confirmed}: every one of
   them means the transfer may have left the building. Orders with such an attempt are only
   settled or parked — never released or rejected automatically.
3. *Why is 200-without-txn-id "unknown" rather than "success"?* → A response code without a
   transaction id cannot be reconciled; treating it as success would pay twice if the channel
   actually failed downstream.

### matcher (pure functions)
1. *Why greedy instead of an optimal assignment algorithm?* → Accounts and orders are
   quota-constrained, not priced; the business wants big-quota accounts to take big orders so
   small orders aren't blocked. Greedy by (cap desc, amount desc) is explainable, testable, and
   fast enough for per-round snapshots; Hungarian would add cost without business value.
2. *What happens when a pair hits the cooldown?* → The order is excluded from that account's
   candidates and re-paired, max 3 rounds; still cooling → the account skips this round.
3. *How do you test pairing deterministically?* → It is a pure function over a snapshot plus an
   injected cooldown predicate (T01/T02); no clock, no IO.

### store (MySQL, M2)
1. *How does the CAS claim prevent double dispatch?* → `UPDATE ... SET status=Claimed WHERE
   id=? AND status=Pending AND claimed_by IS NULL`; only affected=1 proceeds. Two workers can
   read the same snapshot; the database serializes the claim.
2. *Why is the attempt row written before the transfer?* → If the DB write fails, the transfer is
   never initiated. Writing after would risk paying without a record — unrecoverable.
3. *Why FOR UPDATE in settlement?* → The state check and the status update must be atomic against
   concurrent recovery; row locks serialize them, and deadlock (1213/1205) is retried with
   exponential backoff, 3 attempts.

### locks (Redis, M2)
1. *Why token-checked release?* → Without it, a worker whose lock expired mid-transfer deletes
   the *new* holder's lock. Lua compare-and-delete makes release atomic.
2. *Why no lock-renewal watchdog here?* → Transfer timeout (60s) < order-lock TTL (300s), so a
   holder can never outlive its lock. Production has renewal because its timeouts differ.
3. *Is a single Redis instance enough?* → For this system the lock is an *efficiency* device
   (avoid duplicate work); *correctness* is backstopped by the DB CAS claim. A failover losing a
   lock costs duplicate reads, not double payment. (Redlock controversy acknowledged.)

### engine (M3)
1. *Why a semaphore instead of unbounded per-order tasks?* → The channel is a shared external
   resource; unbounded concurrency hammers it. 20 in-flight transfers matches production.
2. *What is the fixed lock order and why?* → Order lock → account lock, released in reverse;
   a global order prevents deadlock cycles between two orders sharing accounts.
3. *How does an unknown outcome avoid being re-paid?* → It moves to Parked; recovery's
   `resume_stuck` sees the MONEY_OUT attempt and only settles or re-parks — scenario 4 proves it.

## Honest scope notes

- The **channel is a programmable simulator** — the only non-real component; production has real
  channel HTTP. SQL, transactions and locks run on real MySQL/Redis with production semantics.
- Out of scope by choice: order splitting, bill reconciliation, reversal, shadow/rotation,
  HTTP service, admin console, load testing, Redlock arbitration. They are covered as
  "what else production does" scope notes — see [`docs/02-design.md`](docs/02-design.md) §8.
- All data is synthetic; no real brand, channel, table or key names appear anywhere in the repo.

## Test matrix (T01–T15, mirrored one-to-one, same names and assertions on both sides)

| Test | Layer | Status |
|---|---|---|
| T01 greedy pairing / T02 self-transfer / T05 classification table / T06 failure actions / T09 circuit TTL / T14 decimal | unit | ✅ green both sides |
| T03 CAS claim / T04 lease token / T07 money-out guardrail / T08 cooldowns / T10 recover stale / T11 resume stuck / T12 settle+outbox / T13 idempotency / T15 emergency stop | integration (MySQL+Redis) | ⏳ M2–M4 |