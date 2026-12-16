# Architecture: payout-dispatch-go-rust

> In one sentence: an isomorphic "ports & adapters" layering on both the Go and Rust sides.
> Business rules are pure functions; the engine depends only on interfaces; behind the interfaces
> sits a **real MySQL 8 + Redis 7** (one `docker compose up`), and only unit tests use in-memory
> fakes. This shape grows naturally out of three requirements: same semantics in two languages +
> production-grade SQL/lock semantics + testability.

## 1. Repository layout

```
payout-dispatch-go-rust/
├── README.md                  # English main doc + comparison tables + design Q&A list
├── Makefile                   # make up / test / go / rust: start services, run tests, run scenarios
├── docker-compose.yml         # mysql:8 + redis:7, shared by both languages
├── db/
│   ├── schema.sql             # The single source of truth for tables: orders / accounts / attempts / outbox / ledger_entries
│   └── seed.sql               # Scenario seed data (both languages run against the same copy)
├── docs/
│   ├── 00-essay.md            # Companion essay: "Language Is Not a Boundary" (video version on Releases)
│   ├── 01-rationale.md        # The selection story and language comparison
│   ├── 02-design.md           # Rules R1–R14, module design, test matrix, milestones
│   ├── 03-architecture.md     # This document
│   └── zh/                    # Chinese versions of the three docs (personal reference; safe to delete)
├── go/
│   ├── go.mod                 # shopspring/decimal, x/sync/errgroup, go-sql-driver/mysql, redis/go-redis/v9
│   ├── cmd/dispatcher/main.go # Dispatcher entrypoint: --scenario runs a script; default = resident loop
│   └── internal/
│       ├── domain/
│       │   ├── types.go       # Order/Account/Attempt, status enums, Decimal
│       │   └── classify.go    # Response classification R6 + failure disposition R7 (pure functions)
│       ├── matcher/matcher.go # Greedy pairing R1/R3/R4/R8 (pure functions)
│       ├── port/ports.go      # Store / Locks / Provider / Notifier interfaces
│       ├── engine/
│       │   ├── engine.go      # Main loop + concurrent dispatch + per-order pipeline
│       │   └── recover.go     # Lost-order recovery R10
│       ├── store/mysql.go     # Real MySQL: CAS claim, transactional settle+outbox, recovery SQL (production semantics)
│       ├── locks/redis.go     # Real Redis: SET NX EX, Lua compare-token release, cooldown keys
│       ├── provider/sim.go    # Programmable channel simulator (scripts 200/402/423/501/timeout per scenario)
│       └── notifier/log.go    # Outbox publish (log output; production semantics = publish only after commit)
└── rust/
    ├── Cargo.toml             # tokio, rust_decimal, thiserror, chrono-tz, sqlx(mysql), redis
    └── src/
        ├── lib.rs
        ├── domain.rs          # Exhaustive-match classification/disposition enums
        ├── matcher.rs
        ├── port.rs            # Trait definitions (async_trait)
        ├── engine.rs          # JoinSet + Semaphore
        ├── recover.rs
        ├── store.rs           # sqlx real MySQL: same schema, same CAS/transaction/outbox semantics
        ├── locks.rs           # Real redis locks + LeaseGuard: automatic release via Drop
        ├── provider.rs        # Channel simulator
        ├── notifier.rs
        └── bin/dispatcher.rs  # Scenario scripts + resident loop
```

Key point: **both languages share the same `db/schema.sql` and the same MySQL/Redis instances** —
an order claimed by the Go dispatcher can be recovered by the Rust one; any cross-language behavior
difference can only come from the implementation, never from the data model.

## 2. Layers and dependency rules

```
            ┌─────────────────────────────┐
   L4       │  dispatcher: wiring + scenario scripts │
            └──────────────┬──────────────┘
            ┌──────────────▼──────────────┐
   L3       │  engine: main loop / concurrency / recovery │──┐
            └──────────────┬──────────────┘  │ depends only on interfaces
            ┌──────────────▼──────────────┐  │
   L2       │  port: Store Locks Provider  │◄─┘
            │        Notifier (interfaces/traits) │
            └──────────────▲──────────────┘
   L1       │  store=MySQL  locks=Redis    │  Real adapters (production-shaped)
            │  provider=channel simulator  │  Unit tests get in-memory fakes instead
            └─────────────────────────────┘
   L0       domain + matcher: pure functions, zero dependencies, no IO
            (types, response classification R6, failure disposition R7, greedy pairing R1)
```

Dependencies point one way only: `engine → port ← adapters`; `domain` is depended on by every
layer and depends on nothing.

| Layer | Responsibility | Why split this way |
|---|---|---|
| L0 domain/matcher | Types, classification, disposition, pairing — all pure functions | The business soul never touches IO; unit tests need no infrastructure; aligning the two languages line by line is easiest here |
| L2 port | Four interfaces: Store (read/write + CAS + transactional settle), Locks (lease + cooldown), Provider (balance/limits/transfer), Notifier (outbox publish) | Decouples engine from infrastructure: swapping in the real channel HTTP in production touches only the provider adapter — engine and domain stay untouched |
| L3 engine | Main loop, concurrency throttling, per-order pipeline, lost-order recovery | Orchestration logic centralized; the language differences (errgroup/JoinSet, defer/Drop) are compared right here |
| L1 adapters | MySQL Store (real SQL, real transactions), Redis locks (real SET NX EX + Lua), programmable channel simulator, logging notifier | CAS affected-rows, FOR UPDATE transactions and atomic lock release all run on real infrastructure — semantics not discounted; the channel has no test environment, so the simulator deterministically reproduces failure paths |
| L4 dispatcher | Wiring + `--scenario` scripts + process printing; no args = resident loop | The demo entrypoint: `make up && go run ./cmd/dispatcher --scenario all` / `cargo run --bin dispatcher -- --scenario all` |

## 3. Data flow of one round

```
engine main loop (each round, 2s interval):
  Emergency-stop check (R13, Redis GET)
  → Lost-order recovery (R10, MySQL) + outbox relay (R11)
  → Store.read candidates: accounts + orders read-only snapshot (SELECT, no locks)
  → matcher.greedy pairing (R1): pure function; snapshot in, pairs + skip reasons out
  → Store.CAS claim (R2): UPDATE ... WHERE status=Pending; execute only if affected=1;
    one retry round on contention
  → Concurrent execution (semaphore = 20); per-order pipeline:
      order lock (300s) → account lock (180s)         [R5, Redis; defer / Drop guard]
      → re-read order/account to verify freshness (guard against stale snapshots)
      → existing MONEY_OUT attempt? yes → settle/park only, NEVER re-pay
      → self-transfer / range / cooldown / limit-reason checks (R3/R4/R8, Redis cooldown keys)
      → Provider.query_balance + query_limits live re-check
      → Store.persist attempt SENT (idem_key unique index, R12; INSERT failure → no transfer)
      → Provider.transfer (60s timeout)
      → domain.classify (R6) → Store.write attempt state
      → Success: Store.transactional settle (FOR UPDATE + outbox in same tx, R11)
                 → Notifier publishes only after commit
        Definite failure: domain.disposition (R7) → return to pool / reject / circuit-break (R9)
        Unknown: move to Parked, never auto re-pay
  → sleep 2s → next round
```

## 4. Where the five language comparison points live

| Comparison point | Location | Go | Rust |
|---|---|---|---|
| Concurrent dispatch | engine main loop | errgroup + channel semaphore | JoinSet + Arc\<Semaphore\> |
| Lock release | locks + per-order pipeline | defer Release(token) (Redis Lua) | LeaseGuard: Drop (async Drop handled via spawn) |
| State machine | domain.classify + disposition | switch + default | enum + exhaustive match |
| Money | domain types + matcher quotas + MySQL DECIMAL columns | shopspring/decimal | rust_decimal (Copy + operators) |
| Error handling | port signatures throughout (incl. SQL/Redis error wrapping) | error + %w wrapping | Result + ? + thiserror |

## 5. Test layout (same names, same assertions on both sides; T01–T15)

- **Unit tests (no services needed)**: domain/matcher pure functions — T01/T02/T05/T06/T09/T14.
- **Integration tests (need `make up` for MySQL+Redis)**: scenarios through the real interfaces —
  T03 concurrent CAS, T04 real lease locks, T07 money-out guardrail SQL, T08 cooldown-key TTL,
  T10/T11 recovery SQL, T12 transaction+outbox ordering, T13 idem_key unique constraint, T15
  emergency-stop key. Tests open their own transaction and roll back, or use a separate test
  database, so they never pollute each other.
- Go: `*_test.go` per package; Rust: pure functions via inline `#[cfg(test)]`, cross-module
  scenarios in `tests/parity.rs`.
- Acceptance = `make test` (compose starts services → `go test ./...` and `cargo test` fully green,
  mirrored tests asserting identically).

## 6. What this repo deliberately does NOT do

- No HTTP service / admin console / real channel integration — the channel is a programmable
  simulator (production has the real interface); Store/Locks are already production-shaped real
  MySQL/Redis.
- No order splitting, bill reconciliation, reversal, or shadow/rotation (production periphery; the
  README states the trade-off and uses them as "what else production does" scope notes).
- No DI framework / code generation — the four interfaces are wired by hand; the codebase is small
  enough to explain line by line.
- No Redlock multi-node arbitration — a single-instance efficiency lock + DB CAS backstops
  correctness, consistent with the production approach (the README follow-up list explains why that
  is sufficient).