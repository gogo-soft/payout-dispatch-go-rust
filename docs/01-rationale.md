# Language Is Not a Boundary: A Go / Rust Selection Study of a Payout Dispatch Engine

> In one sentence: I come from a Python production background, but I don't define myself by a language.
> This repo implements the same payout-dispatch engine twice — once in Go, once in Rust —
> with aligned semantics, aligned tests, and idiomatic code on each side.
> The point is not "I know two syntaxes." The point is:
> **I own the business semantics and engineering invariants of systems where "money is in flight,"
> and I can make a language selection grounded in business constraints and team reality.
> Language is a tool; correctness is the goal.**

## 0. Three layers of capability this project demonstrates

1. **Abstraction**: I extracted a language-agnostic business spec from ~950 lines of Python
   production main-loop code — pairing, claiming, response classification, failure disposition,
   lost-order recovery, circuit breaking. In any language, not one of these invariants may be lost.
2. **Implementation**: The same spec implemented in both Go and Rust, in each language's idiomatic
   style (errgroup vs JoinSet, defer vs Drop, switch vs exhaustive match) — not line-by-line
   translation-ese. 15 test scenarios mirrored one-to-one on both sides; if an implementation
   drifts from the business semantics, the tests speak first.
3. **Selection**: I can state clearly what each language buys and costs in this business, and give
   a recommendation with explicit trade-offs along "correctness requirements / iteration speed /
   team stack / hiring cost" — not language holy war. §3–§7 below are the basis for that decision.

## 1. What the business is: dispatching, not matching

When a payment platform receives a merchant payout request, it must pick a suitable withdrawal
account from a pool and push the money out. That "pick an account + execute + fall back" process is
**payout dispatching**:

- **Pairing**: a batch of pending orders × a batch of accounts with quota constraints, greedily
  paired by "amount closest without exceeding the cap" — big-quota accounts get big orders, so
  quota is not wasted.
- **Execution**: concurrently call the channel's transfer API, one task per order, throttled by a
  semaphore.
- **Fallback**: response classification drives the state machine — success is settled, definite
  failure is re-paid from another account, **an unknown outcome is parked for reconciliation and
  is never automatically re-paid**.

Its only similarity to exchange "order matching" is the act of pairing; there is no order book and
no price/time priority. This repo deliberately never uses the word "matching."

The real difficulty is not the algorithm; it is **correctness**:

1. The same order must never be paid out by two processes concurrently (double dispatch = money loss).
2. A channel timeout ≠ payment failed. Money may already be gone; an automatic re-pay is a double pay.
3. If a process crashes mid-flight, claimed orders must be safely recoverable — never stuck forever,
   never blindly re-paid.
4. A broken account must be circuit-broken, not hammered against the channel repeatedly.

## 2. The Python version: where it is good, where it hurts

The production prototype is a Python/Tornado async implementation: ~950 lines of main loop, plus
rule, storage and settlement modules. To be fair first:

**Python is not weak for this business.** Dispatching is IO-bound (waiting on channel HTTP
responses); a single-threaded asyncio event loop has no data races by nature, and the concurrency
model is simple. Development is fast, rule changes ship fast; the Decimal library is mature. We ran
real traffic on it stably.

The pain points fall into two classes —

### Class A: solvable with discipline (the language is not to blame)

| Pain | Real incident mode | Python fix |
|---|---|---|
| Double dispatch | Two workers read the same snapshot and each pay once | DB optimistic-lock CAS claim (`UPDATE ... WHERE status=pending`) |
| Lost order | Process crashes between "claimed" and "transferred" | Timeout recovery + classify by "does a payout attempt exist" |
| Deleting someone else's lock | After lock expiry another holder took over; the original owner finishes and deletes the new holder's lock | Verify token on release (atomic compare-and-delete via Lua) |
| Money precision | float arithmetic yields 0.30000000000000004 | Decimal everywhere, watched in code review |

We solved all of these in Python. **So the motivation for switching is not "Python can't do it" —
it is the class below.**

### Class B: expensive to fix with discipline; the language can enforce it directly

| Pain | Why discipline is expensive |
|---|---|
| **Missed state-machine branch** | Response classification has 10 outcomes, order actions 5. When a new channel response is added and one `if/elif` branch is missed, Python raises nothing and silently falls into the fallback — which may be "treat an unknown outcome as a failure and re-pay." You find out from a production incident. |
| **Leaked locks/resources** | An early `return` on an exception path forgets the release; the lock lives until TTL, during which nobody can touch the order. Covering every exception path in review and tests is costly. |
| **Swallowed errors** | A blanket `except Exception: log` leaves the caller unable to know the failure class — retry policy becomes impossible. Error classification lives only in docs. |
| **Types as documentation** | "Order," "account snapshot," "transfer attempt" are all dicts; a typo'd field or wrong status value explodes at runtime. What structures flow through a 950-line main loop can only be learned by reading the code. |
| **Deployment and performance headroom** | Interpreter + dependency environment on every machine; the pairing algorithm is per-round CPU work (sorting/filtering thousands of orders), capped to one core by the GIL; under load any sync block in the event loop drags everything down. |

**The core thesis of the switch: replace "correctness watched by humans" with "correctness
guaranteed by the compiler and type system" — and pick up deployment and performance headroom
along the way.**

## 3. The Go version: what it buys, what it costs

### Buys

- **Concurrency model isomorphic to the business**: one goroutine per order, `errgroup` manages
  cancellation and errors across a task group, a buffered channel as semaphore. "Dispatch with
  concurrency 20" is 20 lines, close to the Python asyncio mental model — the smallest migration
  friction.
- **Static types + single binary**: orders/accounts/attempts are structs; a typo'd field fails the
  build. `CGO_ENABLED=0` produces one binary you drop on a machine — no interpreter, no dependency
  environment.
- **defer for resources**: `defer releaseLock(token)` written right after acquiring the lock runs
  no matter how the function exits — harder to miss than Python try/finally.
- **Performance headroom**: CPU work like pairing runs truly in parallel (GMP scheduler, no GIL);
  goroutines park while waiting on channel IO without holding threads.
- **Ecosystem fit**: Go is a mainstream choice for payments/financial backends; libraries (decimal,
  redis, mysql) are complete and the team is hireable.

### Costs

- **Error handling relies on discipline**: `if err != nil` a hundred times; the compiler does not
  complain about the one you forget. Error classification via `errors.Is/As` convention, weaker
  than type enforcement.
- **No exhaustive matching**: a `switch` missing a branch compiles fine, and `default` can swallow
  a new status — the most dangerous Class-B pain, and Go only solves half of it.
- **defer is not a silver bullet**: forgetting to write it still leaks; defer accumulation in loops
  and evaluation timing are classic footguns.
- **GC**: pauses are short but exist; irrelevant for second-scale dispatching, but must be assessed
  for latency-extreme scenarios.

## 4. The Rust version: what it buys, what it costs

### Buys

- **Exhaustive matching guards the state machine**: `enum Outcome` with ten variants; missing one in
  `match` **fails the build**. When a new channel response type is added, the compiler names every
  place that hasn't handled it — incidents like "unknown treated as failure and re-paid" die at
  compile time. This is where Rust is worth the most in a dispatch business.
- **RAII guards locks**: `LeaseGuard` implements `Drop`; release on scope exit is guaranteed —
  "forgot to write it" cannot exist. The ownership model makes errors like "still holding the lock
  while the data went to someone else" fail the build.
- **Result forces error handling**: `?` propagation + `thiserror` domain errors; `#[must_use]`
  warns even on ignoring a return value. Error classification is a type, not a doc.
- **No GC + zero-cost abstractions**: predictable latency; Decimal is a Copy value type with
  operator overloads that read like native numbers.
- **Fearless concurrency**: data races are excluded at compile time (Send/Sync); concurrent
  refactoring cannot quietly introduce a race.

### Costs

- **Async complexity is real**: you cannot `await` inside `Drop`; lock release must be handed to
  the runtime via `tokio::spawn`. Tasks require `'static`; borrowing is restricted everywhere;
  lifetime annotations have a learning curve.
- **Slower development**: for the same semantics, the Rust side spends visibly more time fighting
  the compiler than Go. For a business with frequent rule changes, iteration speed is a real cost.
- **Team bar**: people who write correct async Rust are rarer and pricier than Go developers; code
  review has a higher bar.
- **Ecosystem**: fewer ready-made wheels for financial payments than Go/Java; some parts must be
  built in-house.

## 5. Five-dimension comparison: every dimension maps to a real incident mode

| Dimension | Python (production prototype) | Go | Rust | Incident it maps to |
|---|---|---|---|---|
| Concurrent dispatch | asyncio single event loop; IO concurrency fine, CPU work GIL-capped | goroutine + errgroup, true parallelism, low mental migration cost | tokio JoinSet + Semaphore, data races excluded at compile time | Sync block dragging down the event loop / runaway concurrency hammering the channel |
| Distributed lock | try/finally + token verify, discipline | defer + token verify, partially enforced | Drop guard + token verify, type-enforced | Missed release on exception path → order stuck until TTL |
| State machine | if/elif + fallback; missed branch explodes at runtime | switch + default; missed branch compiles | enum + exhaustive match; missed branch fails the build | New response type swallowed by fallback → unknown re-paid as failure |
| Money | Decimal lib, review bans float | shopspring/decimal, value type | rust_decimal, Copy + operator overloads | float precision → one-cent reconciliation drift |
| Error handling | Exceptions + conventional classes, easily swallowed | `if err != nil` + `%w` wrapping, explicit but voluntary | `Result` + `?` + thiserror, type-enforced | Lost error class → an order needing a human gets auto-retried |

**Honest conclusion: no dimension is a "language wins all."** Go wins on migration cost and
engineering balance; Rust wins on the strength of correctness guarantees; Python wins on iteration
speed — and Class-A problems require design (CAS, guardrails, outbox) in all three languages;
the language only lowers the cost of the discipline.

## 6. Migration methodology: not line-by-line translation

This repo is itself a methodology demonstration:

1. **Semantic abstraction (clean-room)**: extract business rules from production code (pairing,
   claiming, classification, disposition, recovery, circuit breaking), sanitize them into a
   language-agnostic spec. Translating code carries Python's idioms and pitfalls along; translating
   semantics lets you write idiomatically in the target language.
2. **Dual implementation + aligned tests**: the same 15 scenarios run on both Go and Rust with
   identical assertions. **The test matrix is the executable form of the semantic spec** — whichever
   implementation drifts from the business, the tests speak first.
3. **Shadow and canary (production strategy)**: the new implementation first runs in shadow mode —
   reads real candidates, computes but does not pay — and compares pairing results against the old
   implementation; after the agreement rate meets the bar, traffic shifts by merchant/channel with
   the old path kept for rollback. The production prototype had a shadow rehearsal mode; this is not
   armchair theory.
4. **Strangler pattern**: replace module by module (stateless pairing/classification first, then
   stateful claiming/settlement); the Python path narrows gradually instead of a big-bang rewrite.

## 7. Selection conclusion: how I make the decision

Selection is not language holy war. My decision inputs are four constraints: **correctness
requirements (money-loss tolerance), rule iteration speed, existing team stack and hiring cost,
latency/deployment shape**; the output is a recommendation + explicit costs + a rollback path.
Applied to this business:

- **Team mainly Python/Go, fast rule iteration** → Go. Smooth concurrency-model migration, simpler
  deployment, enough performance headroom; correctness backstopped by CAS/guardrails/tests — designs
  that are language-agnostic anyway.
- **Core money path, correctness outweighs iteration speed, team can hold Rust** → Rust. Exhaustive
  match + RAII + Result push the three most expensive incident classes (missed branch, missed
  release, swallowed error) to compile time; no GC means predictable latency.
- **Python is not being retired**: admin consoles, rule configuration, glue scripts, and data analysis stay
  most cost-effective in Python. The migration is "move the core money path into a stronger type
  system," not a full-stack demolition.

## 8. How this repo verifies what I claim

- After `make up` (docker compose brings up MySQL 8 + Redis 7),
  `go run ./cmd/dispatcher --scenario all` / `cargo run --bin dispatcher -- --scenario all`:
  the same schema/seed runs the full dispatch scenarios (pairing contention, failure matrix,
  unknown-outcome guardrail, lost-order recovery, circuit-breaker TTL), with CAS claiming,
  FOR UPDATE transactional settlement, and Lua lock release all going through the real database
  and real Redis.
- `go test ./...` / `cargo test`: 15 test scenarios mirrored one-to-one on both sides (see the
  test matrix in `02-design.md`).
- Core code is roughly 700 lines of engine + rules per side — **small enough to explain line by
  line**; each module ships with "3 design questions + answer points" (README).
- Every semantic of the ~950-line production main loop plus rule/storage/settlement modules has a
  provenance; abstraction trade-offs are stated honestly in the README.