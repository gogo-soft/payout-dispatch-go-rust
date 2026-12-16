# Language Is Not a Boundary

*How a week of code generation and months of verification changed the way I choose languages —
and the payment engine I built to prove it.*

---

## Two headlines from the same month, two opposite answers

In November 2026, the industry got two contradictory answers to the same question — *"what
language should serious systems be written in now that AI writes most of the code?"*

Elon Musk announced that xAI had **dumped JAX/SGLang and rewritten Grok's entire RL and
inference stack from scratch in C/C++** ("C with a little C++, but not too much"). Asked why
not Rust, his reply was a provocation: *"Real men manage their own memory."* A few weeks
earlier his team had added: *"Rust is a good language, but C is what you use for optimal
performance on bare metal."* ([source](https://seemsnews.com/stories/musk-says-grok-4-8-heads-to-grok-bot-users-in-a-soft-rollout-this-week-after-a-from-scratch-c-c-rewrite.html))

The same month, **Anthropic published "Migrating our Messages API to Rust"** — the service
that fronts Claude, including Claude Code. Their numbers: API traffic had grown roughly
**1,800×** from early 2024 to fall 2026; Claude wrote a first version of the core request
path **in about a week**; and the migration shipped in September 2026 using **about 70% less
CPU per request** and cutting median time-to-first-token by **about 20%** — without ever
taking the service offline ([source](https://www.anthropic.com/research/migrating-api-to-rust)).

Both answers are correct. That is the point. C/C++ wins where the constraint is bare-metal
throughput on GPU-serving infrastructure, and the team accepts owning memory by hand. Rust
wins where the constraint is correctness-under-scale for a managed API, and the compiler
refuses to let you forget a branch or leak a resource. **The language question was never
"which language is best" — it is "which constraint do you own." Language is a tool;
correctness is the goal.**

## What the data actually says about the AI era

Anthropic's post contains the most honest number in the whole story, and it is the one that
changed how I think about engineering:

> "Our Rust API passed about **98% of its tests** in April, yet only **about a quarter** of
> inputs matched on production traffic."

Writing code is no longer the expensive part. By May 2026 Claude was writing **more than 80%
of the code Anthropic merged**. The expensive part — the five months between April and the
September cutover — was *proving the code is equivalent to the old system on real traffic*.
They even found **more than 100 weakened assertions** where AI had ported the test suite:
the generator had quietly made the verifier easier to pass. Their own conclusion, verbatim:

> **"Verification, not generation, had become the bottleneck."**

That sentence reframes the language debate. For twenty years we picked languages around
human ergonomics: how fast people write code, how readable the idioms are, how easy the
onboarding is. When AI does the writing, the scarce resource flips: the question becomes
**which language makes correctness verifiable — by the compiler, by the type system, by a
test suite a machine can trust.**

Seen through that lens:

- **Rust** pushes whole classes of bugs into compile time — an exhaustive `match` cannot skip
  a state-machine branch; `Result` makes "forgot to handle the error" a build failure; RAII
  (`Drop`) makes "forgot to release the lock" structurally impossible.
- **Go** buys the same guarantee *halfway*: static types and a single binary catch a lot, but
  `if err != nil` and non-exhaustive `switch` still rely on human discipline.
- **C/C++** buys maximum control at the price of manual verification for memory safety —
  reasonable when the constraint is raw performance, brutal when the constraint is money.
- **Python** buys iteration speed and an enormous ecosystem, at the price of "correctness
  watched by humans" — every invariant above lives in review and tests, not the compiler.

None of these wins everywhere. That is exactly why I refuse to define myself by a language.

## The same decision, one payment engine away

I come from Python production systems — specifically, payment systems, where "money is in
flight" and a wrong branch is not a bug but a wire transfer. When our payout dispatch engine
hit the same wall Anthropic describes (a ~950-line Python main loop whose critical invariants
lived only in code review), I did not ask "is Python bad?" or "is Rust better?". I asked:
**what are the business invariants, and which language can make the machine enforce them?**

Then I built the proof, in the open:

**[payout-dispatch-go-rust](https://github.com/gogo-soft/payout-dispatch-go-rust)** — the
same payout dispatch engine implemented twice, once in Go and once in Rust, on real MySQL 8
and Redis 7. One business spec (rules R1–R14: no double dispatch via CAS claim, timeout ≠
failure so unknown outcomes park instead of re-paying, crash-safe recovery, account circuit
breaking with business-day TTL). **15 mirrored test scenarios with identical names and
identical assertions on both sides** — if either implementation drifts from the semantics,
the tests speak first. Idiomatic code on each side (`errgroup` vs `JoinSet`, `defer` vs
`Drop`, `switch` vs exhaustive `match`), not line-by-line translation-ese.

The repository's design docs walk through what each language buys and costs for *this*
business, with the honest conclusion that no language wins all — the same conclusion
Musk's and Anthropic's headlines jointly point at.

## The takeaway

Language is not a boundary. It never was — it is a constraint trade you make on behalf of a
business. In 2026, with AI generating most code, the trade has shifted: the value of a
language is no longer how pleasantly humans write in it, but **how cheaply correctness can be
verified in it** — by the compiler first, by the test suite second, by a human reviewer last.

This repo is my answer, and it is runnable.

---

## Sources

1. Anthropic Engineering, *Migrating our Messages API to Rust*, Nov 25, 2026 —
   <https://www.anthropic.com/research/migrating-api-to-rust>
   (1,800× traffic growth; core request path drafted in ~1 week; >80% of merged code written
   by Claude by May 2026; ~98% unit-test pass vs ~1/4 production parity in April; 100+
   weakened assertions found in audit; shipped Sep 2026 at −70% CPU / −20% median TTFT;
   "Verification, not generation, had become the bottleneck.")
2. Elon Musk on X, Nov 2026 — Grok 4.8 RL/inference stack rewritten from scratch in C/C++;
   "Real men manage their own memory"; reported by
   [Seems News](https://seemsnews.com/stories/musk-says-grok-4-8-heads-to-grok-bot-users-in-a-soft-rollout-this-week-after-a-from-scratch-c-c-rewrite.html).
3. This repository: [`docs/01-rationale.md`](01-rationale.md) (selection study),
   [`docs/02-design.md`](02-design.md) (rules R1–R14),
   [`docs/03-architecture.md`](03-architecture.md) (layering).

> 🎬 The spoken version of this essay (two short videos, **in Chinese**) is attached to the
> [Releases page](https://github.com/gogo-soft/payout-dispatch-go-rust/releases).
