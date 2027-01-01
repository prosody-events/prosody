# Prosody

Distributed Kafka consumer framework with a timer system and pluggable storage backends. This file documents the patterns and practices coding agents should follow when working in this repository.

## Reviews and delivery

For maintainer delivery, [assign the owner](DELIVERY.md#ownership) when work starts.
Follow the [issue policy](DELIVERY.md#issue-policy) before you open an issue.
Verify the GitHub assignee on the PR and any linked issue before review.

Keep the PR in draft during [Automated review](DELIVERY.md#automated-review).
Complete [Decomplect](DELIVERY.md#decomplect-review) for nontrivial code, including fixes.
Check correctness, simplicity and runtime cost. Report the findings for the reviewed revision.
For the final feature PR, also [check how the components work together](DELIVERY.md#feature-composition).

Move to [Human review](DELIVERY.md#human-review) only after the review and required checks pass on the current commit.
Respond to maintainer feedback. Preserve explicit draft holds.
Leave approval and merge to the maintainer. Never approve a PR, enable auto-merge or merge a PR.

The [maintainer workflows](DELIVERY.md#maintainer-workflows) are optional.
Contributors can use their own tools and do not need project access.

## Design Principles

These come before everything else. Every change is judged against them.

**Write code that is simple, clear, well-factored, DRY, performant, elegant, beautiful, easy to understand, correct, and idiomatic.** A reader should grasp the intent without effort. If a change makes the code harder to read, the change is wrong, even if it's faster or shorter. If two designs are correct, pick the one that's easier to delete.

**Make invalid states unrepresentable in the type system.** When the compiler can prove a contract, no test, comment, or convention has to. Prefer:
- Distinct types for distinct concepts (`TimerRequest` vs `Trigger`) over flag fields and "set this when X" rules.
- Restricted constructors (`pub(in crate::foo)`) over public ones with documented preconditions.
- Sum types (`enum`) over `Option<T>` plus a separate boolean.
- Newtypes over raw primitives at API boundaries when the primitive carries semantic meaning the type system can capture.

If a bug class can be made uncompilable, do that instead of writing a runtime check.

**Delete more than you add.** Every change should leave the codebase smaller, simpler, or both — measured by lines, types, indirections, or cognitive load. If you must add code, look first for duplication you can fold, abstractions that no longer pay rent, dead branches, and stale comments. The end-state diff should net negative whenever the task allows. Each added line must be inherent to the problem, not incidental to the solution. Bloat compounds; aggressively prune. The bar applies per change, and line count is not the only axis: a fold that buys line savings with generic machinery (GATs, trait plumbing, flag parameters) is not a simplification — plain duplicated arms are often the better reading.

**Identify, document, and enforce invariants.** For every load-bearing piece of state:
1. Name the invariant.
2. Write it down — preferably as a doc comment near the type or function that owns it.
3. Enforce it in the type system if you can; otherwise enforce it with an assertion at the boundary that establishes it.
4. Cover it with a property test. Example tests catch the path you thought of; property tests catch the corners.

If you can't name the invariant, you don't yet understand the code well enough to change it.

**Leave the codebase better than you found it.** Drive-by simplifications are encouraged when they're scoped to the area you're already touching. Don't sprawl — but don't walk past obvious cleanup either.

## Definition of Done

No change is complete until every line below holds. These are acts, not
aspirations — perform each one; do not merely agree with it:

1. `cargo clippy` and `cargo clippy --tests` — zero warnings. `cargo doc` —
   zero warnings. `cargo +nightly fmt`; stable `cargo fmt --check` must also
   pass.
2. `cargo nextest run <filter> 2>&1 | tee /tmp/test_output.log` — re-running
   slow suites is expensive; grep the file, not the pipe.
3. Every new or converted test was proved falsifiable once: inject the
   failure, watch it go red, revert.
4. Every deleted test names its surviving stronger test in the commit message.
5. Everything the change replaces is gone — code, tests, config fields, doc
   vocabulary (see Redesign hygiene). "The new thing works" is half done.
6. Any defect fixed or convention applied was swept repo-wide by grep and
   applied to structural twins (message/timer, memory/Cassandra) together —
   a partial sweep is drift; finish it or record where and why it stopped.
7. Every claim written this session — doc cross-reference, "covered by" note,
   exemplar path, metric motivating the change — was verified to resolve, not
   recalled from memory. Re-measure headline numbers before acting on them;
   measurement artifacts (file moves, reclassified lines) masquerade as signal.
8. The diff is net-negative, or each addition is individually justified as
   inherent to the problem.

## Critical Rules

**Error Handling:**

- Never use `expect`, `unwrap`, `panic`, or `ok()` - forbidden by lints
- Propagate errors with `?` unless explicitly authorized to swallow
- Use `thiserror` for structured errors; box only when Clippy warns

**Memory:**

- **Never leak memory.** `std::mem::forget`, `Box::leak`, and `ManuallyDrop`
  without an explicit reclamation path are forbidden. If a test or
  production path needs to simulate "Drop never ran" (e.g. crash
  simulation), reproduce the on-disk / on-wire state directly — open the
  underlying store and seed it without going through the type whose Drop
  would clean up. Forgetting is never the shortcut.
- **No unbounded keyed RAM.** Operating assumptions: partitions owned for
  weeks, ~6 collections per key, 100M keys per instance, total in-memory
  budget ≈ 1 GiB (about the fjall block cache). Any in-memory structure keyed
  by user key or collection must have a fixed capacity bound — at that scale
  even ~100 bytes per key×collection is 10–60 GiB. Acceptable homes for keyed
  state: fjall (RAM = block cache + memtables; data spills to the
  assignment's keyspace on disk) and a capacity-bounded `quick_cache`. An
  insert-only `scc` map/set keyed by key or collection is a defect regardless
  of entry size. The former in-RAM `MarkerMemo` checked set was this bug;
  `MarkerCheckSet` is its disk-backed fix. Every in-memory map
  names its removal path; self-draining maps (removed on settle/fire) are
  fine but still need the drain named.

**Allocation (tiger style / data-oriented — https://tigerstyle.dev/):**

Tiger style and data-oriented design agree: minimize allocation, and never
*pessimize* a path whose size you know.

- **No hot-path allocation that isn't upfront and bounded.** A steady-state
  path (per message, per timer fire, per event, per cell) must not allocate a
  buffer whose size is discovered at runtime and grown to "whatever's needed."
  Bound it, size it once to its known cardinality (`Vec::with_capacity`,
  `smallvec`), and never let it reallocate.
- **`with_capacity` excuses the sizing, never the allocation.** A per-call heap
  allocation on a steady-state path is the defect itself, however well it is
  bounded. Pick the buffer by what is known about the size:
  - **Compile-time constant** → stack array (`[u8; N]`). A heap `Vec` for a
    fixed-size key or frame is never acceptable (the fjall index-key builders
    once did exactly this by copying a sibling).
  - **Runtime-varying, but almost always ≤ some small N** → `SmallVec<[T; N]>`
    with N sized to the common case: the steady state stays on the stack and
    only the rare outlier pays for a heap spill. This is what `smallvec` is
    *for* — using it as a resizable `Vec` with extra steps misses the point.
  - **Genuinely unbounded or large runtime cardinality** → `Vec::with_capacity`
    sized once; heap is unavoidable there anyway.
- **Never add a *gratuitous* allocation to satisfy the borrow checker or the
  compiler.** When a `.map(|x| ...)` closure trips a higher-ranked-lifetime
  error, reach for a **function item** (`.map(Type::method)`), an index, or a
  borrow before you reach for a scratch `Vec`. (See `BatchUnit::weight` mapped
  as a fn item into `chunk_boundaries` in `src/cassandra/mod.rs` — the
  batch-packing boundary iterator needs **no** `Vec<u64>` scratch.)
- **No amortized / cached resize buffers** ("allowed to grow to the max size
  ever seen") on the hot path. If a reusable scratch buffer is truly
  unavoidable, allocate it once at construction with a fixed bound and reuse it
  — never amortize-grow it per call.
- **The caller controls boxing, except for a future that many layers move.**
  A caller can compose other futures first and then box the whole composition
  once. When `clippy::large_futures` fires at a call site, box at that call
  site: a test, an example, or a client binding. A future is not boxed just
  because it is large.
- **Box a large future that many layers hold.** Each async layer that awaits
  a future contains it, and can copy it on the stack when it moves or polls
  it. A large leaf future under dozens of layers then costs dozens of
  memcpys of its size. A stack overflow at Tokio's default worker stack is
  the usual sign. Do not raise the stack size. Box the leaf future once, at
  the innermost place that creates it. The layers above then move a pointer.
  The held flush in `flush_all` (`src/batch/attempt.rs`) is the exemplar.
  Measure the future sizes with `-Zprint-type-sizes` before you box.
- A release build runs on Tokio's default worker stack of 2 MiB. A debug
  build copies more, so `.cargo/config.toml` gives it 8 MiB. Raise that
  value only after you box each large future that many layers hold.
- Production library code uses `Box::pin` for no other reason than these two:
  to move a polled future or stream, or to box a future that many layers
  hold. The `cassandra_queries!` macro boxes its concurrent statement
  preparation, which runs only at store construction.
- **Simplicity is not sacrificed for this.** The design principles above still
  win: prefer the reading that's clearest. Zero-alloc and simple are usually
  *not* in conflict — the fn-item fix above removed an allocation *and* a line.
  When they genuinely do conflict, keep it simple and leave a comment naming the
  allocation; do not contort the code — manual stack buffers, `unsafe`, lifetime
  gymnastics — to shave a bounded, upfront `Vec`. A `Vec → SmallVec` swap is
  **not** such a contortion: it is the idiomatic tool for a known-small size, so
  this clause never shields a `Vec` where a `SmallVec` fits.

**Code Quality:**

- Lint/doc/fmt gates live in Definition of Done — zero warnings tolerated
- Never suppress warnings with `#[allow(...)]` without permission
- Never introduce `dyn` (trait objects, `Box<dyn ...>`, `&dyn ...`) without permission - prefer generics and associated types

**Redesign hygiene:**

When a design is replaced, remove *all* of it in the same change — half-deleted
designs are where bloat and bug re-introduction live:

- Sweep the old design's vocabulary from every doc comment. A stale doc is
  worse than noise: one can instruct a reader to re-introduce a fixed bug class
  (a leftover doc describing the abandoned `unschedule_all` did exactly that).
- Code whose only caller is its own test is dead — delete both together. Watch
  for conversion/serde bridges (`TryFrom<iN>`, serde derives) kept alive by a
  self-referential round-trip test; move any wire-discriminant pins that test
  provided into a frozen-bytes test first, then delete.
- Struct fields threaded through configs/contexts but only read at construction
  are residue from a superseded design — remove them end-to-end.
- Don't build surface ahead of a caller. A zero-caller, zero-test durable-write
  path is the worst of both worlds: delete it, or make it an owner-confirmed,
  tested feature — never leave it as-is.

**JSON codec isolation:**

- `serde_json`, `simd_json`, and the `json!` macro are **banned** in all production code outside `src/codec/`
- Tests may use `serde_json::Value` as a concrete payload type — that is fine
- Any `use serde_json` or `use simd_json` import in non-test, non-codec production code is a bug

**Debugging Discipline:**

- Never claim "found the issue" without rigorous proof
- Evidence first (logs, tests, reproducible behavior) → hypothesis → test → verify

**Documentation:**

- **All written text for this project must conform to ASD-STE100
  (Simplified Technical English). No written text is exempt.** This rule
  applies to documentation, comments, READMEs, plans, issues, reviews, chat
  responses, commit messages, PR text, and user-facing text. Apply these
  primary STE rules:
  - Use the active voice. Write instructions in the imperative.
  - Write short sentences. Use 20 words or fewer for instructions. Use 25
    words or fewer for descriptions.
  - Write one instruction per sentence. Keep one topic per paragraph. Use a
    maximum of six sentences in each paragraph.
  - Use a word with only one meaning. Use the same word for the same thing.
  - Use simple verb tenses. Do not use an "-ing" form as a verb when a simple
    tense is correct.
  - Do not use a noun cluster of more than three nouns.
  - Use approved technical names and technical verbs consistently.
- Write doc comments for a reader unfamiliar with the codebase: help them
  navigate the concept. Lead with what the reader needs — what the thing is,
  how to use it, what guarantee it gives — not the internal mechanism.
- **Short declarative sentences, one idea each.** The banned shape is the
  six-line sentence that chains clauses with dashes and nests parentheticals
  three deep. At most one parenthetical aside per comment, never nested; a
  sentence that needs a second dash or parenthesis gets split instead.
- **Never argue with an imagined reviewer.** "X rather than Y (which would
  break Z), mirroring W" is design-review prose. State what the code does and
  the invariant it upholds. Mention a rejected alternative only when a
  maintainer would plausibly reintroduce it, as its own plain sentence: "Do
  not swap in fresh stores here: mock read-your-writes depends on sharing."
- **No invented compound jargon.** Ad-hoc hyphenated noun chains
  ("incoherent-backend bug", "reads-your-writes bundle",
  "unreachable-by-construction") compress meaning the reader does not yet
  have; spell the idea out in ordinary words. Established terms that name one
  precise mechanism (last-write-wins, read-your-writes as a consistency level)
  keep their standard form.
- **Read-aloud test:** a comment you cannot read aloud in one breath, or that
  a colleague could not paraphrase back after one hearing, gets rewritten
  before it lands.
- Docs address the future reader, never the current conversation: no
  review-response prose, no "the reviewer/advisor said", no phrasing copied
  from scratch plans or design docs. Restate the invariant in the code's own
  words — a doc whose referent is an ephemeral plan rots the day the plan does.
- Capture the key concepts and, whenever applicable, **state the invariant** —
  but at the type or function that owns it, **once**. Don't restate the same
  invariant across related items; reference the owning type instead.
- Be concise. No walls of text, no verbosity, and no examples that don't earn
  their place (a stub that only shows syntax, or a comment that restates the
  prose above it, adds nothing). Bad or needless docs **hurt** readability —
  prefer fewer, sharper words over more.
- **Never cite a plan's or spec's section number, phase number, or ordinal
  (`§2.7`, "Phase 4", "(O8)", "finding #3") in durable docs** — code doc
  comments, AGENTS.md, TESTING.md, PR/commit text. Plans live in gitignored
  scratch (`docs/`, `specs/`); the number is meaningless to a reader without
  that file and goes stale when the plan is renumbered or deleted. Name the
  concept instead, or link a durable symbol (`[`CollectionDef`]`). Stable
  cross-references to invariants/findings **documented in AGENTS.md itself**
  are valid because those references remain in a durable document.

**Style:**

- Structure function bodies as logical paragraphs. Keep statements for one
  operation together. Add a blank line before a new concept or operation.
- Prefer `use` statements over fully qualified prefixes
- Methods without `self` should be functions (except `new` and similar)
- Ask before large structural changes
- Default to `pub(crate)`/`pub(super)`; make something `pub` only as a
  deliberate downstream-API decision. Blanket `pub` freezes internals into the
  supported surface and silences rustc's dead-code lint.
- When a proposed simplification is examined and rejected, record the ruling in
  one sentence at the site (e.g. "exists for type-parameter compression") so
  the next pass doesn't re-litigate it. The converse also holds: a trait layer
  with a single impl is not thereby dead — confirm no planned work depends on
  it before collapsing.
- Keep trait constraints as local as possible. If a constraint can sit on a
  function instead of a struct, put it on the function. Include only the
  constraints that function actually needs — not a superset for the whole
  type. The struct should compile and be usable without the bound unless
  every reachable method requires it.
- Avoid overused idioms and vague metaphor-filler in prose, comments, docs,
  commit/PR text, and chat — they read as LLM boilerplate and carry no
  information. Banned as decoration: "pin"/"pin down", "altitude"/"at a high
  altitude", "zoom in/out", "double-click", "north star", "surface area",
  "lean into", "first-class citizen", "load-bearing" as a throwaway, and the
  like. Say the concrete thing instead ("decide X", "at a high level",
  "the public API"). This governs *decorative* usage only: a word that names
  a precise mechanism with a concrete referent keeps its meaning — the
  probe-and-**pin** source commitment in the reader design is a real
  operation, not filler, and stays.

**Git:**

- Never add self-attribution to branch names, commits, PR titles, PR descriptions, or code comments.
- Use conventional commits for commit titles and PR titles (e.g., `fix:`, `feat:`, `docs:`, `refactor:`).
- **Do not mark a change as breaking.** Prosody is before 1.0, and release-please makes a `!` title a 1.0.0 release. Do not put `!` or a `BREAKING CHANGE:` footer in a commit or PR. When users must change their code, add a `## Breaking changes` section after `## Summary` in the PR. In it, list each change that users must make.
- PR titles and descriptions are written for a reader who is **not** intimately familiar with the project. Be readable, well written, and well styled. Lead with what changed and why; assume nothing about the reader's session context.
- **Never hard-wrap paragraphs in GitHub PR descriptions, PR comments, or issue text.** GitHub renders literal newlines, so a paragraph wrapped at 80 columns displays as ragged broken lines instead of flowing to the layout. Each prose paragraph is one single line; blank lines separate paragraphs. (Column-wrapping stays correct where it belongs: code, commit message bodies, and markdown files read in editors.)
- **PR descriptions never include a test plan or a list of verification steps.** Reviewers don't need a checklist of what you ran — they need to understand what changed and why. Test coverage belongs in the tests themselves.
- **Never run `git reset` or `git checkout` that would destroy uncommitted or committed changes without explicit human permission.** This includes `git reset --hard`, `git checkout -- <path>`, and switching branches over a dirty working tree. Prefer `git stash`, an explicit commit, or `git restore --staged <path>` when the goal is just to unstage. Read-only git commands (`status`, `diff`, `log`) are always fine.

## Code Organization

**Maximum file size: 500 lines.** A file that exceeds it is subdivided into
modules. Split along a seam the code already has — a group of methods serving
one concern, a type and its impls, a family of related free functions — and
give each module a doc comment naming what it owns. Re-export from the parent
`mod.rs` so the split is invisible to callers and no import churns. A split
that only balances line counts, cutting a coherent unit in half, is worse than
the long file; find the real seam.

**Prefer one-word module names.** `config`, `wiring`, `handler`, `poll`,
`settle`, `modes`. A name that needs two words usually means one of two things:
the module owns more than one concern and should be split, or the name restates
its parent's path (`consumer::kafka_observer` says Kafka twice — inside
`consumer`, it is `observer`). Rename the concept until one word carries it.
A compound name is right only when the compound *is* the domain term:
`first_write`, `low_latency`, `event_context`.

**Order within files (topological by dependencies):**

1. Constants → Statics → Types → Implementations → Functions → Errors (bottom)

```rust
const MAX_RETRIES: usize = 3;
static CONFIG: LazyLock<Config> = LazyLock::new(Config::default);

pub struct Manager {
    /* ... */
}
impl Manager { /* ... */ }
pub fn helper_fn() { /* ... */ }

#[derive(Debug, Error)]
pub enum ManagerError { /* ... */ }
```

## Error Classification

Classify errors through the `ClassifyError` trait and its `ErrorCategory` in
`src/error/mod.rs`:

- `Transient` — retry with backoff.
- `Permanent` — a message-level rejection; do not retry.
- `Terminal` — the client is unusable and must shut down.

Implement the trait; never invent a parallel classification. The settle
boundary's posture toward each category is documented in Architecture.

## Testing

**Before writing or modifying any test, read TESTING.md** — the
property-test idiom catalog, invariant shapes, exemplar files, shared
scaffolding homes, and how to run the suites live there, and tests written
without it reinvent harnesses the catalog already provides. The rules
below are the non-negotiables.

**Organization:** Integration (`tests/`), unit and property tests in
sibling modules next to the code they check. Default to a sibling
`tests.rs` (or `foo/tests.rs`), declared as `#[cfg(test)] mod tests;`.
Inline `#[cfg(test)] mod tests { ... }` blocks are acceptable only for a
handful of tiny tests on a small file.

**Drive tests by invariants, not by paths — and prefer few broad property
tests over many narrow example tests.** Name the invariant (round-trip,
parity, monotonicity, idempotence, crash-recovery equivalence, oracle
correctness) and write the property test that proves it over a realistic
generator: random operation sequences, interleavings, and boundary values,
not happy-path toys. One such property subsumes dozens of example tests
and keeps finding bugs as the code evolves; a property over toy inputs is
just a slow example test. About to write a third example test for the same
function? Write the generalizing property instead, and fold existing
example clusters into a property when you're already touching their
module. Example tests are for invariants too narrow to generalize, or as
fast smokes alongside the property. Copy the idioms cataloged in
TESTING.md (trace + model oracle, backend-generic suite runners, crash
simulation, explicit shrinking) rather than inventing new harnesses.

**A test must be able to fail.** The false-pass idioms are cataloged in
TESTING.md — `else { return; }` setup guards, discarded `Option<()>` bodies,
tautological asserts, detectors unreachable by construction, properties that
never call their subject. When writing or converting a test, prove it can go
red once: inject the failure, watch it fail, revert.

**Never delete a test without naming, in the commit, the surviving test that
covers the same invariant at least as strongly** — and when a new property
subsumes an example cluster, prune the examples in the same change.

**Root-cause every property-test failure — no exceptions.** A failing
property or quickcheck run is evidence of a bug (in the code or in the
test's design), never noise to re-run away: a passing re-run proves
nothing, because the failing input or schedule may simply not recur.
Extract the reproducer — the shrunk input when the property has one; the
failure message plus its mechanism when it doesn't (a `fn(())` repetition
harness has nothing to shrink) — and turn it into a deterministic test at
the lowest layer that can express it, preferring paused time
(`start_paused(true)`) or manually driven dispatch over wall-clock waits.
Only then decide whether the fix belongs in the code or the test, and
land the reproducer as the regression pin.

**Iteration counts come from the environment — never hardcoded:**
`QUICKCHECK_TESTS` for in-memory property tests (quickcheck reads it
automatically), `INTEGRATION_TESTS` for property tests against live
backends. CI cranks these up; dev loops stay fast.

**Never use `sleep` except for backpressure simulation.** Wait on
channels, `Notify`, or `select!` with a deadline — the deadline is a
hang-guard, never the assertion. Patterns in TESTING.md.

**Use `assert` or `color_eyre::Result` with `?` in tests — never
`expect`/`unwrap`, never swallow errors.**

## API Design

**Traits:** Keep generic with associated types; use type erasure only for FFI (JS/Python/Ruby/C#)

**Monomorphize dispatch — never close it over an enum.** When a component
varies by backend, bind it through a generic parameter or an associated
type. Each instantiation then compiles against its concrete stores. The
anti-pattern is the closed dispatch enum: one variant per backend, a `match`
in every operation. Every new operation must repeat the match, and the arms
duplicate what monomorphization writes for free. One rewrite of such an enum
family into generics deleted ~500 lines. Select the backend once, at the
construction boundary. From there the choice travels as a type. The erased
FFI layer is the only sanctioned home for runtime dispatch (see the Traits
line above).

**Compress type parameters behind one bundle trait.** When several
cooperating generics thread through every signature, package them as one
trait with associated types. Structs and functions then name a single `B`
instead of an `<O, I, C>` family. `StateBackend` (`src/state/backend.rs`) is
the exemplar and documents the ruling. Apply this wherever a signature
accumulates generic parameters.

**Every public API must stay FFI-exposable.** Prosody's public surface is
**cross-language**: the sibling clients `prosody-{js,py,rb,cs}` wrap a
*published* `prosody` through type erasure (napi / pyo3 / magnus / C-ABI). Treat
every `pub` type or method a client could call — for *any* feature, not just
keyed state — as a potential binding target. When you add or change public API,
confirm the shape can be exposed to all four clients before landing it:
- Return types must be expressible across the boundary — a simple owned value, a
  `Result` with a structured `thiserror` error, or a plain C-like enum
  (`StoreOutcome`), never an exotic generic or borrow in return position that
  can't be materialized at a concrete instantiation.
- `async` and sync are **both** fine: every client bridges the tokio runtime
  (napi async, `pyo3-async-runtimes`, tokio rt in cs/rb). A sync-infallible
  method is the easiest shape; an `async fn -> Result<_, E>` is the established
  one — mirror an existing exposed sibling.
- The clients consume a released crate version, so nothing reaches them
  automatically. The bar is **not foreclosing** exposure: grep `~/code/prosody-*`
  for the existing binding pattern and check the new shape survives
  napi/pyo3/magnus/C-ABI.

**Configuration:** Use `#[derive(Builder, Validate)]`, mark builders with `#[must_use]`

```rust
#[derive(Builder, Clone, Debug, Validate)]
pub struct Configuration {
    #[validate(length(min = 1_u64))]
    bootstrap_servers: Vec<String>,

    #[validate(range(min = 1, max = 10000))]
    max_concurrency: usize,
}
```

A `Validate` derive with zero rules is a false promise. Every field that can
express a degenerate value (zero, a sub-unit duration truncating to zero) either
gets a validation rule or the consuming code must provably tolerate it — the
retry-jitter panic (`random_range(0..0)` on a sub-ms base delay) shipped exactly
this way.

## Architecture

**Consumer:** Hierarchical (Consumer → PartitionManager → KeyManager)

- Partition-level parallelism with per-key ordering
- Cross-key concurrency, capacity-based backpressure

**Queries** run concurrently with ingestion for the same key. Each read observes committed state under the configured commit mode.
A query can populate the local Fjall cache. A late fill must never replace a newer commit.

**Middleware composition — memorize this, it is easy to invert:**

`some_mw.layer(x)` adds `x` as the new **OUTERMOST** layer (it builds
`ComposedMiddleware(outer=x, inner=self)`; `with_provider` nests as
`outer.with_provider(inner.with_provider(base))`). `into_provider(handler)`
terminates the chain with the leaf handler as the **INNERMOST** component.

- **The leaf handler is INNERMOST. Retry is OUTERMOST.** Request phase runs
  OUTER→INNER (retry first, leaf handler last); response phase unwinds INNER→OUTER.
- The block built by `build_common_middleware`
  (`telemetry.layer(timeout).layer(scheduler).layer(cancellation).layer(dedup)`)
  is the **innermost** block, directly outside the leaf handler. It carries every
  cross-mode concern — including the mandatory `dedup` filter — so modes
  layer only their mode-specific middleware OUTSIDE it. Within the block
  OUTER→INNER is
  `dedup → cancellation → scheduler → timeout → telemetry → leaf handler`.
- Pipeline stack OUTERMOST→INNERMOST:
  `retry → message_defer → timer_defer → monopolization →
  dedup → (cancellation → scheduler → timeout → telemetry) → leaf handler`.
  The leaf handler (`LeafHandler`) calls the handler and ends each attempt,
  inside retry. The handler's context holds its sends and its application
  timer calls. After a successful call, phase 1 runs these steps together:
  it stages keyed state, runs the pre-flush or the flush of each batch
  object, and flushes the held work. Phase 2 flushes the pre-flushed objects
  only when every step of phase 1 succeeded. `crate::batch` owns these rules.

**Only the stage of the keyed-state durability sequence runs in the stack.**
The rest runs once after the stack returns, owned by the `settle` boundary in
`src/consumer/middleware/settle/mod.rs` (called from the blanket
`FallibleEventHandler → EventHandler` impl; `retry` routes its final outcome
through the same `settle`/`abandon`). Whether a dispatch settles the event at
all is a pure function of the stack's final result: the crate-internal
`Settlement` classification (`SettlementHandler::settlement`, one explicit
impl per framework wrapper, the leaf handler minted at `into_provider`
hardcoding `Final`) decides `Final` vs `Bypassed` before the error category is
consulted; the message commit marker is read from the session's event identity
(`message_marker()` — the message `EventRef`'s dedup id, or the
deferred-reload's last-wins identity override), never deposited by middleware.
The leaf stages cells at the end of each successful attempt. The boundary promotes them, records the message dedup id, and commits the source.

After the commit, the leaf's `after_commit` calls `post_flush` of each batch object. A failed attempt aborts each object that did not flush.
A rejected stage fails the attempt as `Permanent` when a batch object ran its pre-flush, when the attempt is a run of two or more calls, or when it sends transactionally. A stage that shutdown stops fails it as `Terminal`.
Settle records the session's dedup id and the later ids that the stage names, so it records the same ids as admission.
Read `StateLifecycle::stage_attempt`, `batch::attempt`, `settle`, `Staged::promote`, and `PartitionStateManager::admit` before changes to this sequence.

**Checkpoints.** "Checkpoint" is the internal name of one `commit()` call. User text says "commit". The call is `collection.commit()` for one collection, or `context.commit()` for the whole attempt.
It holds the session gate and gives its permit to the attempt gate.
The leaf moves the held work out, flushes it, and runs both batch phases on the objects used so far. So no later flush sends or applies that work again.

Then the checkpoint stages and promotes under a new stage id. Its Committed row never names the current event.
Its steps run on their own task, so a dropped checkpoint cancels only its wait. The end of the event stops the steps at their next await.
A failed flush fails the checkpoint and the attempt. A checkpoint waits for each running batch access, and the flushed objects retire.
On a transactional input, the serve of a whole commit sends the held sends in an open Kafka transaction. The checkpoint takes it, saves its decision, promotes, and commits it. The decision names only the earlier calls of the run.
A call that returns before that decision fails its attempt. A whole commit that aborts its transaction before the decision also fails the attempt, even when the handler ignores its error. So no call settles without its sends.
A collection commit with held sends on a transactional input fails as `Transient`. A failure after the decision gives the event to recovery, and each later commit of the call fails as `Terminated`.
Every path takes locks in one order: the access lock of a batch object first, then the session gate. A checkpoint takes the access locks before the session gate. Its serve releases them after it takes the objects.

**Answers.** The respond layer sits inside the leaf. An `Ok` call of a requesting message holds its answer beside the sends of the call. The flush that applies the work of the call delivers it.
A failed checkpoint still delivers the answers of `Ok` calls. A split run drops its held answers, counts each as `stopped`, and its replay answers again.
The discard of a failed call drops only the answers of that call. The answers of the earlier calls of the run stay.

**Group flushes.** A definition whose batch implements `Merge` can have a `max_wait`. Its objects from different keys join one group, which a merger forms.
The merger merges each object into one group object, and flushes the group once. A typed object merges at its join. A client object merges in the first step of the group.
A merger never merges a group past the `max_size` or the `max_messages` of the definition, and an object at a limit flushes alone.

One canceller covers each group of a merger: the factory, the merges, each group step, and the group abort.
A group failure never fails a member. The member gets its object back and runs its steps alone.
A member starts phase 2 only after each group of its pre-flushed objects answered. Failure demand and a checkpoint never join a group.
"Merger" is an internal name. Public docs, errors, logs, and spans say "group".

**Phase time.** Handler time ends when the handler call returns. The handler timeout cancels only a handler call.
Telemetry, the scheduler, and monopolization detection count only handler time.

**Cancel signal.** The cancel signal fires at the handler deadline, or at the phase start plus the floor, whichever is later. The floor is the least time that the phases get from their start.
In a high-level subscription, the floor is the flush budget. It also includes the longest `max_wait` when the objects can join a group.
A leaf without batches has a floor of zero. Mergers close after the consumer stops.

**Language clients.** A language client uses one erased batch, `ClientBatch` in `crate::batch::erased`. A binding reaches the client object only through an `ErasedLease`, for one scope of the client.
A lease holds the access lock, so a checkpoint waits for it. The binding refuses a checkpoint inside its own scope, and closes its client reference when the scope ends.
The erased batch, the erased context, and the erased client are the only places that use `dyn` for batches.
Every call into client code returns a future. A group merges its members through the client in its first step, and reads sizes asynchronously.
Core runs each client factory on a task of its own, so a dropped access never leaks the object that the factory returns.
Each erased definition has a name, which errors, logs, and spans use in place of `ClientBatch`.
Core fails an attempt as `Transient` when its client object lacks a method, and logs the first such object of a definition at error.
A client object that Rust drops while it holds work that no successful flush covers runs its abort on a detached task. A group holds each member's object until the group ends.

**Direct writes.** Direct mode, framework timers, `client.send`, and the timer calls of a hook write immediately, with no hold. A send from a hook fails as `Terminated`.

The collection's `Committed` row supplies positive evidence. It certifies a `Staged` row only through the attempt identity.
Each attempt makes its own stage id. A reader accepts a provisional cell only when the certified `Staged` row lists it.
The promote writes evidence before cell changes. Each stage chunk writes its discovery row atomically with its cells.

Admission runs before the key's first dispatch. It resolves residue and retires committed sources.
Before it restores a stage, it writes again the Committed row that it read, or deletes the row when it read none. This newer write hides the evidence of a promote that becomes visible late.
The disk-backed check set records complete admission. A failed stage, a restore, an abandoned event, and a promote that shutdown stops remove that proof.
Permanent admission errors receive local repair and do not block dispatch.
A permanent stage rejection restores the touched collections before the source commits.
Promote retries every failure until it succeeds or shutdown stops it.
A fully rejected event records no dedup id.
No new event arms a `StateRecovery` timer. An old timer runs admission and commits its trigger.

**Runs.** A key with a backlog can process up to `max_run_length` queued messages as one run.
A run is one attempt with one session, one stage, and one settle.
Each message of the run gets its own handler call, and each call reads what the earlier calls wrote.
`max_run_length` 1 dispatches every message alone.
The dedup filter folds the calls of a run in `deduplication/run.rs`.
One `settle` resolves a single event and a run that ended, through the source shapes `One` and `Many` in `settle/sources.rs`.

**Run storage.** The Staged and Committed rows of a run carry the dedup ids of messages 2 to N in `run_dedup_ids`. Admission records each id.
A partition that can run writes timer segment version V5. The segment bootstrap never lowers a stored version.

**Run ends.** Each cause of `SplitCause` in `src/consumer/middleware/run/mod.rs` splits a run, and each message then processes again, alone.
Each cause of `Cut` in that file cuts a run. The calls before a cut settle. The rest starts as a new run or a single message, and a drain drops it.

A failed call 1 splits the run. For a failed call k of 2 or more, the fold asks the leaf to discard call k.
The discard drops the held sends, answers, and timer calls of call k since its last commit, and the call layer of its keyed state.
The leaf refuses when a current batch object can hold work of call k, or when a commit of the attempt failed. A batch object has no undo for one call.
After a discard, calls 1 to k − 1 end the attempt and settle (`Stop::Failed`). Without one, nothing settles (`RunOutcome::Rerun`), and messages 1 to k − 1 run again as a shorter run.
Either way, message k then processes alone, and the rest starts as a new run. A terminal error or shutdown abandons the run, and settles no prefix.
The result of a discarded call gets `after_abort` after the commit hooks of the calls that settle.

Monopolization detection checks a run once, at its start. A key over the threshold splits the run, and Prosody then checks each message alone.
The dispatch of the run, not the retry layer, logs a run that a terminal error abandons.
The dispatch uses the message abort alert of the outermost retry layer, so a run and a single message alert once for each partition.

**Run checkpoints.** Checkpoints and `rollback()` work in a run. The dirty buffer has a base layer and a call layer.
The first call writes the base. Each later call writes the call layer, which folds into the base before the next call. A rollback discards only the call layer.
A whole checkpoint at message k also settles messages 1 to k − 1. Its Committed row names them.
The checkpoint records each dedup id that no earlier checkpoint of the run recorded.
Only a run opens the call layer, because only a run makes its dedup ids. A split then filters them, and processes the rest again on the committed writes.

**No WAL.** Durable state consists of provisional cells and collection commit evidence.
The shared in-memory `DirtyStore` is never a recovery source. Fjall holds the committed-value cache and admission checks.
Store operations retry transient and terminal failures.
A permanent rejection skips only a stage, a restore, or a best-effort dedup record.
Promote and the dedup record of a success retry every failure. Shutdown can stop the sequence.

Two residual order facts govern middleware placement:
  - `retry` stays OUTERMOST so each attempt is a fresh dispatch, isolated by
    the `next_attempt` verb between attempts. Its `reset` transition does
    three things under one permit of the session gate. It restores the failed
    attempt's stage, discards its dirty overlay, and starts a new attempt. A
    handle of an earlier attempt fails `Terminated` instead of joining the
    next attempt's transaction. A handle from the handler's context fails
    once its call returns. A handle from a middleware's context works until
    the state closes. `ReadUncommitted` writes of a failed attempt stay.
  - The dedup filter sits INSIDE message-defer so a deferred reload's
    duplicate check sees the reload identity override. `dedup` is a stateless
    duplicate **filter** over the boundary-readable message marker; the settle
    boundary records it — the `Settlement` classification decides whether a
    dispatch settles the event at all. (`monopolization` is state-agnostic;
    its position is immaterial.)

**Timer System:** Slab-based time partitioning (TimerManager → Store + Scheduler + SlabLoader)

- Persistent storage via `TriggerStore` trait (Cassandra/Memory)
- In-memory scheduler with background preloading

**Concurrency invariants — load-bearing for correctness:**

- **One handler per key, system-wide.** `KeyManager` ensures at most one message or timer handler for a given key is executing anywhere in the cluster at any moment. This is enforced by Kafka partition ownership (one consumer group member owns each partition) plus in-process per-key serialization. Never design for concurrent writers on the same key — that scenario cannot occur.
- **Zero or one `PartitionManager` per Kafka partition, system-wide.** Kafka's partition assignment guarantees at most one consumer group member holds a partition at a time; the `PartitionManager` is the single owner of both the message stream and the timers that hang off that partition. Timer storage is scoped to the partition's segment; no two `PartitionManager`s for the same partition can be live simultaneously.

These invariants are why LWTs, distributed locks, and optimistic concurrency are never needed for per-key or per-partition state. The framework provides the exclusivity; code inside it can assume it.

## Cassandra

**CRITICAL Anti-Patterns - NEVER USE:**

1. **ALLOW FILTERING** - Full table scans destroy cluster
2. **Secondary Indices** - Coordinator bottlenecks
3. **Materialized Views** - Breaks under write load
4. **LWTs (Lightweight Transactions / `IF [NOT] EXISTS` / `IF <cond>`)** - Paxos round-trips serialize all writes to a partition; latency and contention scale catastrophically. Sole authorized exception: the descriptor-identity first-use registration (`INSERT … IF NOT EXISTS` in `src/state/cassandra/identity.rs`) — once per collection per group, never on the hot path. Do not "fix" it, and do not cite it to justify a new one.
5. **`USING TIMESTAMP` / manually-set write timestamps** - The session installs a `MonotonicTimestampGenerator` (`cassandra/mod.rs`), so the **driver** stamps every write client-side. Because one handler per key and one `PartitionManager` per partition mean all writes to a partition flow through that single session, those timestamps increase monotonically in issue order — which is exactly what makes last-write-wins lost-write-free. Setting the timestamp by hand (`USING TIMESTAMP`, a per-statement timestamp override, any client-supplied value) bypasses the generator and lets a later write silently lose to an earlier one — a lost write with no error. Never set it; let the generator stamp every write.

**Instead:** Proper partition keys, clustering columns for ranges, `Option<T>` for NULLs (filter in code). For "insert-if-new" semantics, prefer idempotent writes or app-level coordination over LWTs.

**Batching:** When multiple statements target the **same partition (same row key)**, group them into an `UNLOGGED BATCH` whenever possible. Same-partition unlogged batches are atomic on the replica and execute as a single mutation, eliminating extra coordinator round-trips. Never use `LOGGED BATCH` for performance reasons, and never batch across partitions to "reduce round-trips" — that's an anti-pattern that overloads the coordinator.

**Tombstones:** each row tombstone and each range marker that a read crosses
counts toward `tombstone_warn_threshold` and `tombstone_failure_threshold`.
Past the failure threshold, Cassandra aborts the read. Delete the widest range
that you can prove is dead. Use this order of preference:

1. Write no tombstone. Overwrite in place, as the timer `state` column does.
2. Delete the partition. Only a partition delete lets a read skip older
   SSTables.
3. Delete a clustering range in which every row is dead now. Prefer an open
   prefix (`< watermark`). A newer, wider prefix shadows the older ones, so a
   read counts only two markers. The gap deletes in
   `src/state/cassandra/cell/queries.rs` follow this rule.
4. Delete one row only when you know of no wider dead range. A range around
   one row costs two markers, which is more than one row tombstone.

Choose a clustering order that keeps dead rows next to each other. No range
can cover dead rows that sit between live rows. A range removes the covered
tombstones from the read count at once. The read cost falls only after
compaction. Later inserts into the range survive, because a range tombstone
removes only writes with an older timestamp.

**Bind persisted types directly via their scylla serdes.** Pass persisted types to the driver through their `SerializeValue`/`DeserializeValue` impls; never hand-convert to a driver primitive (`i8`/`i16`/etc.) at the call site. When you persist a type, give it idiomatic `From<Self> for iN` / `TryFrom<iN> for Self` discriminator conversions (a dedicated error for the fallible direction) and let the scylla serde delegate through them — e.g. `i8::from(*self).serialize(...)`; see `TimerType`, `SegmentVersion`, `StateType`, `CollectionKindId`, `Encoding`, `CellKind`. Do not add bespoke `as_iN`/`from_iN` inherent methods; the trait impls are the single conversion surface. Reads may keep deserializing the raw primitive and validating it through `TryFrom` in a fallible post-step **only** when a bad value must classify `Permanent` (or be skipped for forward-compat) rather than become scylla's `Terminal` `DeserializationError` — as the `EventRef` UDT and the discriminators above do. In that case the serde is serialize-only by design (a `SerializeValue` impl with no `DeserializeValue`, since the latter cannot express "skip this row"); document the read-side validator it pairs with.

**Static columns:** a static column returns NULL for every clustering row
except the first in the partition. Read it as `Option<T>` and filter in code.

A read that selects only static columns still scans the clustering rows. It
stops at the first live row. If the partition has no live row, the read
crosses every tombstone in it. No CQL form reads the static row alone. Read a
static column together with a row read that needs it. Alternatively, read it
where a live row always sits at the start of the read.

A static column is not necessary for atomic updates, because a same-partition
`UNLOGGED BATCH` is atomic for any rows. For header data that partitions
without live rows must keep, use a row at a reserved clustering prefix. Read
it by that prefix, as the keyed-state `Marker` kind does.

**TTL overflow protection:** Cassandra's maximum TTL is 630,720,000 seconds
(20 years). Check every computed TTL against that maximum before binding.
Reuse `calculate_ttl` (`src/cassandra/mod.rs`); do not hand-roll TTL
arithmetic.

**Secrets:** Use `#[educe(Debug(ignore))]` for password fields

## Common Patterns

- Use `parking_lot` over `std::sync`
- For concurrent hash sets/maps, use `scc` (`scc::HashSet` / `scc::HashMap`),
  never a `Mutex<HashSet>` / `Mutex<HashMap>` — `scc` is lock-free and sharded,
  so a single mutex would serialize unrelated keys. In async code prefer its
  async interface (`insert_async` / `contains_async` / `remove_async`); pair it
  with `ahash::RandomState` as the hasher.
- Use `tokio::sync` primitives (`Notify`, channels, `select!`) for async
- **Independent I/O runs concurrently, never serially.** A path that issues N
  independent reads — point gets, cell fetches, per-item durable loads — must not
  `await` them one at a time. Serial round trips multiply latency exactly when it
  hurts most: a cold cache after a rebalance turns one logical read of an N-item
  window into N sequential coordinator round trips. Drive them through a bounded
  `buffered(N)` (order-preserving) or `buffer_unordered(N)` (unordered), each
  future wrapped in `cooperative` per the bullet below. "Independent" means the
  ops don't race on shared mutable state — concurrent reads of distinct keys
  qualify (per-key cache fills are already safe); writes whose correctness
  depends on serialization do not. When the reads form a contiguous range, a
  single bulk/range query beats N concurrent point reads — one round trip.
  Reserve serial `await` for genuinely *dependent* reads, where each result
  determines the next.
- **Drive streams/futures over non-tokio primitives through the cooperative
  budget.** Tokio auto-decrements its per-task coop budget (and forces a yield
  when it hits zero) only at its *own* leaf awaits — network/channel/timer I/O.
  A future that completes without touching one of those leaves — an in-memory or
  fjall store op, a `futures` channel, a `buffer_unordered` of CPU-bound work —
  never decrements the budget, so a fan-out or a `while let Some(x) =
  stream.next()` loop over ready items can drain the whole batch in one poll and
  starve the worker. Wrap each such future with
  [`tokio::task::coop::cooperative`] — it adds a per-poll budget checkpoint so
  the work yields every ~128 items. There is **no** `.cooperative()` method and
  no coop *stream* adapter: `cooperative(fut)` is a free function returning a
  `Coop<F>` future. The idiomatic combinator form keeps full concurrency —
  `stream.map(|x| cooperative(async move { … })).buffer_unordered(N)` (a
  `FuturesUnordered<Coop<…>>`, as `KeyManager` does). Wrap the **per-item**
  future inside the `map`, not the outer `fold`/`try_collect` — wrapping the
  combinator only checkpoints once for the entire drain. Pass `cooperative`
  inline in the producing closure; `.map(cooperative)` / `.map(|f|
  cooperative(f))` as a separate stage trips a higher-ranked-lifetime error on
  non-`'static` futures.
- Mark builders with `#[must_use]`
- Use `LazyLock` for expensive static initialization
- Implement `Arbitrary` for QuickCheck property tests
- Efficient strings: `Flexstr` (stack), `Intern` (interning)

## Tracing / OpenTelemetry

**Instrument with `#[instrument]`, never a hand-built `info_span!` +
`.instrument(...)`.** The repo pattern: `#[instrument(name = "map.set",
skip_all, fields(collection = ..., map.key = ?key), err(level = "warn"))]` for
user-facing operations (span name = the operation, low-cardinality; `skip_all`
plus explicit `fields` control the attributes; `err(level = "warn")` records
failures on the span), and `#[instrument(level = "debug", skip(self),
err(level = "warn"))]` for internal plumbing.

**Choose the log level from what the reader must do:**

- `error`: an operator must act.
- `warn`: something is wrong, but it can recover by itself.
- `info`: most users want to know the information.
- `debug`: the information helps to debug a problem.

A partition that a rebalance or a shutdown takes away is routine. Prosody logs
one warning for the assignment (`Assignment::announce_release`), and each
dropped event logs at debug. `ClassifyError::released` carries this cause as a
type. An error that wraps another error must forward it. An error without it
counts as a real failure.

**Write each log message for an operator who does not know Prosody's
internals.** Use STE sentences. Say what failed, what Prosody does next, and
what the operator must do. Put the key, collection, topic, and partition in
fields. Choose a level at runtime with `error::log_at!`.

**Log level is the owner's decision.** An instrumented function returns its
error to a caller that decides what it means, so its `err` event logs at warn.
Mark a hand-built span failed with `otel::mark_failed`. Use `otel::mark_error`
where a rebalance or a shutdown can cause the error. The OTel layer marks a
span failed from a warn event only when the event has an `error` field and no
message (`warn_failures_mark_their_span_failed`). A `Transient` failure that
Prosody retries also logs at warn, however long it lasts. The stall detector
alerts on a partition that stops. An operator must act where work is lost, a
retry ends, or a retry cannot succeed. Log these cases at error: a discarded
message or timer, exhausted attempts, a skipped durability step, the first
`Terminal` abort of a partition that no release caused, a non-`Transient` error in a
retry loop, a partition stall, or a broken invariant. `error::RetryAlert`
makes the abort and retry loop alerts fire once, and a repeat of the alert
logs at warn. An inner retry layer logs a failure
that it returns at debug, because the outer layer owns the outcome.
Before you lower a log to warn, trace its error to the owner that logs it at
error. Build every Kafka client configuration with `kafka::base_config`.
Create each Kafka client with `kafka::LogContext`. The consumer context calls
the same log functions. Log Kafka poll errors with `kafka::log_error`. Then librdkafka connection
failures log at warn, and other Kafka errors log at error.
Hand-built spans are reserved for the cases the attribute cannot express: a
function returning `impl Stream` (instrument each inner await with a clone of
one span), a relation against a carried context (`related_span!`), a value
known only mid-body (declare the field `Empty`, then
`Span::current().record(...)`), and a span level or name known only at runtime (a tracing
callsite's level is static — branch between two invocations). Record unsigned
integers as `i64` — the OTel layer exports signed ints as typed Int attributes
but stringifies `u64`/`usize` through their Debug form. Timer instants on span
attributes are recorded as `timer.fire_time = %time.to_rfc3339()` (paired with
`timer.type`); this RFC 3339 convention governs **span attributes only** — log
events keep the plain `Display` form (`fire_time = %fire_time`).

**Span level is audience.** Application-facing spans — message lifecycle,
keyed-state collection ops, application-timer ops — export at info;
framework-internal spans use `level = "debug"`, so a trace filtered at info
contains only spans the user's own code caused. Spans whose subject is a
runtime `TimerType` decide via `TimerType::is_application`: the crate-internal
`timer_span!` macro and `related_span!`'s `level:` form own the branch.
Mid-body records on such spans must go through the **owned span handle**,
never `Span::current()`: a level-disabled span never becomes current, so
"current" silently falls back to the ambient event span and defaces it with a
duplicate attribute (`run_spanned` in `event_context` is the exemplar).
Record attribute values with `%` (Display) whenever the type allows — Debug
quotes strings, which breaks joining the same key across spans.

**Import tracing macros from `tracing` directly — never `use tracing::log::…`.**
`tracing::log` re-exports the bare `log` crate and no `log`→`tracing` bridge is
installed, so events logged through it silently vanish (a producer
duplicate-suppression log never emitted for this reason).

**Never cache `Span` - cache `Context` instead:**

Spans have a lifecycle - they must be finished to flush to the collector. Caching spans causes problems:
- Spans get replaced with `Span::none()` after processing completes
- Cloning a span creates another reference to the same underlying span - finishing one finishes all
- Holding spans in cache prevents proper flushing

Instead, cache `opentelemetry::Context` and recreate spans on read:

```rust
use opentelemetry::Context;
use tracing::{Span, info_span};
use tracing_opentelemetry::OpenTelemetrySpanExt;

// On cache write: extract context from span
fn extract_context(span: &Span) -> Context {
    span.context()
}

// On cache read: create fresh span linked to cached context
fn create_span_from_context(context: &Context) -> Span {
    let span = info_span!("operation.cached_load", cached = true);
    span.set_parent(context.clone());
    span
}
```

See the write-through cache in `CassandraTimerDeferStore`
(`src/consumer/middleware/defer/timer/store/cassandra/mod.rs`) for the
reference implementation.

## Workflows

### Choose a model and effort

Run simple commands yourself. Before you delegate, define the result and how to check it.
Choose the least expensive model and effort that can do that work.
Use the same rules for unattended work, reviews, `seti2-decomplect` and `seti2-feature-delivery`.

**Choose the model and effort for each subagent based on the decision it must make.**
Use the feature’s risks to decide what to verify.
Choose the reviewer’s settings independently of the author’s settings.

| Assignment | Codex | Claude Code |
| --- | --- | --- |
| Run a prepared check, extract results or move files | Luna high | Haiku low |
| Look up facts, summarize results or report PR status | Sol low | Haiku medium |
| Research documentation or trace a known code path | Sol low | Haiku medium |
| Trace behavior across multiple components | Sol medium | Sonnet high |
| Make a narrow edit with a complete check, such as a rename | Sol low | Sonnet medium |
| Verify one review finding against a known criterion | Sol low | Sonnet high |
| Implement a specified change, diagnose CI or reproduce and fix a defect | Sol medium | Sonnet high |
| Write tests or design fault injection checks | Sol medium | Sonnet high |
| Verify acceptance at the PR head or follow a release procedure | Sol medium | Opus medium |
| Refactor, optimize or design within known constraints | Sol medium | Opus medium |
| Update the project, reconcile PRs or coordinate routine work | Sol medium | Sonnet high |
| Review a complete diff against an agreed design | Terra medium | Opus high |
| Resolve dependencies across issues or plan a release across components | Astra medium | Opus medium |
| Design a new protocol or resolve conflicting guarantees across components | Astra high | Fable high |
| Investigate a defect that the available evidence cannot explain | Astra high | Fable low |
| Independently challenge a feature’s correctness, recovery or rollback guarantees | Astra high | Opus high |

### Escalate only the unresolved question

Start with the matching row. Keep routine checks at the listed settings.
For Astra or Fable, name the unresolved question or specific failure to investigate in the prompt.

If a subagent finds a new risk, collect the evidence and reassess that question separately.

For example, use Sol or Opus medium to verify that a test detects a lost timer.
Use Astra or Fable to determine whether an outage can leave a live timer without a wakeup.

### Launch, reuse and archive

Set the model and effort explicitly for each subagent.
In Codex, set `fork_turns="none"`, `model` and `reasoning_effort`.
Include the relevant context in the prompt.
In Claude Code, disable the advisor in each prompt.
Do not use `max` or fast mode. Reserve `xhigh` for measured gains.

Select the model and effort again before each follow-up.
Reuse a subagent only if its model, effort and context fit the new task.
Otherwise, start a new subagent.
Use a fresh independent reviewer when the task requires one.

Apply the same acceptance criteria to both clients. Verify each delegated result before approval.
For transactions, concurrency, durable state and state machines, trace failures, retries and restarts.
Confirm that all child agents have finished before you archive a thread.
Archive each subagent’s thread after verification and all follow-up work.

### Workflow execution

- Keep output schemas flat and small. Put details in a scratchpad report.
- Give each worktree a separate target directory.
  Never set `CARGO_INCREMENTAL`. Each agent removes its worktree when done.
- **Avoid routine Docker builds.** Reserve them for the integrated run or an explicit image check.

## Disk space

Builds fill the disk quickly, mostly through `target` directories in
worktrees. A full disk crashes `rustc` and stops the Docker backends.

- Check free space with `df -h .` before a large build or test run, and
  between workflow phases.
- When free space is low, run `cargo clean` in every worktree that
  `git worktree list` names. Below 60 GiB, skip a worktree that a running build
  uses (`ps -eo args | grep 'rustc --crate-name'`). Below 20 GiB, clean every
  worktree.
- After a cleanup, run `docker compose ps`. Start a stopped backend with
  `docker compose start`. Do not use `up`, because it can recreate a shared
  container.

## Research

- Automatically use context7 for code generation and library documentation.

## CI planning

- Check Cargo Rail after each CI path or repository layout change.
- Confirm that README-only changes select documentation jobs only.
- Confirm that source changes select all required build and test jobs.
- Add `rail.toml` only when the default rules classify a path incorrectly.
