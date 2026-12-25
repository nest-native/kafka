# GUIDELINES_NEST_KAFKA.md

## Core Philosophy — This library MUST feel native in NestJS projects

Every decision must follow NestJS philosophy as `@nestjs/microservices` does,
while honestly addressing the correctness gaps that the official Kafka
transport accumulated. The bar is: feel like a first-class NestJS transport,
deliver on Confluent's officially supported client, never hide Kafka semantics.

### 1. Overall Architecture Assumptions (never break these)

- First-class NestJS integration, not a thin wrapper around the Confluent
  client.
- Decorator-first, OOP, heavy use of NestJS DI.
- Mirror the DX of `@nestjs/microservices` Kafka transport while explicitly
  solving its correctness issues (sequential per-topic processing, rebalance
  hangs, exception swallowing).
- Current stabilization support line:
  - Node.js `>=22` (`>=22.12` on the NestJS 12 end: 12 is ESM-only and
    `require(esm)` is behind a flag before 22.12.0; `engines` stays `>=22`
    for the 11 end)
  - NestJS `^11.0.0 || ^12.0.0`
  - `@confluentinc/kafka-javascript` `^1.9`, the default driver
  - `@platformatic/kafka` `^2.23.0`, the optional JavaScript-only driver
    (`@nest-native/kafka/platformatic`, Node.js `>=22.22`; ADR 0002)
- **Peer majors are widened, never swapped.** When a peer ships a new major,
  the published `peerDependencies` range widens to include it, the
  devDependency (and therefore the lockfile every default CI job installs) tests
  one end, and a dedicated CI leg installs the other with `--no-save` and runs
  the suite and the samples. Both ends of the range are then tested claims. A
  dependabot PR that moves the devDependency to the new major is not how a major
  gets adopted — see §12.
- Full integration with NestJS enhancer pipeline is NON-NEGOTIABLE:
  - `@UseGuards`, `@UseInterceptors`, `@UsePipes`, `@UseFilters` must work on
    handler methods.
  - Request-scoped providers, async providers, and `REQUEST` injection must
    work.
- Kafka has no HTTP coupling. The package is transport-only and does not
  impose HTTP adapter choices.
- Support both validation worlds for message payloads:
  - `class-validator` + DTOs via `ValidationPipe` (default for teams coming
    from `@nestjs/microservices`)
  - Zod (optional, for teams that prefer schema-derived types)

### 2. Public API Assumptions (this is what users will copy-paste)

- Module:
  - `KafkaModule.forRoot(options)`
  - `KafkaModule.forRootAsync(options)`
  - `KafkaModule.forFeature([HandlerClass])`
- Decorators:
  - `@KafkaConsumer('topic-or-pattern', options?)` — class-level
  - `@KafkaHandler('topic', options?)` — method-level
  - `@KafkaMessage()` — parameter, parsed payload
  - `@KafkaHeaders()` — parameter, headers
  - `@KafkaContext()` — parameter, raw transport context
- Producer:
  - `@InjectKafkaProducer()` for direct producer access
  - `KafkaProducerService` with `send`, `sendBatch`, `transactional`
- Testing:
  - `KafkaTestModule` with in-memory transport for unit tests
  - Driver-backed integration tests gated on a real Kafka in CI; skip
    locally if env missing, and fail CI if they skip there (§12)
- Platformatic driver (`@nest-native/kafka/platformatic`, optional peer
  `@platformatic/kafka`):
  - `createPlatformaticDriver`, a `driverFactory` for a client with no native
    addon (ADR 0002)
- Outbox (`@nest-native/kafka/outbox`, optional peer `@nestjs/outbox`):
  - `KafkaOutboxTransport`, a transport for the official outbox relay over
    `KafkaProducerService`; `KafkaOutboxTransport.with(options)` for the class
    form with options
- A migration path from `@nestjs/microservices` Kafka transport must exist
  and stay current.

### 3. First-Version Scope Discipline

- v1 ships:
  - `KafkaModule.forRoot/forRootAsync/forFeature`
  - Consumer decorators with full enhancer support
  - Producer service (single + batch + transactional)
  - Header and context parameter decorators
  - Error-mapping helpers (NestJS exceptions → consumer behavior)
  - `KafkaTestModule` and producer mocks
  - One showcase sample + at least four focused samples
  - CI parity with the existing two nest-native packages
  - **Opt-in request-reply** (ADR 0001), added in a 0.x minor and bounded to:
    `@KafkaHandler(topic, { reply: true })` answering with the handler's
    post-enhancer value at whatever address the request's headers name;
    `KafkaRequestReplyService.request()` with a default timeout and
    `AbortSignal`; `requestReply` module options; **one** routing strategy —
    a shared reply topic consumed by a unique single-member ephemeral group per
    instance, with correlation-id filtering; a header contract defaulting to
    `@nestjs/microservices`' five key names and configurable; and the four
    exported error classes. `@KafkaHandler` stays fire-and-forget, and the
    feature is inert at runtime until it is configured.
- v1 does NOT ship:
  - Confluent Schema Registry integration (follow-on package)
  - Exactly-once transactional helpers beyond what the client provides
  - A DLQ "framework" — provide primitives, document the pattern
  - AsyncAPI generation (belongs in `@nest-native/asyncapi`)
  - Kafka Streams / KSQL / Connect
  - Request-reply beyond the bounded surface above. Each of these was
    considered and declined in ADR 0001 §7; adding one is a decision, not a
    detail:
    - **Streaming or multiple replies** (the official observable protocol). The
      single-promise contract is the honest shape for an at-most-once reply, and
      it is structurally excluded by the observable normalization rather than
      merely unimplemented.
    - **Scatter-gather / broadcast requests.** First-reply-wins is the
      documented behaviour if several groups answer; aggregation is an
      application concern.
    - **Requester-side automatic retries.** A timeout means the outcome is
      unknown, so a transport-level retry on top of it manufactures duplicates.
      Re-sending is the caller's decision.
    - **A second routing strategy** (per-instance reply topics). Additive later
      by design — the reply address travels in the request's headers — but
      shipping two strategies at once means shipping two half-tested ones.
    - **A `ClientProxy`-compatible adapter.** Migration ergonomics, not
      permanent dual-runtime support; the same reasoning that rules out a
      kafkajs shim.
    - Also out: admin/topic-creation tooling (the reply topic is provisioned
      infrastructure like every other topic), reply-topic allowlists on the
      replier (broker ACLs are the enforcement layer), and metrics hooks for
      dropped or late replies (debug logs are the answer, as everywhere else).

### 4. Sample Folder Rules

- `sample/00-showcase` demonstrates:
  - Producer + consumer wired together
  - Feature modules with handlers + services
  - Constructor DI, request-scoped providers
  - Guards, interceptors, pipes, filters on handler methods
  - Batch consumption + per-topic concurrency configured
  - Transactional producer
  - Graceful shutdown
  - Migration scenario from `@nestjs/microservices` Kafka
- Focused samples under `sample/01-*` ... `sample/09-*` isolate one topic with
  minimal noise (basics, enhancers, headers/context, Zod validation,
  class-validator validation, batch consume, error mapping + retries,
  transactions, microservice-app integration, request-reply).
- Never simplify the showcase for brevity — richness proves the integration
  depth.

### 5. Implementation Rules

- The transport is a `CustomTransportStrategy` from `@nestjs/microservices`,
  backed by Confluent's client by default. Another client comes in as a driver
  behind the existing `KafkaClientDriver` contract, never as a second transport
  (ADR 0002). Do not invent a new transport contract.
- Rebalance-safe consumption: in-flight messages must complete or be
  explicitly aborted; offsets commit only after successful handler return.
- Backpressure: cap in-flight messages per handler, configurable with a
  documented default.
- Per-topic concurrency: address `nestjs/nest#12703` explicitly with a
  documented default and an opt-out.
- Graceful shutdown order: stop accepting new claims (pause every consumer, and
  reject any record that still arrives) → drain in-flight → disconnect.
- Header conventions stay neutral; do not standardize `traceId` /
  `correlationId` / `messageType` keys. **One bounded exception:** the opt-in
  request-reply feature cannot be header-neutral — a reply address and a
  correlation id have to live somewhere with agreed names — so its keys are part
  of *its* contract and are configurable (`requestReply.headers`), defaulting to
  `@nestjs/microservices`' own names for interop. The exception is scoped to
  request-reply; general messaging stays neutral, and `KafkaContext.getHeaders()`
  still returns the raw map untouched. See §12 and ADR 0001 §4.
- A permanent kafkajs compatibility shim is NOT a feature. Migration
  ergonomics yes; permanent dual-runtime support no.
- Keep the package lean — minimal runtime dependencies. Published
  `"dependencies": {}`. Confluent client and Nest in `peerDependencies`.
- Never expose Confluent client internals to the user unless they opt in
  via advanced config.

### 6. Non-Negotiable Style & Patterns

- NestJS naming conventions (`@nestjs/common` style).
- Constructor injection.
- Always support global, module, and method-level enhancers.
- Tests must cover the enhancer pipeline, request scoping, rebalance
  behavior, backpressure, and graceful shutdown.
- Documentation and README follow Nest-style clarity without claiming
  official Nest or Confluent status.
- Preserve clear API tiers: onboarding focuses on `KafkaModule`, the core
  decorators, and the producer service. Advanced features stay in dedicated
  sections.

### 7. When In Doubt

- Ask: "Would this feel natural in `@nestjs/microservices`'s Kafka transport,
  while explicitly solving the gaps that one has?"
- If the answer is no, redesign.

### 8. Differentiation Strategy

- Built on `@confluentinc/kafka-javascript` (officially supported, actively
  maintained), not on `kafkajs`. `@platformatic/kafka` is the supported
  alternative for teams that cannot ship a native addon, held to the same
  real-broker suite (ADR 0002).
- Address known correctness issues (`#13223`, `#12703`, `#12355`, `#9679`)
  with explicit regression tests.
- Provide a documented migration path from `@nestjs/microservices` Kafka
  transport.
- Stay thin: users should feel they are using the Confluent client, just
  with NestJS DI and decorators around it.

### 9. Security Review Requirements (MANDATORY)

- Every PR includes an explicit security pass.
- Supply-chain checks are NON-NEGOTIABLE:
  - Every dependency addition/update reviewed for legitimacy.
  - `packages/kafka/package.json` must keep `"dependencies": {}`.
  - Runtime requirements in `peerDependencies`; build tools in
    `devDependencies`.
  - Inspect install/lifecycle scripts on every dep change.
  - Flag unpinned Git/URL dependencies.
- Application security checks:
  - Auth/authz risk in handlers and context wiring.
  - Input-validation gaps in deserialization (JSON, Avro, Protobuf).
  - SSL/SASL credential handling — never in samples, logs, or docs.
  - Topic ACL assumptions documented.
  - Secret leakage in payloads/headers shown in samples/tests/docs.
- **Audit scope.** The `security:audit` release gate audits the *published*
  surface — `npm audit --omit=dev --audit-level=high`. Since the package
  publishes `"dependencies": {}`, this is exactly what consumers install.
  Advisories confined to dev/peer/build tooling or the docs `website/` are
  tracked and patched via Dependabot but do not block releases — they cannot
  reach consumers. Patch them in their own PRs.
- **The docs audit reports, it does not gate.** `security:audit` hard-fails only
  on the *published* surface; `security:audit:docs` still runs and prints, but
  cannot fail the build. This makes the gate match the rule above — website
  advisories cannot reach consumers, so they must not block every PR in the
  repo. Precedent: `@nest-native/cache` and `@nest-native/trpc` were already
  package-only. Trigger: `image-size` (GHSA-w3rx-r6r6-pgpr,
  GHSA-5p2g-fcmc-qvqq) has NO patched version — 2.0.2 is both the latest
  release and vulnerable — and arrives through `@docusaurus/mdx-loader`, so the
  gate was unfixable by any dependency change. Fix docs advisories when a fix
  exists, and find them in the `security:audit:docs` output — Dependabot
  will not surface them. Its alerts showed none of the 29 advisories an
  `npm audit` of `website/` found on 2026-09-29, and its version updates (the
  `/website` entry in `.github/dependabot.yml`) bump direct dependencies,
  never the transitive ones those advisories sat in. `audit fix` cleared the
  fixable ones; the rest came from `uuid` < 11.1.1 under `sockjs` (the dev
  server only), which `website/package.json` overrides to `^11.1.1` —
  `sockjs` calls only `uuid.v4()`, which 11.x keeps in CommonJS. Drop the
  override once Docusaurus's own chain moves past it.

- **When the only fix is a major the parent does not admit, the build proves
  the override first.** In 2026-10 two website advisories had no fix on the
  line their parent asks for: `tinypool` (GHSA-5gmw-xhrv-c9v3,
  GHSA-85c8-ppgw-ccpr; fixed in 2.1.2, while `@docusaurus/core` 3.10 asks for
  `^1`) and `postcss-selector-parser` (GHSA-rj75-hqrm-r3gf; fixed in 7.1.6,
  while cssnano 6's plugins ask for `^6`). `website/package.json` overrides
  both across the major, proven on a Docusaurus site build (nest-native/trpc,
  2026-10-11): with `postcss-selector-parser` 7 the built CSS and every asset
  except webpack's runtime chunk are byte-identical, and with
  `future.faster.ssgWorkerThreads` switched on (it is off here, so Docusaurus
  never loads `tinypool`) the site builds through a `tinypool` 2 worker pool.
  Drop the overrides once Docusaurus moves to
  those majors.
  In 2026-12 `domutils` (fixed in 4.1.0) and `parse5` (fixed in 8.1.1) joined
  them the same way: cheerio, css-select, htmlparser2 and renderkid ask for
  `domutils` 2 or 3, and `parse5` 7. With both overridden, and
  `postcss-selector-parser` at 7.2.1, the built site is byte-identical file by
  file (nest-native/kafka, 2026-12-24).

- **Strictness scope.** The non-negotiables (100% coverage, cognitive-complexity
  ≤ 15, zero published runtime deps, isolated major-version review) govern the
  *core* published package (`packages/kafka`). Non-core code — `sample/*`, the
  `website/`, and dev tooling — uses lighter rules: their dependency updates
  (including majors) may merge on green CI without the core's major-isolation
  ceremony.

### 10. Release Version Synchronization (MANDATORY)

- Version drift between `packages/kafka` and `sample/*` is a release blocker.
- When bumping `packages/kafka/package.json`, update all
  `sample/*/package.json` entries for `"@nest-native/kafka"` in the same
  change.
- Regenerate `package-lock.json`. Run `npm run release:check`. Run
  `npm run ci`.
- Post-publish: re-run full CI with samples pinned to the published version.
- **Prose version literals are release-blocking too.** The bolded `Status:` line
  in `README.md` and `packages/kafka/README.md`, the published release line in
  `CONTRIBUTING.md`, the current-version line in `website/docs/release.md`,
  badges, and any compatibility table must state the version
  that is actually published. A stale literal is a documentation lie, not a
  cosmetic nit: it is the first thing a user reads and it silently contradicts
  npm. `release:check:readme-version`
  (`scripts/check-readme-version.mjs`) enforces this and fails the gate on drift.
- **Prefer dynamic badges over hardcoded ones.** Version and status badges must be
  generated (`img.shields.io/npm/v/@nest-native/kafka.svg`), never hand-written —
  a hardcoded badge is drift waiting to happen. `release:check:readme-version`
  rejects `img.shields.io/badge/version-…` and `img.shields.io/badge/status-…`
  literals outright.
- **Version-sync checks iterate, they do not hardcode.** Any check in `scripts/`
  that reasons about the published version must enumerate every non-private
  `packages/*/package.json` and read the version from there, rather than hardcoding
  a package name or a version string. The repo ships one package today; a check
  written to that assumption goes quietly blind the day a second one lands.

### 11. Cognitive Complexity Review

- When changes touch `packages/kafka/**/*.ts`, run `npm run complexity:check`
  and `npm run complexity:report`.
- CI enforces a cognitive-complexity threshold of `15`, with Biome (`complexity/noExcessiveCognitiveComplexity`, config in `biome.json`), per package
  source function.
- Do not reduce complexity by weakening Nest-native architecture, public
  API clarity, rebalance safety, or test coverage.

### 12. Accumulated Project Decisions

(Grows as the project lands decisions worth preserving. Append entries here when
an architectural call repeats or is non-obvious. Each entry should be one short
paragraph with rationale.)

**Request-reply is an opt-in bridge, and the event log stays the default**
(ADR 0001, `docs/adr/0001-request-reply.md`). Kafka-as-RPC is an anti-pattern
this package does not argue away — but a documented migration path from
`@nestjs/microservices` is a headline promise, and without request-reply that
promise excluded every `@MessagePattern` user. So it ships, bounded: `@KafkaHandler`
stays fire-and-forget unless a handler declares `reply: true`, and the client side
does nothing at all unless `requestReply` is configured. Two decisions inside it
are load-bearing and must not be undone casually. **Reply routing** is one shared
reply topic consumed by a unique single-member ephemeral group per instance
(`<replyTopic>-<uuid>`), filtering by correlation id — the official transport's
partition-per-instance design depends on a custom partition assigner that
librdkafka cannot express, couples partition count to replica count, and loses
in-flight replies on rebalance. The chosen strategy's correctness argument is the
*absence* of machinery: a group of one has nothing to rebalance. Its cost is N×
reply fan-out, which is linear and documented; the strategy seam is the planned
exit if that ever bites. **The reply path is at-most-once and a timeout means
"unknown outcome"** — never "it did not happen" — and the docs, the error
messages, and the absence of transport-level retries all have to keep saying so.
The `errorMapper` contract is unchanged by the feature: `'commit'` means done, so
an error reply is sent; `'retry'` means not done yet, so no reply exists to send
and the broker redelivers.

**The in-memory broker cannot validate anything about the driver surface, so any
new use of it needs a real-broker case in the same PR.** `InMemoryKafkaBroker`
accepts every consumer config and every subscribe option without looking at
them, which makes it silently agreeable about arguments the Confluent client
rejects outright. Request-reply shipped with `fromBeginning` passed to
`subscribe()` — valid in `kafkajs`, an `ERR__INVALID_ARG` on this package's
client, and the difference between "100% covered" and "the feature cannot start"
(it belongs in the consumer config instead). Its readiness probe had the matching
disease one level up: a single sentinel produced before the group's first
assignment is lost to the very latest-offset race the probe exists to detect, and
an in-memory subscription that is live the instant it is registered can never
show that. The rule that follows: when a change starts calling a driver method
with a new argument, or depends on real group-assignment timing, the
`KAFKA_BROKERS`-gated suite gets a case for it in the same PR — unit coverage of
that code proves only that we called ourselves consistently.

**A gated spec that skips in CI is a failure, not a pass.** The real-broker
suite skips without `KAFKA_BROKERS` (its restart cases without
`KAFKA_RESTART_CONTAINER`), and the librdkafka property-drift guard skips
without the optional Confluent client, so `npm test`, forks and laptops stay
green. `npm run test:integration` and `npm run test:peer-drift` report a run
where everything skipped as green, so CI must never run them: the `integration`
job runs `npm run test:integration:strict` and `npm run test:peer-drift:strict`
(`scripts/run-integration-strict.mjs`), which read a TAP copy of the run and
fail on zero tests or on any skipped or todo test or suite, naming them;
`test:full` uses the strict runner locally too. The job sets `KAFKA_BROKERS`
and `KAFKA_RESTART_CONTAINER` on the suite's step and installs the client
before both; a new gated spec, or a new variable that gates one, goes through
the strict runner and into that job in the same PR.

**A batch is resolved only after its handlers are done with it.** Until 0.5.1
the dispatcher resolved every offset of a batch while decoding it, before the
handler ran, citing rebalance safety (`#12355`). But a batch handler receives
all its messages at once, so there was never partial progress to keep — and
Confluent's client stores a resolved offset for commit immediately and, when
`eachBatch` throws, redelivers only past the last resolved offset. A
`'retry'`-mapped batch was committed and lost. Nothing caught it: the in-memory
broker's `resolveOffset` is a no-op and it never redelivers, and every unit test
passed `resolveOffset: () => {}`. The batch is now the unit of work, resolved in
full after its handlers settle without a `'retry'` and not at all otherwise; the
real-broker suite proves the redelivery. Two rules follow. A test double that
ignores an argument proves nothing about how that argument is used — assert
what `resolveOffset` receives, and when. And a documented claim about broker
behaviour needs a real-broker case behind it. (`#12355` itself was a rebalance
loop in the official transport's custom reply-partition assigner, which this
package never had.)

**Returning is acknowledging.** Confluent's client stores a record's offset as
soon as `eachMessage` returns without an error — and a batch's offsets as soon
as they are resolved — and commits whatever it stored. Every path that returns
normally therefore claims the record was handled, whether a handler ran or not.
That was false three times, with the same result: batches resolved while being
decoded (above); records delivered during the shutdown drain, which the
dispatcher ignored and returned from, so one was committed unprocessed on every
redeploy under load; and an async error mapper, whose promise was compared to
`'retry'` without being awaited, so every record it saw was committed before its
dead-letter produce finished, or even when it failed. The rule: a record the transport did not hand to a handler is
rejected (per message) or left unresolved (batch), never returned from. The one
deliberate exception is a record for a topic nothing routes, which is
acknowledged so it cannot stall its partition. Shutdown pauses every consumer
before draining, so late records are rare and the rejection path stays quiet,
and a real-broker case shuts an application down mid-stream and requires the
next member of the group to receive every record the first one did not process.

**Retries back off by pausing the partition, and never give up.** Confluent's
client redelivers a `'retry'` by seeking back to it, and the next fetch returns
it a flat ~505 ms later (`fetch.wait.max.ms`), forever — measured on a real
broker — so an outage turned every stuck partition into two calls a second
against the dependency that was failing. The backoff (`retryBackoff`, 1 s
doubling to 30 s by default) pauses only the failing partition and resumes it
when the delay is up. Sleeping in the handler path instead would hold the worker
every partition of the consumer shares; the real-broker suite proves a sibling
partition keeps flowing on a single worker. The backoff never converts a retry
into a commit — bounding retries is the error mapper's decision — and its
timers are cancelled when shutdown begins, because a resume after disconnect
throws. Streaks are per consumer and in memory, so a rebalance or a restart
starts a record over at the initial delay; the docs say so.

**The health check is a metadata round trip, and a failed client is replaced.**
`KafkaHealthIndicator` calls `listTopics` under a timeout, never `connect()`:
`librdkafka` connects lazily, and `admin.connect()` resolves in about 4 ms
against a stopped broker, so a connect-based probe reports a dead cluster
healthy. An admin client that failed during an outage keeps reporting that
failure after the cluster recovers, so the indicator discards it after any
failed check and opens a fresh one next time, while reusing a healthy one to
keep probes cheap. Overlapping checks share one round trip, so a readiness
probe that fires faster than the cluster answers cannot pile up clients. It
returns `@nestjs/terminus`'s result shape instead of importing terminus, which
keeps `"dependencies": {}`; that a returned `down` fails terminus's check was
verified against terminus 11.1.1, not assumed. The real-broker suite freezes the
broker (`docker pause`) under a running application and requires `down` within
the timeout, then `up` once it answers again. Freezing, not stopping: a case
that stopped and restarted the broker left a recovery window in which the next
case's freshly created topic could not be assigned ("Unknown topic or
partition", then nothing until the five-minute metadata refresh) — a hung
cluster is also the failure a timeout-bounded probe exists for.

**A topic pattern must mean the same to librdkafka and to JavaScript.** A
`RegExp` topic is matched twice: `librdkafka` compiles the subscription as a
POSIX extended regular expression and re-matches it on every metadata refresh,
and the dispatcher routes each record with JavaScript's engine. Where the two
disagree — `\d` is a literal `d` to POSIX, `(?:…)` and lookarounds do not
compile — the broker would subscribe to one set of topics while the package
routed another, silently. Bootstrap therefore refuses a pattern that is not
anchored with `^`, carries flags (the client rejects both), or uses
JavaScript-only syntax, and it refuses `reply: true` on a pattern, because two
repliers could then match one request topic and the one-replier check could not
see it. A pattern's topics are known only as records arrive, so graceful
shutdown pauses the named topics plus every topic a pattern has delivered; the
rest have nothing in flight. `KafkaSubscription.topics` carries the patterns to
the driver, so a custom driver must match them or refuse them — never ignore
them.

**Dead letters use Spring Kafka's header contract, and stay primitives.**
`toDeadLetterMessage` writes the `kafka_dlt-*` headers with Spring's names and
encodings (an int32 partition, int64 offset and timestamp, UTF-8 text) rather
than a shape of this package's own. A dead-letter topic is read by whoever runs
the platform, often with JVM tooling, and a second convention would cost
readers without buying anything. The decoder prefers text when a value is all
digits: a real binary value starts with a zero byte, and a decimal header can be
exactly four or eight characters long. The package builds and reads records; it
does not choose the topic, decide which failures qualify, or produce on its own
(§3: primitives, not a framework). The documented place to produce is an
exception filter — DI-enabled and awaited before the commit — because the error
mapper is module configuration and cannot inject a producer.

**NestJS majors are adopted by widening the peer range; the `@nestjs/*`
devDependencies move later, as a separate decision.** NestJS 12 (2026-08) was added as
`^11.0.0 || ^12.0.0` on `@nestjs/common`, `@nestjs/core`, and
`@nestjs/microservices`, with the devDependencies and the lockfile left on
11.x until 2026-12-24. The default install tests 12, and the `nestjs-compat` CI
matrix tests 11, so neither end is assumed: each leg installs one 11.x on top of the lockfile (`npm install
--no-save --workspaces --include-workspace-root`, because the samples pin
`@nestjs/*` exactly and a root-only install leaves them a nested 12) and runs
the unit suite, the package build, and the sample matrix. The `11 floor` leg
pins `11.0.0` exactly, with the reason written next to the pin in `ci.yml`; the
`11 latest` leg floats on `^11.0.0`. Before a leg tests anything,
`scripts/check-nestjs-resolution.mjs <spec>` proves the tree is the one it
claims, because npm makes it easy to run a suite against a tree you did not
ask for: it requires the *exact* pinned version from inside every workspace (a
downgrade that silently no-ops leaves the lockfile's version in place), fails on nested copies even when the version is
right, and checks every peer range in the NestJS ecosystem — every installed
package at any depth that is `@nestjs/*` or peers on one, this package's own
published ranges included — against the tree the suite will run on. The same
script runs with no argument in `release:check`, against the lockfile. That
final-tree check is the gate because npm gives you nothing better: a peer
conflict npm can override is `npm warn ERESOLVE overriding peer dependency`
plus exit 0, which neither `npm ls` nor `--strict-peer-deps` reports
afterwards — and grepping the install log for that warning was tried and
dropped, because npm also prints it for transitional states that end coherent
(replacing `@nestjs/*` under a package whose peers admit both majors, the
`nestjs-cls` line in the sibling repos, prints dozens for a tree the check then
proves clean). A floor is an install-graph fact, not a
source fact: `11.0.0` is this package's floor because nothing it uses was added
by a later 11.x, but sibling `@nestjs/*` packages carry their own peer lines
(`@nestjs/platform-fastify` 11.0.0 and 11.0.1 shipped peering `^10`; every
`@nestjs/swagger@11.x` peers `common ^11.0.1`), so a repo that declares one pins
the sibling separately and its framework floor is the oldest graph npm can
actually produce. Such a floor is not a peer-range correction — no consumer
can reach the versions below it — and it changes the published range only if
the suite actually fails there. Dependabot cannot deliver a NestJS major: the
`@nestjs/*` packages peer on each other, so one-package-per-PR bumps fail
`npm ci` with ERESOLVE before a single test runs (NestJS 12 opened fifteen
such PRs across the org). The remedy is a dependabot group that carries
majors, so the next major arrives as one PR whose result carries information;
PR #58 adds that group to `.github/dependabot.yml` in its own change, and
every `@nestjs/*` package the repo declares must be listed in it. Even that
PR is evidence for the peer-widening recipe above, not a replacement for it.

**The default install is on NestJS 12 since 2026-12-24.** The devDependencies
and the lockfile moved from 11 to 12 together, with the grouped Dependabot
update for the peer set. The published range did not change: NestJS 11 stays in
it for as long as NestJS patches 11, and the `nestjs-compat` matrix tests
`11 floor` and `11 latest` (`^11.0.0`) on every run. On that date 11 had 54% of
`@nestjs/core`'s weekly downloads and 12 had 30%
(`https://api.npmjs.org/versions/@nestjs%2Fcore/last-week`), so a red 11 leg
blocks a release like any other job. The next major follows the same order:
widen the published range, test the new end in a leg of its own, and move the
default install later, as a separate decision.

**Dual CommonJS/ESM publishing is a dated non-goal; revisit in 2027.** NestJS
12 is ESM-only and this package is CommonJS: it loads 12 through Node's
`require(esm)`, unflagged from 22.12. Every community NestJS library that
supports 12 today (nestjs-cls, nestjs-pino, the OpenTelemetry and throttler
packages) does the same, and no consumer has asked for ESM output. An ESM or
dual build is a breaking change with a real cost and no demonstrated benefit,
so do not start one "while at it". Revisit when a consumer cannot load the
package, or when those community libraries move.

**NestJS 12 is ESM-only: never import a directory index from `@nestjs/*`.**
`@nestjs/common` and `@nestjs/core` 12 ship an exports map of
`{".", "./internal", "./*.js", "./*": "./*.js"}`. Every deep import of a *file*
this package makes into `@nestjs/core` (`injector/constants`,
`helpers/execution-context-host`, the guard/pipe/interceptor consumers and
context creators, ...) still resolves under it; a deep import of a *directory*
does not, because there is no `<dir>.js` and ESM never completes a directory
to its `index`. `@nestjs/common/interfaces` was the one such import in the
package, and on 12 it was the whole failure: four sites, a `TS2307` on the
build, and 10 of the 21 spec files unable to load (111 of 121 tests).
`Controller` is now a local alias in
`kafka-params.resolver.ts` (plain `object`, exactly what `@nestjs/common@12`
declares; the type is not re-exported from the `@nestjs/common` root). The
rule is enforced by `test/nestjs-deep-imports.spec.ts`, which scans every
`@nestjs/<pkg>/<subpath>` import under `packages/kafka` and requires the
subpath to name a file (`.js` / `.ts` / `.d.ts`) inside the installed package.
It fails on both majors, which matters because on the 11.x install the trap is
otherwise invisible. Do not reach for
`@nestjs/common/interfaces/controllers/controller.interface` as a workaround —
that is still an internal path, and 12 defines the type as `object` anyway.

**Lifecycle-hook order across providers is not a contract.** NestJS 12
reordered lifecycle hooks (`onModuleInit`, `onApplicationBootstrap`,
`onModuleDestroy`, `beforeApplicationShutdown`, `onApplicationShutdown`) by
the component's level in the module hierarchy, so the order in which two
providers see the *same* hook differs between 11 and 12. What did not change
is the phase order — every `onModuleInit` still completes before any
`onApplicationBootstrap` — and that is the only sequencing this package relies
on: `KafkaRequestReplyService.onApplicationBootstrap` starts the reply
consumer knowing `KafkaProducerService.onModuleInit` has already connected the
shared producer. Nothing assumes an order among providers within a phase, and
nothing may start to: the explorer's "stop claiming, drain in-flight, then
disconnect" shutdown order lives inside its own `onApplicationShutdown`, not
across providers, and a change that needs another provider's same-phase hook
to have run first must express that as a dependency (inject it, or move the
work to an earlier phase) rather than as an assumption about hook sequencing.
No test asserts a within-phase hook order, and none should.

**An optional peer's integration is an entrypoint of its own, and the root
never loads it.** `KafkaOutboxTransport` extends `@nestjs/outbox`'s
`OutboxTransport`, so its module imports the peer when it loads; re-exported
from the root, it would make every application load `@nestjs/outbox` and fail
without it. So it lives in a subpath, the way `testing/` does:
`packages/kafka/outbox/` with an `index.ts` barrel (excluded from coverage, as
`testing/index.ts` is), an `exports` entry, and the peer optional in
`peerDependenciesMeta`. Only files under that directory import the peer. Two
checks hold the rule: `test/kafka-outbox.entrypoint.spec.ts` loads the root
and `testing` entrypoints in a process where `@nestjs/outbox` cannot be
resolved, and the outbox entrypoint there too, which must fail, or the check
proves nothing; and `release:check:pack` requires the tarball to hold every
file the manifest's `main`, `types` and `exports` name, so an entrypoint cannot
ship without its files. The peer's range starts at the oldest release whose
contract the integration implements unchanged (`^0.1.0`: the
`OutboxTransport` declaration is identical from 0.1.0 to 0.1.4, and 1.0.0's
type declarations are identical to 0.1.4's), and it sits in the
`nest-kafka-peer` Dependabot group with the other peers. A new major (or, on
0.x, a new minor, which is breaking there) is adopted the way any peer major is
(§1): 1.0.0 (2026-12-04) widened the range to `^0.1.0 || ^1.0.0`, the root
devDependency and sample 08 are on 1.x so the default suites test that end, and
the `outbox-previous-major` CI job installs `^0.1.0` on top of the lockfile,
proves the resolution with `check-nestjs-resolution.mjs
"@nestjs/outbox@^0.1.0"`, and runs the typecheck, the unit suite, the build and
sample 08. It is ESM-only, so the entrypoint needs `require(esm)` and
Node.js `>=22.12`, the NestJS 12 floor; `engines` stays `>=22`.

**A second client is a driver held to the whole suite, and refuses what it
cannot honour** (ADR 0002, `docs/adr/0002-platformatic-driver.md`).
`@nest-native/kafka/platformatic` runs the transport on `@platformatic/kafka`,
a client with no native addon, through the same `KafkaClientDriver` contract
the in-memory broker implements. It follows the optional-peer entrypoint rule
above, except that the entrypoint loads the peer only when its factory runs, as
`createConfluentDriver` does: its types are captured locally in
`platformatic-types.ts`, and `test/kafka-platformatic.entrypoint.spec.ts`
proves every entrypoint, its own included, loads without the peer. The client
hands records out as one stream and leaves the rest to the application, so the
driver runs its own per-partition lanes to deliver the contract's order,
commit-on-return, redelivery and per-partition pause; the stream's own
`process()` fails the stream on a handler error and cannot be used. Two things
it cannot honour are refused rather than dropped: topic patterns (the client
subscribes by name only) and dotted `librdkafka` properties (it would ignore
them). The `integration` CI job runs the whole real-broker suite once per
driver (`KAFKA_DRIVER`), and `test:full` runs both locally; a case that one
driver deliberately cannot pass asserts the refusal on that driver instead of
skipping, because the strict runner fails a skip. A behaviour added to the
contract later needs both drivers, or a refusal in the one that cannot.

## Local Full-Mode Verification (optional infra + mutation testing)

Everything in this section is **opt-in and local-only**. Plain `npm test` and
CI's unit path run without Docker against the in-memory broker; forks work out
of the box. **CI never runs mutation testing** — it is an on-demand,
local-only gate.

### Gated integration suite (real KRaft Kafka)

- `npm run infra:up` — a disposable single-node KRaft broker from
  `compose.yaml` (`apache/kafka`, host port `127.0.0.1:19094`). Needs Docker.
  A fresh broker takes ~10-30 seconds to become healthy; `infra:up` waits on
  the container healthcheck before returning. The image defaults to the 3.x
  end of the tested broker range; `KAFKA_IMAGE=apache/kafka:4.3.1 npm run
  infra:up` runs the 4.x end. CI runs both — the `integration` job is a matrix
  over the two versions, and `website/docs/support-policy.md` states them, so
  a change to one updates the other.
- `npm run test:full` — the unit suite first (in-memory broker, no env vars),
  then the real-broker integration suite, once per driver (Confluent's, then
  `KAFKA_DRIVER=platformatic`), with `KAFKA_BROKERS=localhost:19094`
  and `KAFKA_RESTART_CONTAINER=nest-kafka-broker` set on the integration half
  only, through the strict runner, so it fails if any gated test skipped. The integration spec proves what the
  in-memory broker cannot: a real produce → consume round-trip, a real
  transactional commit, and per-topic concurrency plus offset-commit
  durability.
- `npm run infra:down` — removes the container and volumes.
- The integration suite gates purely on `KAFKA_BROKERS`: point it at your own
  broker and run `npm run test:integration` instead (it skips the restart
  cases unless `KAFKA_RESTART_CONTAINER` names a container you may restart).
- It needs the optional Confluent client installed once per checkout:
  `npm i --no-save "@confluentinc/kafka-javascript@^1.9"` — `--no-save`
  because it is an optional peer and must never land in `package.json` or the
  lockfile.

**AI agents working on this repo**: when Docker is available, run
`npm run infra:up && npm run test:full` before opening a PR that touches
package source, and report the result (including the integration suite) in
the PR body. When Docker is not available, run `npm test` and state that the
integration suite was skipped. Never wire any of this into CI.

### Mutation testing (Stryker — occasional targeted audit, local only, never in CI)

- `npm run test:mutation` — **incremental** run (cache:
  `reports/stryker-incremental.json`; only re-tests what changed). This is the
  pre-PR ritual for changes to package source.
- `npm run test:mutation:full` — every mutant from scratch (`--force`).
- `STRYKER_MUTATE='packages/kafka/kafka-dispatcher.ts,packages/kafka/kafka-backpressure.ts'`
  — comma-separated globs to scope a run to the files a change touched.
- `STRYKER_WITH_INFRA=1` — each mutant also runs the real-broker integration
  suite (`npm run test:mutant:full` per mutant, concurrency forced to 1
  because the specs share the one broker; run `npm run infra:up` first). Slow
  by design; use it when a change touches driver/broker-adjacent code.
- Report: `reports/mutation/mutation.html`. Thresholds are advisory
  (`break: null`) — the signal is *which mutants survive*, not the score.

**Occasional targeted audit, not a per-PR gate.** Run mutation testing
deliberately when you've reworked a file's logic — not on every PR. Scope
`STRYKER_MUTATE` to that one file, keep `--concurrency 2`, and verify a kill the
fast way: hand-apply the surviving mutation, run the plain suite, confirm your
new test fails, then `git checkout --` to revert. Full/unscoped runs re-test
every mutant against the whole suite and are slow to impractical — lean on
scoped runs plus hand-verification, and `kill -9` any leftover `stryker`
processes after a timeout. Treat survivors by the doctrine (add a test /
simplify redundant code / `// Stryker disable` a true equivalent / assert bounds
for timing). Keep CI fast and Docker-free — that is a deliberate contract.
