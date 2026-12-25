# Changelog

All notable user-facing changes to `@nest-native/kafka` are tracked here.

This project follows semantic versioning for the published package. Sample,
documentation, and CI-only changes may remain in `Unreleased` until the next
package release is useful for users.

## Unreleased

## 0.8.1

- **Platformatic driver: shutdown no longer leaves a connection open.** When the
  broker refused a consumer's request to leave its group, which can happen
  shortly after a broker restart, or when the consumer was reopening its stream
  as the application closed, `disconnect()` failed and left a connection open.
  The process then stayed alive until the broker dropped the idle connection,
  ten minutes later by default. The connections are now always closed, and a
  leave that failed is logged as a warning.

## 0.8.0

- **A driver for `@platformatic/kafka`.** `@nest-native/kafka/platformatic`
  exports `createPlatformaticDriver`, a `driverFactory` that runs the transport
  on `@platformatic/kafka`, a Kafka client with no native addon. Handlers,
  enhancers, request-reply, retry backoff, dead letters, graceful shutdown, the
  health indicator and the outbox transport work as on Confluent's client; the
  `integration` CI job now runs the whole real-broker suite once per driver.
  `@platformatic/kafka` `^2.23.0` is a new optional peer (Node.js `>=22.22`),
  loaded only when the factory runs; the published package still has no
  dependencies, and Confluent's client stays the default. The driver refuses
  topic patterns and `librdkafka` properties, which this client cannot honour,
  and holds a paused partition's records in memory (up to 1024 per consumer)
  because the client cannot stop fetching one partition. See the new
  Platformatic Driver page and ADR 0002.
- **Docs: a measured resource footprint.** A new Footprint page compares
  Confluent's driver, the Platformatic driver and `kafkajs` on the same
  workload (installed size, load time, resident memory, OS threads, CPU time),
  and `npm run footprint` (`scripts/footprint/`) reproduces it against a local
  broker.

## 0.7.1

- **`@nestjs/outbox` 1.x and `class-validator` 0.15.x are accepted peers.** The
  optional peer ranges widen to `@nestjs/outbox` `^0.1.0 || ^1.0.0` and
  `class-validator` `^0.14.0 || ^0.15.0`, so installing the package next to
  `@nestjs/outbox` 1.0.0 or `class-validator` 0.15 no longer fails with
  `ERESOLVE`. Nothing else changes: `@nestjs/outbox` 1.0.0 ships the same type
  declarations as 0.1.4, and the package never imports `class-validator`. A new
  `outbox-latest-major` CI job installs `@nestjs/outbox@^1.0.0`, proves every
  workspace resolves a 1.x, and runs the typecheck, the unit suite, the build
  and sample 08 against it; the default jobs stay on 0.1.x.
- **CI: the real-broker job fails when a gated spec skips.** The integration
  suite skips itself without `KAFKA_BROKERS` (its restart cases without
  `KAFKA_RESTART_CONTAINER`) and the librdkafka drift guard without the
  optional Confluent client, and the `integration` job passed even when they
  all skipped. It now runs both through `scripts/run-integration-strict.mjs`
  (`npm run test:integration:strict`, `npm run test:peer-drift:strict`), which
  fails on any skipped or todo test or suite and on an empty run, and names
  what did not run; `test:full` uses it too. `npm test`,
  `npm run test:integration` and `npm run test:peer-drift` still skip without
  a broker or the client. No package change.

## 0.7.0

- **Outbox transport.** A new entrypoint, `@nest-native/kafka/outbox`, exports
  `KafkaOutboxTransport`: an `OutboxTransport` for the official `@nestjs/outbox`
  relay that publishes through `KafkaProducerService`, on Confluent's client,
  where the official route to Kafka is `ClientProxyTransport` over a kafkajs
  `ClientKafka`. It registers as the class in `OutboxModule.forRoot({transports})`,
  as a class configured with `KafkaOutboxTransport.with(options)`, or as an
  instance built in `forRootAsync()`'s factory. By default it produces the
  official transport's record byte for byte (the message's topic, key and
  headers, with the JSON of its `OutboxEnvelope` as the value), so consumers of
  that path keep working; `toRecord(message, envelope)` returns what differs. A
  publish resolves on the broker's acknowledgement. A failure a retry can never
  fix, librdkafka's `ERR_MSG_SIZE_TOO_LARGE` (10), `ERR_TOPIC_EXCEPTION` (17),
  `ERR_TOPIC_AUTHORIZATION_FAILED` (29) or `ERR_INVALID_RECORD` (87), is thrown
  as `NonRetryableMessageError` with the client's error as its `cause`, so the
  relay dead-letters the message at once; anything else is retried. Consumers
  need no new API: a `@KafkaHandler` reads the envelope with `@KafkaMessage()` and
  deduplicates by its `id` with `OutboxInbox`. `@nestjs/outbox` (`^0.1.0`) is a
  new optional peer, loaded only by the new entrypoint, which needs Node.js
  `>=22.12` because the outbox is ESM-only. Beyond the unit, DI and in-memory
  end-to-end tests, the real-broker suite runs a relay publish, compares the
  record with a real `ClientKafka`'s byte for byte, and dead-letters on the
  first attempt a record too large for the topic or for the producer, a keyless
  record on a compacted topic, and a record for an invalid topic name. Sample 08
  shows the flow, and `release:check` now requires the tarball to hold every
  file the manifest's entrypoints name.

- **Tests: the live-broker suite retries topic creation on a retired
  connection.** `createTopic()` in `kafka.integration.spec.ts` retries
  `createTopics` up to five times when every per-topic error is librdkafka's
  `ERR__DESTROY_BROKER`, which it raises for requests still queued on the
  bootstrap connection it retires once it learns the broker list. Published
  package unchanged.

- **Dependency advisories, published package unchanged.** In `website/`:
  `shell-quote` 1.12, `compression` 1.8.2, `source-map-js` 1.2.2 and
  `proxy-addr` 2.0.8 within their ranges, and overrides for `tinypool` `^2.1.2`
  and `postcss-selector-parser` `^7.1.6`, past the major their parents ask for
  (see the guidelines' security section for how the build proves them). `braces`
  is still the one advisory with no fix.

- **Tooling: the cognitive complexity gate moved from ESLint to Biome**, as
  `@nest-native/jobs` did. No change to the published package: this repo only
  used ESLint for `sonarjs/cognitive-complexity`, with `@typescript-eslint/parser`
  there to parse TypeScript, and that parser refuses TypeScript 7 outright, so a
  lint dependency was gating the compiler. Biome enforces the same ceiling of
  15 with `complexity/noExcessiveCognitiveComplexity` (config in `biome.json`),
  has no TypeScript dependency, and drops the ESLint toolchain from the dev
  tree. Its metric is its own implementation of the SonarSource definition and
  scores slightly higher at identical code, and it cannot report below 2, so
  `complexity:report` lists the non-trivial functions.

## 0.6.0

### Added

- **Health indicator.** `KafkaHealthIndicator.isHealthy(key?, {timeoutMs?})`
  reports whether the cluster is reachable, as `{[key]: {status: 'up', …}}` or
  `{[key]: {status: 'down', message}}` — `@nestjs/terminus`'s result shape, so it
  plugs into `HealthCheckService.check()` (a `down` fails terminus 11's check
  with a 503) without the package depending on terminus. The check is a
  metadata round trip under a timeout (5 s), never `connect()`, which resolves
  against a broker that is down. It reuses one admin client while checks
  succeed and opens a fresh one after a failure; overlapping checks share one
  round trip. `KafkaClientDriver` gains an optional `createAdmin`. A real-broker
  case freezes the broker under a running application (`docker pause`) and
  requires `down` within the timeout, then `up` once it answers again; the
  showcase's smoke test calls it.
- **Topic patterns.** `@KafkaConsumer` and `@KafkaHandler` accept a `RegExp`
  (`KafkaTopicPattern`) to consume every matching topic. The decorators already
  documented "topic (or pattern)" but took only strings. Confluent's client hands
  the pattern to `librdkafka`, which re-matches it on every metadata refresh, so
  a matching topic created while the application runs is subscribed without a
  restart — the real-broker suite proves it. Because `librdkafka` compiles the
  subscription as a POSIX extended regular expression while this package routes
  with JavaScript's, bootstrap refuses what the two would read differently: an
  unanchored pattern, flags, `\d`/`\w`/`(?:…)`/lookarounds, and `reply: true`
  on a pattern. A record both a named and a pattern handler route runs both, and
  graceful shutdown pauses every topic a pattern has delivered. The showcase
  gains an activity consumer subscribed by pattern.
- **Dead-letter records.** `toDeadLetterMessage(context, error)` builds the dead
  letter for a failed message: its original key, value, and headers, plus
  Spring Kafka's `kafka_dlt-*` headers (original topic, partition, offset,
  timestamp, and consumer group; the exception's class, message, and stack
  trace) in Spring's encodings, so a dead-letter topic reads the same whichever
  side wrote it. `toDeadLetterMessages` does the same for a failed batch, and
  `readDeadLetterHeaders` decodes the headers back. They are primitives: the
  application still picks the topic and which failures qualify. The documented
  pattern is now an exception filter that injects `KafkaProducerService` — the
  transport awaits it, so a message commits only once its dead letter is
  written. The previous example forwarded only `String(error)`, losing the
  original message. Sample 03 dead-letters its poison payment this way, and a
  real-broker case proves the headers survive the round trip.
- **Retries back off.** A message — or a batch — whose failure maps to
  `'retry'` used to come straight back: Confluent's client redelivers it by
  seeking back, a flat ~0.5 s apart on a real broker, forever, so an outage
  meant two calls a second per stuck partition against whatever was failing.
  The transport now pauses only the failing partition for a delay — 1 s,
  doubling with each consecutive failure of the same message, up to 30 s — and
  resumes it when the delay is up, while the consumer's other partitions keep
  flowing. **This changes the default**; configure it with `retryBackoff`
  (`KafkaRetryBackoffOptions`), or pass `false` for the old immediate
  redelivery. The backoff never gives up on a message — that stays the error
  mapper's decision. `KafkaDriverConsumer` gains an optional `resume` next to
  `pause`; a custom driver without them keeps immediate redelivery. Two
  real-broker cases prove the growing delay (the old flat cadence fails them)
  and that a partition backing off neither stalls its siblings on a single
  worker nor has its record committed when the application shuts down.

### Changed

- **`KafkaSubscription.topics` is `(string | RegExp)[]`.** A custom driver's
  `subscribe` now receives the patterns an application declares (the samples'
  loopback brokers show both answers: the showcase matches them, the others
  refuse them). `InMemoryKafkaBroker` matches patterns on every delivery.
- **Both ends of the NestJS peer range are now CI legs.** The single
  `nestjs-latest-major` job that installed `^12` is replaced by a
  `nestjs-compat` matrix: an `11 floor` leg pinned exactly to `11.0.0` (the
  oldest graph the published `^11.0.0 || ^12.0.0` range can produce, with the
  reason next to the pin) and a `12` leg on `^12.0.0`. Each leg runs
  `scripts/check-nestjs-resolution.mjs`, which proves the exact version from
  inside every workspace and checks every peer range in the NestJS ecosystem
  against the final tree (npm overrides a peer conflict it can override with
  a warning and exit 0, and prints the same warning for transitional states
  that end coherent, so the final tree is the gate, not the install log).
  The same script runs against the lockfile in `release:check`. No published
  range changed.
- **The real-broker integration suite runs against Kafka 3.x and 4.x.** The
  `integration` CI job is a matrix over a single-node KRaft `3.8.1` and
  `4.3.1`, so every real-broker case — the broker restart and the
  `@nestjs/microservices` interop cases included — is proven on the Kafka 4
  line, which is KRaft-only and removed the old protocol API versions.
  `compose.yaml` takes a `KAFKA_IMAGE` override to run the 4.x end locally.

### Fixed

- **The release guide no longer states a stale version.** `website/docs/release.md`
  said the current published version was `0.3.0` at `0.5.1`, and its per-release
  list stopped at `0.3.0`: the README version gate never read that page. The
  gate now requires the page's current-version line and checks it; the
  duplicated list is replaced by a pointer to this changelog.
- **An async error mapper is awaited.** The transport compared the mapper's
  result without awaiting it, so an async mapper's promise never equalled
  `'retry'`: every message it saw was committed — before the dead-letter
  produce the documented pattern performs had finished, and even when that
  produce failed (an unhandled rejection after the commit). The documented
  example did not compile either, since the mapper type was synchronous.
  `KafkaErrorMapper` may now return a promise, the transport awaits it, and a
  mapper that throws or rejects leaves the message to be retried.
- **Graceful shutdown no longer commits records it did not process.** Once the
  drain began, a record the client still delivered was ignored — and returning
  from `eachMessage` without an error is how Confluent's client learns a record
  is processed, so it stored the offset and committed it on disconnect: a
  record fetched during the drain was lost on every redeploy under load (the
  new real-broker case lost one of eight on the old code). Shutdown now pauses
  every consumer before draining, so the client stops handing records over, and
  any record that still arrives is rejected, so the client seeks back instead of
  committing it. The pause is optional on the driver surface
  (`KafkaDriverConsumer.pause`); without it the rejection alone keeps every
  record, at the cost of one client error log line per late record. A record
  for a topic no handler routes is now acknowledged in batch mode as it already
  was per message — the dispatcher's comment claimed its offset stayed
  uncommitted, which was never true.
- **A batch that fails with `'retry'` is redelivered instead of committed.**
  The dispatcher resolved every offset of a batch while decoding it, before the
  handler ran. Confluent's client stores a resolved offset for commit at once
  and, when `eachBatch` throws, redelivers only what follows the last resolved
  offset — so a batch handler that failed with an error mapped to `'retry'` had
  its batch committed and never handed back. A batch is now resolved in full
  only after its handlers return (or fail with an error mapped to `'commit'`),
  and a `'retry'` resolves nothing, so the broker redelivers the whole batch. A
  real-broker case proves the redelivery and that the batch is committed once
  it succeeds. The docs no longer claim a partition revoked mid-batch "keeps the
  progress already made": a batch handler receives all its messages at once, so
  a batch is at-least-once and runs again in full after a retry or a revoke.

## 0.5.1

### Changed

- **NestJS 12 is supported.** The `@nestjs/common`, `@nestjs/core`, and
  `@nestjs/microservices` peer ranges widen from `^11.0.0` to
  `^11.0.0 || ^12.0.0`. NestJS 12 is ESM-only with an exports map, under which
  `@nestjs/common/interfaces` — a directory, and this package's only directory
  import into `@nestjs/*` — no longer resolves. That one import was the whole
  failure on 12: four sites, a `TS2307` on the build, and 10 of the 21 spec
  files unable to load (111 of 121 tests). Every other deep import names a
  file and still resolves. `Controller` is now a local
  alias (plain `object`, exactly what `@nestjs/common@12` declares), so the
  published `.d.ts` files no longer reference that path either. A new test
  scans every `@nestjs/*` deep import and requires it to name a file, and a
  dedicated CI leg installs 12 on top of the 11.x lockfile in every workspace
  and runs the unit suite, the build, and the sample matrix, so both ends of
  the range are tested. The devDependencies stay on 11.x. The 12 end of the
  range needs Node.js `>=22.12`, where `require(esm)` is no longer behind a
  flag; `engines` stays `>=22` because the 11 end does not need more. NestJS
  12 also reordered lifecycle hooks across providers; nothing here depends on
  a cross-provider hook order.

### Added

- **Request-reply, as an opt-in migration bridge** (ADR 0001,
  `docs/adr/0001-request-reply.md`). `@KafkaHandler` stays fire-and-forget and
  Kafka stays the event log it is; what this adds is the one piece a
  `@MessagePattern` / `ClientKafka.send()` application cannot safely hand-roll —
  making a reply reach the *instance* that asked, across rebalances, restarts,
  and N replicas behind a load balancer. Until then the migration guide told
  users to build that themselves, which was bad advice at scale.

  - Replying side: `@KafkaHandler(topic, { reply: true })` answers with the
    handler's post-enhancer return value, addressed by the request's own
    headers — so a replier needs no module configuration at all. `reply` with
    `batch`, and two repliers on one topic, are refused at bootstrap.
  - Requesting side: `KafkaRequestReplyService.request<T>()` with a 30s default
    timeout, per-call overrides, and `AbortSignal` support, plus the exported
    `KafkaReplyTimeoutError`, `KafkaReplyRemoteError`, `KafkaReplyAbortedError`,
    and `KafkaReplyDeliveryError`.
  - Routing: one shared reply topic, one single-member ephemeral consumer group
    per instance, correlation-id filtering. The correctness argument is an
    absence of machinery — a group of one has nothing to rebalance — and the
    cost is N-times reply fan-out, documented with arithmetic.
  - Interop: the default header keys are `@nestjs/microservices`' own, so a
    partially migrated fleet works in both directions with no configuration on
    either side. Pinned by contract tests that run a real `ServerKafka` and a
    real `ClientKafka` against a real broker.
  - The feature is inert at runtime until `requestReply` is configured, and the
    published package still ships `"dependencies": {}` — correlation ids come
    from `node:crypto`. `kafkajs` enters **dev**-only scope, for the interop
    contract tests.

  See `website/docs/request-reply.md`, including the section on when
  request-reply over Kafka is the wrong tool, and `sample/07-request-reply`.

### Fixed

- **`fromBeginning` is no longer passed to `subscribe()`.** `kafkajs` accepts it
  there; Confluent's compatibility layer rejects it outright with
  `ERR__INVALID_ARG` and reads it only at consumer creation. The reply consumer
  was the only caller, and the in-memory broker ignores subscribe options, so
  the real-broker suite was the first thing that could see it. The field on
  `KafkaSubscription` is now documented as unusable and deprecated.

## 0.5.0

### Added

- **Opt-in request-reply** ([ADR 0001](docs/adr/0001-request-reply.md)). Every
  `@MessagePattern` user of `@nestjs/microservices` was previously unable to
  migrate to this package at all: `ClientKafka.send()` is request-reply, and the
  migration guide's answer was to hand-roll correlation. Now
  `KafkaRequestReplyService.request<T>()` issues a request with a default 30s
  timeout and `AbortSignal` support, and `@KafkaHandler(topic, { reply: true })`
  answers with the handler's post-enhancer return value.

  `@KafkaHandler` stays fire-and-forget by default and the client side is inert
  until `requestReply` is configured, so nothing changes for existing users.
  Kafka-as-RPC remains an anti-pattern this package does not argue away — the
  feature is a bounded migration bridge, and the docs say when not to reach for
  it.

  **Routing:** one shared reply topic consumed by a unique single-member
  ephemeral consumer group per instance, filtered by correlation id. The
  official transport's partition-per-instance design needs a custom partition
  assigner `librdkafka` cannot express, couples partition count to replica
  count, and loses in-flight replies on rebalance. A group of one has nothing to
  rebalance. The cost is N× reply fan-out, which is linear, documented with
  arithmetic, and the reason the strategy seam exists.

  **Interop is proven byte-level against the real `@nestjs/microservices`**, in
  both directions, in CI: our `request()` answered by a `ServerKafka`
  `@MessagePattern` handler, and a real `ClientKafka.send()` answered by a
  `reply: true` handler. Header keys default to the official `kafka_*` names and
  are configurable.

  **The reply path is at-most-once and a timeout means "unknown outcome"** —
  never "it did not happen". There are no transport-level retries; re-sending is
  the caller's decision. The `errorMapper` contract is unchanged: `'commit'`
  sends an error reply, `'retry'` sends none and lets the broker redeliver.

### Fixed

- **The in-memory broker invented partitions from the array index** in
  per-message delivery, ignoring `message.partition` — while batch delivery read
  it correctly. Any test asserting per-message partitions was being told a
  number the producer never chose.

## 0.4.1

### Fixed

- **Undotted `librdkafka` properties were still unreachable.** 0.4.0 routed
  configuration by looking for a dot, on the reasoning that every `librdkafka`
  property is dotted. It is not: the client's own config types declare 32
  undotted properties, so `debug`, `log_level`, `retries`, `partitioner`,
  `enabled_events`, the `*_cb` callbacks and the flat `ssl_*` keys still landed
  inside `kafkaJS` and still failed at `connect()` with "The '<name>' property
  is not supported" — the exact failure 0.4.0 set out to remove. Notably
  `debug` is the property most used to diagnose the connection behaviour this
  package leans on.

  Those names are now routed explicitly, and a new test reads the *installed*
  client's type definitions and fails if the list falls behind a client
  release, so the table cannot rot silently. `acks` is deliberately excluded —
  it is the one undotted name the KafkaJS layer also accepts, and routing it
  would break configuration that works today.

- **The drift guard now actually runs in CI.** It skips wherever the optional
  Confluent peer is absent, which is every job except the integration one — so
  as first written it was a gate in name only. The integration job, the one
  place the peer is installed, now runs it as its own step
  (`npm run test:peer-drift`).

- **Docs no longer overclaim.** The resilience page said any `librdkafka`
  property could be set, which was untrue for exactly the properties above. It
  now describes what is actually routed and how the list is kept honest.

## 0.4.0

### Added

- **`librdkafka` tunables now actually reach the client.** Configuration passed
  to `client`, `producer`, and `consumer` was forwarded wholesale under the
  Confluent client's `kafkaJS` key, where the compatibility layer rejects raw
  dotted properties with "The '<name>' property is not supported." The escape
  hatch the config types advertised was therefore unusable: `reconnect.backoff.ms`,
  `socket.keepalive.enable`, `metadata.max.age.ms` and every other `librdkafka`
  property were unreachable. Options are now split on the dot — dotted properties
  go to the top level the client reads them from, KafkaJS-style options stay
  under `kafkaJS` — so both families can be mixed in one object.

- **Broker-restart recovery is proven, not asserted.** The real-broker
  integration suite restarts the broker container out from under a running
  application, severing every connection the client holds, then requires the same
  handler to receive a message published afterwards. Nothing in between restarts
  the application, re-creates the producer, or re-subscribes the consumer, so
  recovery has to come from the client itself. The case is gated on
  `KAFKA_RESTART_CONTAINER` naming a container the suite may restart, so pointing
  `KAFKA_BROKERS` at a shared or managed cluster never restarts anything.

- **Docs: a Resilience and Reconnection page** stating what recovers
  automatically, what the integration test proves, and — deliberately — what
  recovery does *not* promise: produce calls during an outage can still fail,
  redelivery remains at-least-once, and a rebalance can move partitions.

### Changed

- Docs: the version literals in prose told the wrong story — both READMEs
  announced `Status: 0.1.1`, `CONTRIBUTING.md` said the package was published at
  `0.1.x`, and the release guide still described the `0.1.0` release, while npm
  had `0.3.0`. All of them now state the published version, and the release guide
  summarizes what each release since `0.1.0` added. A new release gate,
  `npm run release:check:readme-version` (`scripts/check-readme-version.mjs`,
  wired into `release:check`), fails on any future drift: it reads the version
  from every non-private `packages/*/package.json`, checks the README `Status:`
  literals and the `CONTRIBUTING.md` release line against it, and rejects
  hardcoded `img.shields.io/badge/version-…` badges so version badges stay
  dynamic.

- Fixed a misleading error when the optional `@confluentinc/kafka-javascript`
  peer fails to load. It is a **native addon**, so a binary built for another
  Node.js major throws `ERR_DLOPEN_FAILED` even though the package is installed
  — and the driver reported every load failure as "is not installed", sending
  people to hunt a dependency problem they did not have. The two cases now read
  differently: a genuine `MODULE_NOT_FOUND` still says "not installed", while
  anything else says "installed but failed to load", quotes the underlying
  error (newlines collapsed, so the `NODE_MODULE_VERSION` diagnosis survives),
  and suggests rebuilding. The original error is still attached as `cause` in
  both cases.

- Tests: closed a mutation-testing gap in `defaultKafkaErrorMapper` — added a
  sub-4xx `HttpException` case proving only the 4xx band commits (everything
  else, including sub-400, is retried). Documented the one genuine equivalent
  mutant in `deserializeKafkaValue` (the `value === null` tombstone fast-path
  is redundant because `JSON.parse(null)` is `null`) with an inline
  Stryker-disable. No behavior or API change.
- Local full-mode verification and mutation testing (repo tooling; nothing
  ships in the package): `compose.yaml` + `npm run infra:up`/`infra:down`
  start a disposable single-node KRaft Kafka on `127.0.0.1:19094`,
  `npm run test:full` runs the gated real-broker integration suite against
  it, and Stryker mutation testing is available via `npm run test:mutation`
  (incremental) / `test:mutation:full` with `STRYKER_MUTATE` scoping and
  `STRYKER_WITH_INFRA=1` for broker-inclusive runs. All of it is opt-in and
  local-only — CI is unchanged and Docker-free. See the new "Local Full-Mode
  Verification" section in GUIDELINES_NEST_KAFKA.md.

## 0.3.0 - 2026-07-01

### Added

- **`InMemoryKafkaBroker.idle()`** — an awaitable settle point for tests. It
  resolves once every in-flight `@KafkaHandler` pipeline has settled, looping
  until the broker is quiet so cascaded dispatches are included (a handler
  fire-and-forgets an audit/DLQ produce, another consumer handles it, and so
  on down the chain). Tests using `KafkaTestModule` can replace fixed sleeps
  after `broker.emit(...)` / a producer send with `await broker.idle()`: it is
  exact, it resolves even when handlers throw (error mapping has already
  decided commit-vs-retry), and it does not stop consumption. Work a handler
  schedules outside the dispatch chain (a bare `setTimeout`) remains invisible
  to the broker. The production path is untouched — tracking lives entirely in
  the in-memory broker.

## 0.2.0 - 2026-06-23

### Changed

- **BREAKING (testing entrypoint).** The testing utilities — `KafkaTestModule`,
  `InMemoryKafkaBroker`, `createMockKafkaProducer`/`createMockTransaction`,
  `InjectKafkaTestBroker`, and the `KAFKA_TEST_BROKER` token — are no longer
  re-exported from the package root. Import them from the new
  **`@nest-native/kafka/testing`** entrypoint instead. This keeps test
  scaffolding (the in-memory broker, mock producer) out of consumers' production
  import surface and bundles. Runtime exports (`KafkaModule`,
  `KafkaProducerService`, decorators, driver, tokens) are unchanged.

### Added

- A `./testing` export subpath (`@nest-native/kafka/testing`) for the testing
  utilities.

## 0.1.1 - 2026-06-15

A documentation-truth and CI-hardening release. No public API changes.

### Added

- A real-broker CI integration test (`packages/kafka/test/kafka.integration.spec.ts`)
  and a `test:integration` npm script, gated on `KAFKA_BROKERS`. A dedicated
  `integration` CI job stands up a single-node KRaft Kafka (`apache/kafka`) and
  runs a real produce → consume round-trip, a transactional commit via
  `KafkaProducerService.transactional`, and per-topic concurrency with durable
  offset commits against the live broker. The suite is skipped when
  `KAFKA_BROKERS` is unset, so it never affects the 100% coverage gate, and it
  installs the optional `@confluentinc/kafka-javascript` peer on-demand (the
  published package still keeps `"dependencies": {}`).

### Docs

- Dropped the stale "scaffold / under construction" framing from the root
  `README.md` (removed the scaffold status badge, the warning block, and the
  "consumer decorators and the producer service are not implemented yet" line;
  reframed the milestone roadmap as "what shipped in v0.1"; added docs and
  downloads badges) and from `CONTRIBUTING.md`. Documented that
  `@confluentinc/kafka-javascript` stays an optional peer but is required for
  real (non-test) usage. Reconciled `website/docs/quality-and-ci.md` so the
  real-broker integration claim is accurate.

## 0.1.0 - 2026-06-14

First published release. The full v1 surface — the module, the producer service,
consumer decorators with the complete Nest enhancer pipeline, the parameter
decorators, error mapping, batch consumption with per-topic concurrency, the
transactional producer, `KafkaTestModule`, the migration guide, and the
documentation site — is in place. The published package keeps `"dependencies": {}`.

### Added

- A Docusaurus documentation site under `website/` covering getting started, the
  core API (module, producer, consumers, parameter decorators), the correctness
  guarantees (error mapping `nestjs/nest#9679`, batch + per-topic concurrency
  `nestjs/nest#12703`, rebalance-safe offsets `nestjs/nest#12355`, transactions,
  graceful shutdown), testing, the migration guide, the sample catalog, and the
  project reference. CI gains a `docs-site` build job and a `deploy-docs` workflow
  that publishes the site to GitHub Pages; `npm run ci` now runs `ci:docs` and a
  docs supply-chain audit alongside the package checks.
- `@KafkaConsumer(topic?, options?)` (class) and `@KafkaHandler(topic?, options?)`
  (method) decorators that register Kafka consumers and route messages to handler
  methods. Handlers run through the full Nest enhancer pipeline — `@UseGuards`,
  `@UseInterceptors`, `@UsePipes`, and `@UseFilters` all work, exactly as they do
  for `@nestjs/microservices` handlers — and request-scoped consumers resolve a
  fresh instance per consumed message.
- `KafkaContext`, the raw transport context exposed as the handler's second
  argument and through `ExecutionContext.switchToRpc().getContext()`.
- The driver gains `createConsumer(config?)`; the default Confluent driver
  forwards the resolved consumer group and advanced options to the client.
- Samples: `00-showcase` (producer + consumer across two feature modules with the
  full enhancer pipeline, request-scoped DI, and a chained consumer) and
  `02-consumer-enhancers` (a focused guard/interceptor/pipe/filter walkthrough).
- Batch consumption: `@KafkaHandler(topic?, { batch: true })` runs once per
  fetched topic-partition batch, with `@KafkaMessage()` resolving to the array of
  deserialized payloads and the new `@KafkaBatch()` decorator (and
  `KafkaBatchContext`) exposing the raw `KafkaConsumerBatch`.
- Per-topic concurrency (`nestjs/nest#12703`): a `concurrency` option on
  `KafkaModule.forRoot`, `@KafkaConsumer`, and `@KafkaHandler` sets the consumer's
  `partitionsConsumedConcurrently` (default `1`, strict per-partition ordering).
- Backpressure: a `maxInFlight` option (module / consumer / handler) caps how many
  messages or batches a consumer processes at once (default uncapped).
- Rebalance-safe batch offsets (`nestjs/nest#12355`): batch consumers resolve each
  message's offset as it is processed instead of relying on the client's
  all-or-nothing batch auto-resolve.
- Sample `04-batch-concurrency` demonstrating batch consume, per-topic
  concurrency, and rebalance-safe offset resolution; the showcase gains an
  `analytics` batch consumer.
- Transactional producer helper: `KafkaTransaction` gains `sendOffsets` for the
  consume-process-produce ("read-process-write") pattern, with the
  `KafkaTransactionOffsets` / `KafkaTopicOffsets` / `KafkaPartitionOffset` types
  modelling Confluent's shape (the live `consumer` object, not kafkajs's
  `consumerGroupId` string). `KafkaProducerService.transactional` commits on
  success and aborts on throw, and now preserves the original error (attaching a
  failed abort as its `cause`) so neither error is lost. `KafkaProducerConfig`
  documents `transactionalId`. Sample `05-transactions` isolates the helper
  (atomic multi-topic write, abort-on-throw, and `sendOffsets`); the showcase's
  `OrdersService.placeOrder` now publishes transactionally.
- Testing utilities, re-exported from the package root: `KafkaTestModule`
  (`forRoot` / `forRootAsync`) runs the whole transport — producer service, the
  `@KafkaConsumer` enhancer pipeline, batch consumption, transactions, graceful
  shutdown — against an in-memory `InMemoryKafkaBroker`, with no real broker and
  no native `librdkafka`. The broker is injectable via the `KAFKA_TEST_BROKER`
  token or `@InjectKafkaTestBroker()` and exposes `emit()` to inject consumed
  messages and `getSent()` / `getSentTo()` to assert on produced ones.
  `createMockKafkaProducer()` / `createMockTransaction()` provide recording
  producer mocks for unit-testing services that inject the producer without a Nest
  module.
- A migration guide from `@nestjs/microservices`'s Kafka transport
  (`docs/migration-from-nestjs-microservices.md`): the decorator/parameter/
  producer mapping plus the behavioural deltas (explicit serialization, exception
  mapping `nestjs/nest#9679`, per-topic concurrency `nestjs/nest#12703`,
  rebalance-safe batch offsets `nestjs/nest#12355`, the Confluent `sendOffsets`
  shape, and backpressure). Sample `06-microservice-migration` ports a handler
  end-to-end and validates it with `KafkaTestModule`.

## 0.0.0 - 2026-06-13

### Added

- Initial repository scaffold (`v0.0.1-scaffold` milestone).
- npm workspace skeleton for `@nest-native/kafka` with `node:test` + `c8`
  coverage (enforced at 100%), ESLint + SonarJS cognitive-complexity gate
  (threshold `15`), `tsc`-only build, package tarball validation, README link
  validation, and a high-severity supply-chain audit.
- `KafkaModule` shell exposing `KafkaModule.forRoot()`,
  `KafkaModule.forRootAsync()`, and `KafkaModule.forFeature()`. `forRoot` and
  `forRootAsync` return a global `DynamicModule` that provides the resolved
  module options; `forFeature` returns a non-global module that registers and
  exports the supplied handler classes. The consumer decorators
  (`@KafkaConsumer`, `@KafkaHandler`), parameter decorators (`@KafkaMessage`,
  `@KafkaHeaders`, `@KafkaContext`), and `KafkaProducerService` are
  intentionally not yet implemented.
- CI for build, typecheck, and coverage on Node.js 20 and 22, sticky PR
  comments for coverage, test performance, and cognitive complexity, plus
  release and supply-chain checks.

The published package keeps `"dependencies": {}`. The Confluent client
(`@confluentinc/kafka-javascript`) and the NestJS packages are declared as
`peerDependencies`. The native Confluent client is a peer-only dependency and is
intentionally not installed at this milestone.
