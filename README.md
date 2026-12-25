# @nest-native/kafka

<p align="center">Decorator-first NestJS Kafka integration built on Confluent's officially supported @confluentinc/kafka-javascript client.</p>

<p align="center">
  <a href="https://www.npmjs.com/package/@nest-native/kafka"><img src="https://img.shields.io/npm/v/@nest-native/kafka.svg" alt="NPM Version" /></a>
  <a href="https://www.npmjs.com/package/@nest-native/kafka"><img src="https://img.shields.io/npm/dm/@nest-native/kafka.svg" alt="NPM Downloads" /></a>
  <a href="https://opensource.org/licenses/MIT"><img src="https://img.shields.io/badge/license-MIT-green.svg" alt="Package License" /></a>
  <img src="https://img.shields.io/badge/coverage-100%25-brightgreen.svg" alt="Test Coverage" />
  <a href="https://nest-native.dev/kafka/"><img src="https://img.shields.io/badge/docs-%40nest--native%2Fkafka-0f766e.svg" alt="Documentation" /></a>
</p>

> [!NOTE]
> **Status: `0.8.0` (`0.x`).** Functional and fully tested (100% coverage), and
> usable today — but the public API may still change before `1.0`. Per semver,
> `0.x` minor releases can include breaking changes, so pin a version. See the
> [support policy](https://nest-native.dev/kafka/support-policy). The initial
> `0.x` release covers the module
> (`KafkaModule.forRoot()` / `forRootAsync()` / `forFeature()`), the
> `KafkaProducerService` (`send`, `sendBatch`, `transactional`),
> `@InjectKafkaProducer()`, the consumer decorators (`@KafkaConsumer`,
> `@KafkaHandler`) with the full Nest enhancer pipeline, the parameter decorators
> (`@KafkaMessage`, `@KafkaHeaders`, `@KafkaCtx`, `@KafkaBatch`), error mapping,
> graceful shutdown, batch consumption, per-topic concurrency, backpressure, the
> testing utilities (`KafkaTestModule`, `InMemoryKafkaBroker`,
> `createMockKafkaProducer`), the sample catalog, and the
> [documentation site](https://nest-native.dev/kafka/). The published package keeps
> `"dependencies": {}`.

## What This Is

`@nest-native/kafka` is a community NestJS integration for Kafka consumers and
producers built on Confluent's officially supported
[`@confluentinc/kafka-javascript`](https://github.com/confluentinc/confluent-kafka-javascript)
client. The goal is a decorator-first, Nest-native transport that preserves the
`@MessagePattern` / `@EventPattern` ergonomics of `@nestjs/microservices` so
teams can migrate — while keeping the **full Nest enhancer pipeline** (guards,
pipes, interceptors, filters) intact on handler methods.

It is a transport-only integration. It wraps the Confluent client; it does not
re-implement or hide it.

`@KafkaHandler` is fire-and-forget by default, and Kafka stays the event log it
is. `@MessagePattern`'s request/reply semantics are available as an **opt-in
bridge** (`@KafkaHandler(topic, { reply: true })` plus
`KafkaRequestReplyService`) so migrating applications are not blocked on the one
piece that is unsafe to hand-roll — routing a reply back to the *instance* that
asked. Its costs are stated plainly in
[the request-reply guide](website/docs/request-reply.md): the reply path is
at-most-once, a timeout means the outcome is unknown, and reply fan-out is
N-times per replica.

## Why

The official `@nestjs/microservices` Kafka transport is built on `kafkajs`,
which the community widely treats as effectively unmaintained (see
[`nestjs/nest#13223`](https://github.com/nestjs/nest/issues/13223), where
Confluent staff offered their client as the replacement). The official transport
also carries unresolved correctness issues:

- **Sequential per-topic processing** ([`#12703`](https://github.com/nestjs/nest/issues/12703))
- **Rebalance hangs** ([`#12355`](https://github.com/nestjs/nest/issues/12355))
- **Exception swallowing** ([`#9679`](https://github.com/nestjs/nest/issues/9679))

This package's headline differentiators:

- **Confluent client, not kafkajs:** built on the officially supported,
  actively maintained `@confluentinc/kafka-javascript` (v1.9+).
- **Rebalance-safe consumption:** offsets commit only after a successful handler
  return; in-flight messages complete or are explicitly aborted.
- **Per-topic concurrency:** addresses `#12703` with a documented default and an
  opt-out, instead of forced sequential processing.
- **A documented migration path** from the `@nestjs/microservices` Kafka
  transport.

## Compatibility

| Runtime | Supported line |
| --- | --- |
| Node.js | `>=22` (`>=22.12` with NestJS 12 — see the note below the table) |
| NestJS | `^11.0.0 \|\| ^12.0.0` |
| `@confluentinc/kafka-javascript` | `^1.9` (pin major; tracks librdkafka) |
| `@nestjs/outbox` | `^0.1.0 \|\| ^1.0.0`, optional, for `@nest-native/kafka/outbox` |
| `@platformatic/kafka` | `^2.23.0`, optional, for `@nest-native/kafka/platformatic` (Node.js `>=22.22`) |
| Validation | class-validator and Zod, both app-owned |

NestJS 11 runs on any Node.js `>=22`. NestJS 12 is ESM-only, and this package
loads it through Node's `require(esm)`, which is behind a flag before Node.js
22.12.0 — so the 12 end of the range needs Node.js `>=22.12`. `engines` stays
`>=22` because the 11 end does not need more.

The published package keeps `"dependencies": {}`. The Confluent client and the
NestJS packages are declared as `peerDependencies`, so applications install only
the ecosystems they actually use.

## Repository Layout

This repository contains:

- [`packages/kafka`](packages/kafka): the `@nest-native/kafka` integration package
- [`sample`](sample): the runnable sample catalog (producer basics, consumer
  enhancers, headers/context/errors, batch + concurrency, transactions, the
  `@nestjs/microservices` migration, request-reply, and the transactional
  outbox)
- [`website`](website): the [documentation site](https://nest-native.dev/kafka/) source
- [`scripts`](scripts): quality, coverage, complexity, and release-check helpers
- [`CONTRIBUTING.md`](CONTRIBUTING.md): contributor workflow, including the
  sample/library PR separation rule
- [`CHANGELOG.md`](CHANGELOG.md): release history and unreleased changes
- [`SECURITY.md`](SECURITY.md): vulnerability reporting and project security boundaries
- [`GUIDELINES_NEST_KAFKA.md`](GUIDELINES_NEST_KAFKA.md): the project constitution

## Installation

```bash
npm i @nest-native/kafka @confluentinc/kafka-javascript
```

Required peers:

```bash
npm i @nestjs/common @nestjs/core @nestjs/microservices reflect-metadata rxjs
```

## Usage

Wire the module with your broker connection:

```ts
import { Module } from '@nestjs/common';
import { KafkaModule } from '@nest-native/kafka';

@Module({
  imports: [
    KafkaModule.forRoot({
      clientId: 'orders-service',
      client: { brokers: ['localhost:9092'] },
    }),
  ],
})
export class AppModule {}
```

Async configuration is supported through `KafkaModule.forRootAsync()`:

```ts
KafkaModule.forRootAsync({
  inject: [ConfigService],
  useFactory: (config: ConfigService) => ({
    clientId: config.getOrThrow('KAFKA_CLIENT_ID'),
    client: { brokers: config.getOrThrow('KAFKA_BROKERS').split(',') },
  }),
});
```

Publish messages with the injected `KafkaProducerService`, and consume them with
`@KafkaConsumer` / `@KafkaHandler` classes that run through the full Nest enhancer
pipeline (guards, interceptors, pipes, filters):

```ts
import { Injectable } from '@nestjs/common';
import {
  KafkaConsumer,
  KafkaHandler,
  KafkaMessage,
  KafkaProducerService,
} from '@nest-native/kafka';

@Injectable()
export class OrdersService {
  constructor(private readonly producer: KafkaProducerService) {}

  placeOrder(id: string) {
    return this.producer.send({
      topic: 'orders.placed',
      messages: [{ key: id, value: JSON.stringify({ id }) }],
    });
  }
}

@Injectable()
@KafkaConsumer('orders.placed', { groupId: 'orders-service' })
export class OrdersConsumer {
  @KafkaHandler()
  handle(@KafkaMessage() order: { id: string }) {
    // runs after guards, interceptors, and pipes; exception filters wrap it
  }
}
```

Feature modules register their consumer/handler classes through
`KafkaModule.forFeature()`:

```ts
@Module({
  imports: [KafkaModule.forFeature([OrdersConsumer])],
})
export class OrdersModule {}
```

`forRoot` and `forRootAsync` return a global `DynamicModule` by default — pass
`isGlobal: false` to scope them to a single module boundary. `forFeature`
returns a non-global module that registers and exports the supplied handlers.

The full API — transactions, batch consumption, per-topic concurrency, error
mapping, graceful shutdown, the parameter decorators, and the testing utilities —
is covered in the package [README](packages/kafka/README.md) and the
[documentation site](https://nest-native.dev/kafka/).

## Transactional Outbox

`@nest-native/kafka/outbox` ships `KafkaOutboxTransport`, a transport for the
official [`@nestjs/outbox`](https://www.npmjs.com/package/@nestjs/outbox) relay
that publishes through this package's producer — where the official route to
Kafka is `ClientProxyTransport` over a kafkajs `ClientKafka`:

```ts
import { KafkaOutboxTransport } from '@nest-native/kafka/outbox';
import { OutboxModule } from '@nestjs/outbox';

OutboxModule.forRoot({ transports: { kafka: KafkaOutboxTransport } });
```

By default it produces the official transport's record byte for byte, so
consumers of that path keep working; `toRecord` changes the wire. A record
Kafka can never accept is dead-lettered at once, anything else is retried, and
delivery is at-least-once, so consumers deduplicate by the envelope's `id` with
`OutboxInbox`. `@nestjs/outbox` is an optional peer, loaded only by this
entrypoint. See [the outbox guide](website/docs/outbox.md) and
[`sample/08-outbox`](sample/08-outbox).

## Without a Native Addon

`@nest-native/kafka/platformatic` runs the same transport on
[`@platformatic/kafka`](https://github.com/platformatic/kafka), a Kafka client
written in JavaScript, instead of Confluent's `librdkafka` binding:

```ts
import { createPlatformaticDriver } from '@nest-native/kafka/platformatic';

KafkaModule.forRoot({
  client: { brokers: ['localhost:9092'] },
  driverFactory: createPlatformaticDriver,
});
```

The whole real-broker suite runs on both drivers in CI. This one refuses topic
patterns and `librdkafka` properties, which its client cannot honour. See
[the driver guide](website/docs/platformatic-driver.md), and
[the footprint page](website/docs/footprint.md) for what each client costs in
memory and threads.

## Resilience

Broker reconnection, metadata refresh, and consumer-group re-join are handled by
`librdkafka` underneath the Confluent client — not by this package and not by
your application. When a broker restarts, the same Nest application, the same
`KafkaProducerService`, and the same consumers recover on their own.

That is asserted rather than claimed: the integration suite restarts the broker
container out from under a running application and requires the same handler to
receive a message published afterwards. Raw `librdkafka` tunables
(`reconnect.backoff.ms`, `socket.keepalive.enable`, `debug`, …) can be set
alongside the KafkaJS-style options — see
[Resilience and Reconnection](https://nest-native.dev/kafka/docs/resilience).

## Quality Gates

The repository ships the same review posture as its sibling `@nest-native`
packages, using `node:test` and `c8`:

- package build and typecheck on Node.js 22 and 24; tests and coverage, and
  every other job, on Node.js 22
- coverage with `c8`, enforced at 100% for statements, branches, functions, and lines
- sticky PR comments for coverage, test performance, and cognitive complexity
- cognitive complexity enforcement with Biome, threshold `15`
- package tarball validation and README link validation
- supply-chain audit for high-severity issues
- a NestJS compatibility matrix that installs the older end of the published
  peer range on top of the 12.x lockfile (`--no-save`, every workspace) —
  `11.0.0` pinned exactly, and the newest `^11` — proves the resolved version and every `@nestjs/*`
  peer range from inside every workspace, and runs the unit suite and the
  sample matrix against it, so both ends of the range are tested claims
- a real-broker integration job that runs a produce → consume round-trip, a
  transactional commit, per-topic concurrency, batch redelivery after a
  `'retry'`, a mid-stream graceful shutdown that loses nothing, a retry
  backoff that pauses only the failing partition, a dead-letter round trip,
  a pattern subscription that picks up a topic created while running, a health
  indicator that reports a frozen broker down, the outbox transport (a relay
  publish, byte parity with the official `ClientKafka` path, and permanent
  refusals dead-lettered at once), and a **broker restart** against
  a single-node KRaft Kafka, once on 3.x and once on 4.x (skipped locally unless `KAFKA_BROKERS` is set;
  the restart case additionally needs `KAFKA_RESTART_CONTAINER`)

Run the local gate with:

```bash
npm run ci
```

Two **optional, local-only** layers sit on top (neither runs in CI, and forks
work without them):

- **Full mode** — `npm run infra:up && npm run test:full` runs the gated
  real-broker integration suite against a disposable single-node KRaft Kafka
  (`compose.yaml`, host port `127.0.0.1:19094`), and fails if any of it
  skipped; `npm run infra:down` cleans up.
- **Mutation testing** — `npm run test:mutation` (incremental Stryker run;
  `test:mutation:full` re-tests everything). Scope with `STRYKER_MUTATE`,
  include the real-broker suite with `STRYKER_WITH_INFRA=1`.

Details — including the pre-PR ritual and agent instructions — in
[GUIDELINES_NEST_KAFKA.md](GUIDELINES_NEST_KAFKA.md#local-full-mode-verification-optional-infra--mutation-testing).

## Initial release scope (0.x)

The initial `0.x` release covers:

1. **The module** — `KafkaModule.forRoot()` / `forRootAsync()` / `forFeature()`,
   the Kafka driver, and the shared producer.
2. **Producer service** — `KafkaProducerService` (`send`, `sendBatch`,
   `transactional`) and `@InjectKafkaProducer()` for the raw Confluent producer.
3. **Consumers** — `@KafkaConsumer` + `@KafkaHandler` with the full Nest enhancer
   pipeline (guards, interceptors, pipes, filters) and request-scoped DI.
4. **Parameter decorators, error mapping, graceful shutdown** — `@KafkaMessage`,
   `@KafkaHeaders`, `@KafkaCtx`, `@KafkaBatch`; commit-or-retry error mapping
   (`#9679`); in-flight draining on shutdown.
5. **Batch consume + per-topic concurrency** — addresses sequential per-topic
   processing (`#12703`); a batch commits only after it is handled, and a
   `'retry'` hands the whole batch back; plus backpressure.
6. **Transactional producer helper** — `transactional(work)` with `sendOffsets`
   for the consume-process-produce pattern.
7. **Testing utilities** — `KafkaTestModule`, `InMemoryKafkaBroker`,
   `createMockKafkaProducer`, and a migration guide from `@nestjs/microservices`.
8. **Opt-in request-reply** — `@KafkaHandler(topic, { reply: true })` and
   `KafkaRequestReplyService.request()`, wire-compatible with
   `@nestjs/microservices` in both directions. Off unless configured.
9. **Documentation site and the sample catalog**, plus a real-broker CI
   integration test running against a single-node KRaft Kafka.

See [CHANGELOG.md](CHANGELOG.md) for the per-release detail.

## License

[MIT](LICENSE) © 2026 Rodrigo Nogueira.

Part of the [nest-native](https://nest-native.dev/) family of NestJS
integrations.
