# @nest-native/kafka

<p align="center">Decorator-first NestJS Kafka integration built on Confluent's officially supported @confluentinc/kafka-javascript client.</p>

<p align="center">
  <a href="https://www.npmjs.com/package/@nest-native/kafka"><img src="https://img.shields.io/npm/v/@nest-native/kafka.svg" alt="NPM Version" /></a>
  <a href="https://opensource.org/licenses/MIT"><img src="https://img.shields.io/badge/license-MIT-green.svg" alt="Package License" /></a>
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
> graceful shutdown, batch consumption, per-topic concurrency, backpressure, and
> the testing utilities (`KafkaTestModule`, `InMemoryKafkaBroker`,
> `createMockKafkaProducer`). The [documentation site](https://nest-native.github.io/kafka/)
> covers the whole surface.

## What This Is

`@nest-native/kafka` is a community NestJS integration that will make Kafka
consumers and producers feel like a first-class Nest transport — preserving the
`@MessagePattern` / `@EventPattern` ergonomics of `@nestjs/microservices` while
solving the correctness gaps the kafkajs-based official transport accumulated
(sequential per-topic processing, rebalance hangs, exception swallowing).

The headline goal: a decorator-first transport built on Confluent's officially
supported `@confluentinc/kafka-javascript` client, with the full Nest enhancer
pipeline (guards, pipes, interceptors, filters) intact on handler methods.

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

The published package has no runtime dependencies. The Confluent client and the
NestJS packages are declared as `peerDependencies`, so applications install only
the ecosystems they actually use.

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

Publish messages with the injected `KafkaProducerService`. It connects when the
module initialises and disconnects on graceful shutdown:

```ts
import { Injectable } from '@nestjs/common';
import { KafkaProducerService } from '@nest-native/kafka';

@Injectable()
export class OrdersService {
  constructor(private readonly producer: KafkaProducerService) {}

  async placeOrder(id: string): Promise<void> {
    // Single topic
    await this.producer.send({
      topic: 'orders.placed',
      messages: [{ key: id, value: JSON.stringify({ id }) }],
    });

    // Many topics in one call
    await this.producer.sendBatch({
      topicMessages: [
        { topic: 'orders.placed', messages: [{ value: id }] },
        { topic: 'audit.log', messages: [{ value: `order ${id}` }] },
      ],
    });

    // Transactional: commits on success, aborts on throw
    await this.producer.transactional(async tx => {
      await tx.send({ topic: 'orders.placed', messages: [{ value: id }] });
    });
  }
}
```

For low-level access to the raw Confluent producer, inject it directly with
`@InjectKafkaProducer()`.

### Transactions

`transactional(work)` runs `work` inside one Kafka transaction: it commits when
`work` resolves and aborts — delivering nothing — when it throws, re-raising the
original error. Configure a `transactionalId` to make the shared producer
transactional (Confluent's client then also enables idempotence):

```ts
KafkaModule.forRoot({
  client: { brokers: ['localhost:9092'] },
  producer: { transactionalId: 'orders-producer' }, // unique per producer instance
});
```

```ts
// Atomic across topics: both writes land, or neither does.
await this.producer.transactional(async tx => {
  await tx.send({ topic: 'orders.placed', messages: [{ value: id }] });
  await tx.sendBatch({
    topicMessages: [{ topic: 'orders.audit', messages: [{ value: `placed ${id}` }] }],
  });
});
```

For the consume-process-produce ("read-process-write") pattern, commit the
consumer's offset inside the same transaction with `sendOffsets`, so the produced
message and the consumed offset commit atomically — exactly-once across the
consume → produce step:

```ts
await this.producer.transactional(async tx => {
  await tx.send({ topic: 'receipts.issued', messages: [{ value: receipt }] });
  await tx.sendOffsets({
    consumer, // the live consumer object (see migration note below)
    topics: [
      {
        topic: 'payments.captured',
        // commit "next offset to read" = consumed offset + 1
        partitions: [{ partition, offset: String(Number(offset) + 1) }],
      },
    ],
  });
});
```

> **Migration note (kafkajs → Confluent).** `sendOffsets` takes the live
> `consumer` object in `@confluentinc/kafka-javascript`, not the
> `consumerGroupId` string kafkajs used. The package's `KafkaTransactionOffsets`
> type models the Confluent shape.

If the abort itself fails while unwinding a failed `work`, the original error
still surfaces with the abort failure attached as its `cause`, so neither error
is lost. The package wraps only what the client provides — it does not add
exactly-once helpers beyond Confluent's transactions.

### Consuming messages

Mark a class with `@KafkaConsumer` and its methods with `@KafkaHandler`. The
methods run through the full Nest enhancer pipeline — `@UseGuards`,
`@UseInterceptors`, `@UsePipes`, `@UseFilters` — exactly as they do for an HTTP
controller or a `@nestjs/microservices` handler. The parsed payload is the first
argument and the raw `KafkaContext` is the second:

```ts
import { Injectable, UseGuards } from '@nestjs/common';
import { KafkaConsumer, KafkaContext, KafkaHandler } from '@nest-native/kafka';

@Injectable()
@KafkaConsumer('orders.placed', { groupId: 'orders-service' })
@UseGuards(TenantGuard)
export class OrdersConsumer {
  @KafkaHandler()
  handle(order: OrderPlaced, context: KafkaContext): void {
    // runs after guards, interceptors, and pipes; exception filters wrap it
    console.log(`order on ${context.getTopic()}`, order);
  }
}
```

Register the consumer (and any guard/interceptor/pipe/filter classes it uses) as
providers, then list it in `KafkaModule.forFeature([OrdersConsumer])` or directly
in a module's `providers`. Consumers in the same consumer group share a single
Confluent consumer so partitions balance across instances. The payload is
JSON-parsed by default, falling back to the decoded string for non-JSON values;
header conventions stay neutral.

A topic may also be a `RegExp` — `@KafkaConsumer(/^orders\.[a-z]+$/)` — to consume
every matching topic, including ones created while the application runs. It must
start with `^`, carry no flags, and stay within POSIX extended syntax (`[0-9]`,
not `\d`): `librdkafka` matches the subscription that way. Bootstrap refuses
anything else, and `reply: true` on a pattern.

### Parameter decorators

Instead of the positional `(payload, context)` arguments you can decorate
individual parameters, mirroring `@Payload()` / `@Ctx()` from
`@nestjs/microservices`. The decorators participate in the enhancer pipeline, so
param-level pipes run just as they do on an HTTP controller argument:

```ts
import { ParseIntPipe } from '@nestjs/common';
import {
  KafkaConsumer,
  KafkaContext,
  KafkaCtx,
  KafkaHandler,
  KafkaHeaders,
  KafkaMessage,
  KafkaMessageHeaders,
} from '@nest-native/kafka';

@KafkaConsumer('orders.placed')
export class OrdersConsumer {
  @KafkaHandler()
  handle(
    @KafkaMessage() order: OrderPlaced, // whole parsed payload
    @KafkaMessage('id') id: string, // one payload property
    @KafkaHeaders() headers: KafkaMessageHeaders, // all headers (empty if none)
    @KafkaHeaders('trace-id') traceId: string | Buffer, // one header by key
    @KafkaCtx() context: KafkaContext, // topic, partition, raw message, headers
  ): void {}
}
```

### Error mapping

When a handler throws and no `@UseFilters` exception filter handles it, the
transport maps the error to consumer behaviour instead of swallowing it
(`nestjs/nest#9679`):

- A 4xx `HttpException` (e.g. `BadRequestException`) is a non-retryable client
  error, so the offset is committed — a poison message is acknowledged instead of
  redelivered forever.
- Any other error (a 5xx `HttpException`, an `RpcException`, or an arbitrary
  thrown value) is treated as transient and retried: the offset is left
  uncommitted so the broker redelivers.

Retries back off: the failing partition is paused for 1 s, doubling with each
consecutive failure of the same message up to 30 s, while the consumer's other
partitions keep flowing (`retryBackoff`, or `false` to redeliver immediately).

Dead letters are a pattern the package gives primitives for: `toDeadLetterMessage`
builds a failed message's dead-letter record (the original record plus Spring
Kafka's `kafka_dlt-*` headers) and `readDeadLetterHeaders` decodes one. Produce
it from an exception filter, which the transport awaits before committing.

Override the policy with your own mapper, which may be async and is awaited:

```ts
KafkaModule.forRoot({
  client: { brokers: ['localhost:9092'] },
  errorMapper: (error, context) => (isFatal(error) ? 'commit' : 'retry'),
});
```

### Batch consumption and per-topic concurrency

Opt a handler into batch mode to process a whole fetched topic-partition batch at
once instead of one message at a time. `@KafkaMessage()` then resolves to the
array of deserialized payloads, and `@KafkaBatch()` resolves to the raw
`KafkaConsumerBatch` (topic, partition, original messages with keys, headers, and
offsets):

```ts
@KafkaConsumer('metrics', { groupId: 'aggregator', concurrency: 2 })
export class MetricsConsumer {
  @KafkaHandler(undefined, { batch: true }) // inherits the consumer's topic
  aggregate(
    @KafkaMessage() metrics: Metric[],
    @KafkaBatch() batch: KafkaConsumerBatch,
  ) {
    // runs once per fetched batch; batch.partition is the source partition
  }
}
```

- **Per-topic concurrency (`nestjs/nest#12703`).** `concurrency` sets the
  consumer's `partitionsConsumedConcurrently`. The default is `1` (strict
  per-partition ordering); raising it processes partitions concurrently while
  preserving order within each partition. Resolution is handler → consumer →
  `KafkaModule.forRoot({ concurrency })` → `1`.
- **Batch offsets.** A batch is the unit of work: its offsets are resolved only
  after the handler returns (or fails with an error mapped to `'commit'`), and a
  `'retry'` hands the whole batch back. A redelivered batch runs again in full,
  so make batch handlers idempotent. (`nestjs/nest#12355`, a rebalance loop in
  the official transport's custom reply-partition assigner, cannot occur: this
  package uses the client's standard assignors.)
- **Backpressure.** `maxInFlight` caps how many messages/batches a consumer
  processes at once, so a fast broker cannot overwhelm slow handlers. The default
  is uncapped (`0`); it resolves handler → consumer → module the same way as
  `concurrency`.
- Per-message and batch handlers in the same group always run on separate Kafka
  consumers, because a consumer runs either `eachMessage` or `eachBatch`.

### Graceful shutdown

On `app.close()` the transport stops accepting newly delivered messages, drains
the messages (and batches) already in flight so no handler is interrupted
mid-message, then disconnects every consumer. Enable Nest's shutdown hooks
(`app.enableShutdownHooks()`) for it to run on `SIGTERM`/`SIGINT`.

### Health checks

`KafkaHealthIndicator` reports whether the cluster is reachable, in the result
shape `@nestjs/terminus` expects, so `this.health.check([() =>
this.kafka.isHealthy('kafka')])` works without this package depending on
terminus. The check is a metadata round trip under a timeout (5 s) — never
`connect()`, which succeeds against a broker that is down — and a client that
failed is replaced before the next check.

### Testing without a broker

Use `KafkaTestModule` in place of `KafkaModule` to run the whole transport —
producer service, the `@KafkaConsumer` pipeline, batch consumption, transactions,
graceful shutdown — against an in-memory `InMemoryKafkaBroker`. No real broker, no
native `librdkafka`, no `KAFKA_BROKERS` env required:

```ts
import { Test } from '@nestjs/testing';
import {
  InMemoryKafkaBroker,
  KAFKA_TEST_BROKER,
  KafkaTestModule,
} from '@nest-native/kafka/testing';

const moduleRef = await Test.createTestingModule({
  imports: [KafkaTestModule.forRoot(), OrdersModule],
}).compile();
await moduleRef.init(); // fires onApplicationBootstrap; consumers subscribe

const broker = moduleRef.get<InMemoryKafkaBroker>(KAFKA_TEST_BROKER);

// Inject a message straight to a consumer...
await broker.emit('orders.placed', { value: JSON.stringify({ id: '1' }) });
// ...wait for every in-flight handler pipeline to settle — including follow-up
// messages handlers produced (audit/DLQ cascades) — instead of sleeping...
await broker.idle();
// ...and assert on what the broker recorded:
expect(broker.getSentTo('orders.placed')).toHaveLength(1);

await moduleRef.close();
```

`KafkaTestModule.forRoot(options?)` / `forRootAsync(options?)` accept the same
options as `KafkaModule` (minus `driverFactory`, which is fixed to the in-memory
broker) and a `broker` option to reuse an existing `InMemoryKafkaBroker`. Inject
the broker with the `KAFKA_TEST_BROKER` token or `@InjectKafkaTestBroker()`.

For a unit test of a service that injects the producer (no Nest module needed),
reach for `createMockKafkaProducer()`, a recording mock `KafkaDriverProducer`:

```ts
import { KafkaProducerService } from '@nest-native/kafka';
import { createMockKafkaProducer } from '@nest-native/kafka/testing';

const { producer, calls } = createMockKafkaProducer();
const service = new KafkaProducerService(producer);
await service.send({ topic: 'orders', messages: [{ value: 'hi' }] });
expect(calls.send).toHaveLength(1);
```

For low-level control, `KafkaModule.forRoot({ driverFactory })` still accepts any
custom driver factory.

### Request-reply (`@MessagePattern`), opt-in

`@KafkaHandler` is fire-and-forget by default and Kafka stays the event log it
is. For teams migrating off `@MessagePattern` / `ClientKafka.send()`, request-
reply ships as an **opt-in bridge** — the one piece that is genuinely unsafe to
hand-roll, because a reply has to reach the *instance* that asked, across
rebalances, restarts, and N replicas.

Answer requests with a flag on the handler; this side needs no module
configuration at all, because a replier learns where to answer from the
request's own headers:

```ts
@KafkaHandler('orders.total', { reply: true })
async total(@KafkaMessage() query: TotalQuery): Promise<TotalResult> {
  return this.orders.total(query.customerId); // this becomes the reply
}
```

Issue requests by configuring a reply topic you provision yourself — that
configuration *is* the opt-in:

```ts
KafkaModule.forRoot({
  client: { brokers: ['localhost:9092'] },
  requestReply: { replyTopic: 'orders-api.replies' },
});

const reply = await this.requests.request<TotalResult>({
  topic: 'orders.total',
  message: { value: JSON.stringify({ customerId }) },
});
```

The default header keys are `@nestjs/microservices`' own, so a partially
migrated fleet interoperates **in both directions** with no configuration on
either side — pinned by contract tests against a real `ServerKafka` and a real
`ClientKafka` on a real broker.

Read the costs before adopting it: the reply path is **at-most-once**, a timeout
means the outcome is **unknown** rather than "it did not happen", and routing
every reply to every instance costs N-times fan-out (10 replicas x 200
replies/s x 1 KiB is roughly 2 MiB/s of redundant broker egress). At volumes
where that hurts, a Kafka round trip is the wrong tool and the docs say so.

### Transactional outbox (`@nestjs/outbox`)

`@nest-native/kafka/outbox` ships `KafkaOutboxTransport`, a transport for the
official [`@nestjs/outbox`](https://www.npmjs.com/package/@nestjs/outbox) relay
that publishes through `KafkaProducerService`, on Confluent's client, where the
official route to Kafka is `ClientProxyTransport` over a kafkajs `ClientKafka`.
`@nestjs/outbox` is an optional peer, loaded only by this entrypoint; it is
ESM-only, so it needs Node.js `>=22.12`.

```ts
import { KafkaOutboxTransport } from '@nest-native/kafka/outbox';
import { OutboxModule } from '@nestjs/outbox';

OutboxModule.forRoot({ transports: { kafka: KafkaOutboxTransport } });
```

The class, `KafkaOutboxTransport.with(options)` for a configured class, or an
instance built in `forRootAsync()`'s factory all work. By default the record is
the one the official transport produces through a `ClientKafka`, byte for byte:
the message's topic, key and headers, with the JSON of its `OutboxEnvelope`
(`id`, `topic`, `key`, `headers`, `createdAt`, `payload`) as the value. A
`toRecord(message, envelope)` option returns what differs — a topic prefix, the
bare payload, headers of your own.

A publish resolves on the broker's acknowledgement. A record Kafka can never
accept — too large, an invalid topic name, a topic this client may not write
to, a record the broker fails to validate — is thrown as
`NonRetryableMessageError` and dead-lettered at once; anything else is retried.
Delivery is at-least-once, so a `@KafkaHandler` reads the envelope with
`@KafkaMessage()` and deduplicates by its `id` through `OutboxInbox`:

```ts
@KafkaHandler()
async onOrderPlaced(@KafkaMessage() envelope: OutboxEnvelope<OrderPlaced>) {
  await this.inbox.process('billing', envelope.id, () =>
    this.billing.charge(envelope.payload),
  );
}
```

See the [outbox guide](https://nest-native.dev/kafka/docs/outbox) and
`sample/08-outbox`.

### Without a native addon (`@platformatic/kafka`)

`@nest-native/kafka/platformatic` runs the same transport on
[`@platformatic/kafka`](https://github.com/platformatic/kafka), a Kafka client
written in JavaScript, instead of Confluent's `librdkafka` binding. Install it
in place of `@confluentinc/kafka-javascript` (Node.js `>=22.22`):

```ts
import { createPlatformaticDriver } from '@nest-native/kafka/platformatic';

KafkaModule.forRoot({
  client: { brokers: ['localhost:9092'] },
  driverFactory: createPlatformaticDriver,
});
```

The whole real-broker suite runs on both drivers in CI. This one refuses topic
patterns and `librdkafka` properties, which its client cannot honour. See the
[driver guide](https://nest-native.dev/kafka/docs/platformatic-driver) and the
[footprint page](https://nest-native.dev/kafka/docs/footprint).

### Migrating from `@nestjs/microservices` Kafka

Porting an app off the official Kafka transport is mostly a mechanical rename
(`@Controller`/`@EventPattern`/`@Payload()` → `@KafkaConsumer`/`@KafkaHandler`/
`@KafkaMessage()`), plus a few behavioural deltas (explicit serialization,
exception mapping, the Confluent `sendOffsets` shape). The full field-by-field
guide is in [docs/migration-from-nestjs-microservices.md](../../docs/migration-from-nestjs-microservices.md),
validated end-to-end by `sample/06-microservice-migration`, and `@MessagePattern`
handlers port through the request-reply bridge above
(`sample/07-request-reply`).

## Links

- Source and issues: [github.com/nest-native/kafka](https://github.com/nest-native/kafka)
- Changelog: [CHANGELOG.md](../../CHANGELOG.md)
- Confluent client: [confluentinc/confluent-kafka-javascript](https://github.com/confluentinc/confluent-kafka-javascript)
- The nest-native family: [nest-native.dev](https://nest-native.dev/)
