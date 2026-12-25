# Platformatic Driver

`@nest-native/kafka` runs on Confluent's `@confluentinc/kafka-javascript` by
default. `@nest-native/kafka/platformatic` runs the same transport on
[`@platformatic/kafka`](https://github.com/platformatic/kafka), a Kafka client
written in JavaScript, with no native addon to install or build.

Handlers, enhancers, validation, request-reply, retry backoff, dead letters,
graceful shutdown, the health indicator and the outbox transport all work the
same way: they run on the package's driver contract, not on either client. The
whole real-broker suite runs on both drivers in CI.

## When to Use It

- Your images cannot ship a native binary: Alpine or other musl images,
  restricted build environments, platforms without a `librdkafka` prebuild.
- You want fewer OS threads per process. See the [footprint](footprint.md)
  page for what each client costs, measured the same way.

Stay on the default if you subscribe by topic pattern, or tune the client with
`librdkafka` properties. This driver refuses both (see below).

## Install

```bash
npm i @nest-native/kafka @platformatic/kafka
```

`@platformatic/kafka` `^2.23.0` is an optional peer. It needs Node.js
`>=22.22`. It is published as ECMAScript modules only, and this package loads
it through Node's `require(esm)`. You do not need
`@confluentinc/kafka-javascript`.

## Use It

```ts
import { Module } from '@nestjs/common';
import { KafkaModule } from '@nest-native/kafka';
import { createPlatformaticDriver } from '@nest-native/kafka/platformatic';

@Module({
  imports: [
    KafkaModule.forRoot({
      clientId: 'orders-service',
      client: { brokers: ['localhost:9092'] },
      driverFactory: createPlatformaticDriver,
    }),
  ],
})
export class AppModule {}
```

`forRootAsync` takes `driverFactory` the same way. The client is loaded when
the module builds the driver, never when the entrypoint is imported.

## Configuration

| Module option | What the driver does with it |
| --- | --- |
| `client.brokers` | The client's `bootstrapBrokers`. |
| `clientId` / `client.clientId` | Sent as the client id; `nest-native-kafka` when unset, because this client requires one. |
| `client.ssl` | `true` becomes TLS with the defaults; an object is passed as the client's `tls` options. |
| `client.sasl` | Passed through, with a KafkaJS-style lower-case `mechanism` (`scram-sha-512`) upper-cased. |
| Other undotted `client` keys | The client's own options (`connectTimeout`, `requestTimeout`, `retries`, ...), passed through. |
| `producer.transactionalId` | Makes the producer transactional and idempotent, as on Confluent's client. |
| Other `producer` keys | The client's producer options. `autocreateTopics` defaults to `true`, as `librdkafka`'s producer does; the broker's `auto.create.topics.enable` still decides. |
| Consumer `groupId` | Required; set it on `@KafkaConsumer` or `@KafkaHandler`. |
| Consumer `fromBeginning` | A group with no committed offset starts at the earliest offset instead of the latest. |

Any key with a dot in it (`socket.keepalive.enable`, `fetch.wait.max.ms`) is a
`librdkafka` property. This client has no `librdkafka`, so it would ignore the
key and the tuning it carries. The driver refuses it at startup and names the
keys.

## What Is Different

| | Confluent driver | Platformatic driver |
| --- | --- | --- |
| Topic patterns (`@KafkaConsumer(/^orders\./)`) | Supported | Refused at bootstrap |
| `librdkafka` properties | Supported | Refused at startup |
| A paused partition (retry backoff) | Stops fetching on the broker | Records the broker keeps sending wait in memory, up to 1024 per consumer, then the whole consumer stops reading |
| A record whose handler threw, with backoff off | Redelivered on the next fetch, about 500 ms later | Run again after 500 ms |
| Native addon | Yes (`librdkafka`) | No |

The paused-partition row is the one to plan for. The client fetches for all of
a consumer's partitions together and cannot stop one. While the retry backoff
holds a failing partition, the driver keeps that partition's later records in
memory rather than leaving them on the broker. Siblings keep flowing either
way.

## How It Delivers the Contract

The client hands records out as one stream for all of a consumer's partitions.
The driver runs them the way Confluent's client does under `eachMessage` and
`eachBatch`:

- A partition's records run in order, one at a time. Up to
  `partitionsConsumedConcurrently` partitions run at once (the transport's
  per-topic concurrency setting).
- A record is committed once its handler returns, never before.
- A record whose handler throws runs again before anything after it in its
  partition.
- After a rebalance, a partition this member lost is dropped, and records it
  already handled are not handed out a second time.
- `disconnect()` waits for the handlers that are running and commits nothing
  that did not run. It always closes its connections: if the broker refuses the
  request to leave the group, the driver logs a warning and the broker drops the
  member after the session timeout.

Transactions work as on Confluent's client, `sendOffsets` included, for
consume-transform-produce. The producer reports a broker's refusal with the
Kafka error code, so the outbox transport dead-letters a record the broker will
never accept (too large, invalid topic, no key on a compacted topic, not
authorized) on its first attempt.

The design and the alternatives that were rejected are in
[ADR 0002](https://github.com/nest-native/kafka/blob/main/docs/adr/0002-platformatic-driver.md).
