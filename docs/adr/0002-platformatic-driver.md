# ADR 0002: A `@platformatic/kafka` driver

- **Status:** Accepted
- **Date:** 2026-12-21
- **Package version at time of writing:** 0.7.1

## Context

The package has stood on Confluent's `@confluentinc/kafka-javascript` since its
first release, and the guidelines say so in three places (§1, §5, §8). That
choice was right for the reason it was made: `kafkajs` is unmaintained, and
Confluent maintains its client. It has a cost the package never had to name,
because nobody had asked: the client is a native binding over `librdkafka`. It
installs a prebuilt binary or compiles one, it is the reason the support policy
needs a "librdkafka Note" for Alpine and other musl images, and every client
runs `librdkafka`'s own threads beside the Node.js event loop.

[`nestjs/nest#13223`](https://github.com/nestjs/nest/issues/13223), the thread
this package exists because of, moved on. The NestJS lead posted a
`CustomTransportStrategy` over `@platformatic/kafka`, a Kafka client written in
JavaScript with no native addon, maintained by Platformatic; and on 2026-12-18 a
participant asked for hints and examples of using `@platformatic/kafka` with
NestJS, after asking about Kafka progress in NestJS 12. That is a question this
package can answer without building a second transport: the transport already
runs on a driver contract (`KafkaClientDriver`, `driver.ts`) that the in-memory
broker implements too. What the thread had no answer for is the decision that
comes before it: what a team gives up or gains by choosing one client over the
other. Claims about native threads and memory get repeated in that thread
without numbers.

## Decision

### 1. Ship a driver, not a transport

`createPlatformaticDriver` is a `KafkaDriverFactory`. An application opts in
with `driverFactory: createPlatformaticDriver`; nothing else changes. Handlers,
enhancers, request-reply, retry backoff, dead letters, graceful shutdown, the
health indicator and the outbox transport all run over it, because they run over
the contract. Confluent's client stays the default, and the guidelines' "built
on Confluent's client" stays true of the default.

### 2. An entrypoint of its own, and an optional peer

It lives at `@nest-native/kafka/platformatic`, the way the outbox integration
does (§12): a directory with an `index.ts` barrel, an `exports` entry, and
`@platformatic/kafka` optional in `peerDependenciesMeta`. Unlike the outbox, the
entrypoint does not import the peer when it loads: the factory requires it when
it runs, the way `createConfluentDriver` requires Confluent's client, so the
types the driver needs are captured locally (`platformatic-types.ts`) rather
than imported. The published package keeps `"dependencies": {}`. The client is
ECMAScript modules only and needs Node.js `>=22.22` (its own `engines`), so the
entrypoint needs the same; `engines` stays `>=22`.

The peer range is `^2.23.0`: 2.23.0 is the release the driver was written and
tested against, and nothing older has been run.

### 3. The consumer runner is the driver's, not the client's

The client hands records out as one stream for all of a consumer's partitions
and leaves ordering, concurrency and commits to the application. Its
`MessagesStream.process()` helper runs a handler with per-partition ordering,
but a handler that throws fails the whole stream, which then closes; the
records after the last commit come back only when the application consumes
again. The contract needs the opposite: a record whose handler throws runs
again, before anything after it in its partition, while the consumer and every
other partition carry on. So the driver reads the stream itself and keeps a
lane per partition:

- **Order and concurrency.** A lane runs one record (or one batch) at a time;
  up to `partitionsConsumedConcurrently` lanes run at once. A lane that finishes
  a turn goes to the back of the order, so a partition with more records
  waiting cannot go before one that was waiting while it ran.
- **Returning is acknowledging.** A record is committed (`message.commit()`)
  once its handler returns. The client coalesces those commits per partition,
  never moves one backwards, and skips one for a partition this member no
  longer owns. A batch commits through the last offset it resolved, or all of
  it under `eachBatchAutoResolve`, the contract's default (the transport turns
  it off and resolves batches itself).
- **Redelivery.** A record whose handler threw stays at the head of its lane.
  If the transport paused the partition (the retry backoff does) it runs again
  on resume; otherwise after 500 ms, the pace Confluent's client redelivers at
  on its own (`fetch.wait.max.ms`).
- **Pausing a partition.** The client fetches for all of a consumer's
  partitions together and cannot stop one. The driver stops handing a paused
  partition's records out, so the backoff works as it does on Confluent's
  client, and the real-broker case that requires a sibling partition to keep
  flowing passes. The records the paused partition is sent meanwhile wait in
  memory; once 1024 records are waiting across the consumer, the driver stops
  reading altogether until they drain.
- **Rebalances.** A lane drops its records when this member no longer owns the
  partition, and the client skips their commits. After a rebalance the client
  reads every partition again from its committed offset, so a lane skips a
  record at or below the last one it handled, and a record fetched in an earlier
  group generation, which arrives again in the current one.
- **Shutdown.** `disconnect()` stops handing records out, waits for the
  handlers still running, closes the stream and leaves the group. Records
  fetched but not started are not committed; the partition's next owner gets
  them. The client's `close()` is forced: unforced, a refused leave or a stream
  that is still open keeps its connections, and the process, alive.

### 4. Refuse what cannot be honoured

- **Topic patterns.** The client subscribes to topic names only. §12 says a
  custom driver must match patterns or refuse them, never ignore them, so a
  `RegExp` topic fails bootstrap with a message that names the pattern and the
  way out. Emulating patterns (listing topics on a timer and resubscribing) was
  rejected: it would be a second implementation of a broker feature, with its
  own discovery delay, under a contract that promises librdkafka's semantics.
- **`librdkafka` properties.** A dotted key in the client, producer or consumer
  configuration is a `librdkafka` property, which this client would ignore along
  with the tuning it carries. The driver refuses it, naming the keys. The one
  dotted property the package itself sets (`enable.auto.commit: false`, on the
  request-reply consumer) is translated: that consumer then commits nothing.

### 5. Make the outbox's error codes mean the same

The outbox transport decides whether a produce failure is permanent by the
numeric Kafka error code on the error (`kafka-outbox.errors.ts`). The client
reports broker failures as `MultipleErrors` → `ResponseError` →
`ProtocolError { apiCode }`, with the code a few levels down. The producer
rethrows such a failure with the protocol code as `code` and the original as
`cause`. A specific code wins over `-1`: a keyless record on a compacted topic
comes back as a record error the client tags `-1` (UNKNOWN_SERVER_ERROR) and as
the partition's `INVALID_RECORD` (87), and only the second says why.

### 6. Measure the footprint, and publish what it shows

`scripts/footprint/` runs the same workload in a fresh process per client
(Confluent's driver, this driver, and `kafkajs` as the reference point) and
samples resident memory and OS threads from outside. The website's footprint
page states the numbers, the machine, and how to reproduce them. Local-only,
like the rest of the full-mode tooling.

## Consequences

- Teams that cannot or do not want to ship a native addon have a supported way
  to use this package, with the same transport semantics, tested against a
  real broker on every PR: the `integration` CI job runs the whole real-broker
  suite once per driver, and the pattern case asserts the refusal on this one.
- The package now carries two client integrations. Confluent's stays the
  default and the one the guidelines describe; this one is held to the same
  suite. A behaviour that only one driver can deliver must be refused by the
  other, never silently dropped.
- The paused-partition buffer is a real difference: under a long backoff on a
  busy topic, memory holds up to 1024 records per consumer instead of leaving
  them on the broker. The driver page says so.
- `@platformatic/kafka` is pre-3.0 and moves fast (2.23.0 was current when this
  was written). A new minor is adopted like any peer major (§1): the range
  widens once the suite passes on it.

## Rejected alternatives

- **Build on `MessagesStream.process()`.** Fails the stream on the first
  handler error; see §3.
- **Make `@platformatic/kafka` the default.** The default is the client with the
  longest record under this package's suite and the vendor behind the protocol.
  Changing it would be a breaking change for every installed application with
  no failure that motivates it.
- **A second transport (`CustomTransportStrategy`) over this client.** The
  driver contract exists so that clients are swappable under one transport; a
  second transport would duplicate the enhancer pipeline, the dispatcher and
  the shutdown order, which is the code that carries the correctness claims.
